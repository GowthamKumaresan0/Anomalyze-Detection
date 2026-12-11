// App.scala — Scala Akka HTTP Kafka Producer & Dashboard Backend (Windows & Cross-Platform)

import akka.actor.ActorSystem
import akka.http.scaladsl.Http
import akka.http.scaladsl.model._
import akka.http.scaladsl.server.Directives._
import akka.stream.Materializer
import akka.http.scaladsl.model.headers.RawHeader
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord, RecordMetadata}
import org.apache.kafka.clients.consumer.{ConsumerConfig, KafkaConsumer}
import org.apache.kafka.common.serialization.{StringDeserializer, StringSerializer}
import spray.json._

import java.time.Instant
import java.time.Duration
import java.util.{Collections, Properties, UUID}
import java.util.concurrent.ConcurrentLinkedDeque
import scala.concurrent.{ExecutionContextExecutor, Future}
import scala.jdk.CollectionConverters._
import scala.util.{Failure, Success, Try}

// --------- Models ----------
case class ProduceRequest(level: Option[String], text: Option[String], key: Option[String])
case class RawLog(events: List[String], label: String, template: String, template_id: Int, timestamp: String)
case class LogEntry(
  timestamp: String,
  raw_log: RawLog,
  template: String,
  score: Double,
  is_anomaly: Boolean,
  seq_len: Int
)

// --------- JSON ----------
object JsonFormats extends DefaultJsonProtocol {
  implicit val produceRequestFormat = jsonFormat3(ProduceRequest)
  implicit val rawLogFormat        = jsonFormat5(RawLog)
  implicit val logEntryFormat      = jsonFormat6(LogEntry)
}

object App extends App {
  import JsonFormats._

  implicit val system: ActorSystem = ActorSystem("scala-kafka-producer")
  implicit val materializer: Materializer = Materializer(system)
  implicit val ec: ExecutionContextExecutor = system.dispatcher

  val kafkaBrokers   = sys.env.getOrElse("KAFKA_BROKERS", "localhost:9094")
  val kafkaTopic     = sys.env.getOrElse("KAFKA_TOPIC", "logs")
  val anomaliesTopic = sys.env.getOrElse("ANOMALIES_TOPIC", "anomalies")

  val props = new Properties()
  props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaBrokers)
  props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
  props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
  props.put(ProducerConfig.ACKS_CONFIG, "all")
  props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")
  props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "5")

  val producer = new KafkaProducer[String, String](props)

  // Background consumer for 'anomalies' topic so the dashboard live-updates in Scala mode too
  val recentEvents = new ConcurrentLinkedDeque[JsValue]()
  @volatile var totalEvents = 0
  @volatile var totalAnomalies = 0
  @volatile var latestScore = 0.0
  @volatile var maxScore = 0.0
  @volatile var running = true

  val consumerThread = new Thread(() => {
    Try {
      val cProps = new Properties()
      cProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaBrokers)
      cProps.put(ConsumerConfig.GROUP_ID_CONFIG, s"scala-ui-consumer-${UUID.randomUUID().toString.take(8)}")
      cProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, classOf[StringDeserializer].getName)
      cProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, classOf[StringDeserializer].getName)
      cProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
      val consumer = new KafkaConsumer[String, String](cProps)
      consumer.subscribe(Collections.singletonList(anomaliesTopic))
      while (running) {
        val records = consumer.poll(Duration.ofMillis(1000))
        for (rec <- records.asScala) {
          Try(rec.value().parseJson.asJsObject).foreach { js =>
            recentEvents.addFirst(js)
            while (recentEvents.size() > 200) recentEvents.removeLast()
            totalEvents += 1
            val isAnom = js.fields.get("is_anomaly").contains(JsBoolean(true))
            if (isAnom) totalAnomalies += 1
            val sc = js.fields.get("anomaly_prob").orElse(js.fields.get("score")).collect {
              case JsNumber(n) => n.toDouble
            }.getOrElse(0.0)
            latestScore = sc
            if (sc > maxScore) maxScore = sc
          }
        }
      }
      consumer.close()
    }
  })
  consumerThread.setDaemon(true)
  consumerThread.start()

  val cors = List(
    RawHeader("Access-Control-Allow-Origin", "*"),
    RawHeader("Access-Control-Allow-Headers", "Content-Type, Authorization"),
    RawHeader("Access-Control-Allow-Methods", "GET,POST,OPTIONS")
  )

  val route =
    respondWithHeaders(cors) {
      concat(
        options { complete(HttpResponse(StatusCodes.OK)) },

        path("produce") {
          post {
            entity(as[String]) { body =>
              val js = body.parseJson.asJsObject
              val req = js.convertTo[ProduceRequest]
              val level = req.level.getOrElse("INFO")

              val labelFromBody: Option[String] =
                js.fields.get("label").collect { case JsString(s) if s.trim.nonEmpty => s.trim }

              val label: String =
                labelFromBody.getOrElse {
                  if (level.equalsIgnoreCase("ERROR")) "Error" else "Success"
                }

              val eventsFromBody: List[String] =
                js.fields.get("events") match {
                  case Some(JsArray(arr)) => arr.collect { case JsString(s) => s.trim }.filter(_.nonEmpty).toList
                  case _                  => Nil
                }

              val events: List[String] =
                if (eventsFromBody.nonEmpty) eventsFromBody
                else List(req.text.getOrElse("Sample event from Web UI"))

              val key = req.key.getOrElse("web")
              val now = Instant.now().toString

              val rawLog = RawLog(
                events = events,
                label = label,
                template = "",
                template_id = -1,
                timestamp = now
              )

              val entry = LogEntry(
                timestamp = now,
                raw_log = rawLog,
                template = "",
                score = 0.0,
                is_anomaly = false,
                seq_len = events.size
              )

              val jsonStr = entry.toJson.compactPrint
              val record = new ProducerRecord[String, String](kafkaTopic, key, jsonStr)
              val sendF: Future[RecordMetadata] = Future { producer.send(record).get() }

              onComplete(sendF) {
                case Success(_) =>
                  complete(HttpEntity(ContentTypes.`application/json`, s"""{"ok":true,"sent":$jsonStr}"""))
                case Failure(ex) =>
                  complete(HttpResponse(
                    status = StatusCodes.InternalServerError,
                    entity = HttpEntity(ContentTypes.`application/json`,
                      s"""{"ok":false,"error":${JsString(Option(ex.getMessage).getOrElse("Kafka broker error")).compactPrint}}""")
                  ))
              }
            }
          }
        },

        pathPrefix("api") {
          concat(
            path("state") {
              get {
                val evArray = JsArray(recentEvents.asScala.toVector)
                val statsObj = JsObject(
                  "total_events"    -> JsNumber(totalEvents),
                  "total_anomalies" -> JsNumber(totalAnomalies),
                  "total_templates" -> JsNumber(0),
                  "active_sources"  -> JsNumber(1),
                  "latest_score"    -> JsNumber(latestScore),
                  "max_score"       -> JsNumber(maxScore),
                  "seq_len"         -> JsNumber(20),
                  "threshold"       -> JsNumber(0.5),
                  "broker_mode"     -> JsString(s"Scala Akka + Kafka ($kafkaBrokers)")
                )
                val payload = JsObject(
                  "stats"     -> statsObj,
                  "events"    -> evArray,
                  "templates" -> JsArray()
                )
                complete(HttpEntity(ContentTypes.`application/json`, payload.compactPrint))
              }
            },
            path("clear") {
              post {
                recentEvents.clear()
                totalEvents = 0
                totalAnomalies = 0
                latestScore = 0.0
                maxScore = 0.0
                complete(HttpEntity(ContentTypes.`application/json`, """{"ok":true}"""))
              }
            },
            path("health") {
              get {
                complete(HttpEntity(ContentTypes.`application/json`, """{"status":"ok","server":"scala-akka"}"""))
              }
            }
          )
        },

        // Serve static files from external public/ directory
        pathSingleSlash {
          get {
            getFromFile("public/index.html")
          }
        },
        path("style.css") {
          get {
            getFromFile("public/style.css")
          }
        },
        path("app.js") {
          get {
            getFromFile("public/app.js")
          }
        },
        pathPrefix("") {
          getFromDirectory("public")
        }
      )
    }

  val binding = Http().newServerAt("0.0.0.0", 3000).bind(route)
  println("Scala Akka Server online at http://localhost:3000/")

  sys.addShutdownHook {
    println("Shutting down...")
    running = false
    producer.flush(); producer.close()
    binding.flatMap(_.terminate(hardDeadline = scala.concurrent.duration.Duration(5, "seconds")))
      .onComplete(_ => system.terminate())
  }
}
