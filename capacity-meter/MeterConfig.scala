package capacitymeter

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

/**
 * Production wiring for capacity-meter backends.
 *
 * POC default (no --config) keeps FileUsageApiClient + FileWatermarkStore.
 * With --config, Main builds HttpUsageApiClient + ZkWatermarkStore from this file.
 *
 * When moving into the production service, map these fields onto Typesafe Config under
 * `capacity-meter` (see `reference.conf.example`) via a `*Settings` object
 * like other services in that codebase.
 */
final case class MeterConfig(
  service: ServiceConfig,
  usageApi: UsageApiConfig,
  watermark: WatermarkConfig
)

final case class ServiceConfig(
  contenderId: String = "capacity-meter-1",
  tickIntervalMs: Long = 60_000,
  tickInitialDelayMs: Long = 5_000,
  leaderLatchBasePath: String = "/services/capacity-meter/leaders"
)

final case class UsageApiConfig(
  baseUrl: String,
  path: String = "/api/v1/usage",
  /** Optional distinct path for hour manifests; empty → encode as control record on `path`. */
  manifestPath: Option[String] = None,
  sourceId: String,
  usageType: String = "hosted.ram",
  manifestUsageType: String = "hosted.ram.manifest",
  batchSize: Int = 500,
  timeoutMs: Long = 30_000,
  maxRetries: Int = 5,
  initialBackoffMs: Long = 200,
  tls: TlsConfig
)

final case class TlsConfig(
  keystorePath: Path,
  keystorePassword: String,
  truststorePath: Path,
  truststorePassword: String,
  keystoreType: String = "PKCS12",
  truststoreType: String = "PKCS12"
)

final case class WatermarkConfig(
  connectString: String,
  /** Cloud convention: `/services/<svc>/...` (SingletonZkEntityConfig root). */
  basePath: String = "/services/capacity-meter/watermarks",
  sessionTimeoutMs: Int = 30_000,
  connectionTimeoutMs: Int = 15_000,
  /** Curator namespace (optional). Empty = none. */
  namespace: String = ""
)

object MeterConfig {
  def load(path: Path): MeterConfig = {
    val raw = Files.readString(path, StandardCharsets.UTF_8)
    parse(raw)
  }

  def parse(json: String): MeterConfig = {
    def req(obj: String, key: String): String =
      JsonLite.str(obj, key).orElse(JsonLite.num(obj, key).map(_.toString)).getOrElse {
        sys.error(s"config missing required string field: $key")
      }
    def optStr(obj: String, key: String): Option[String] = JsonLite.str(obj, key).filter(_.nonEmpty)
    def int(obj: String, key: String, default: Int): Int =
      JsonLite.num(obj, key).map(_.intValue).getOrElse(default)
    def long(obj: String, key: String, default: Long): Long =
      JsonLite.num(obj, key).map(_.longValue).getOrElse(default)

    val usageObj = nestedObject(json, "usage_api").getOrElse(sys.error("config missing usage_api"))
    val tlsObj = nestedObject(usageObj, "tls").getOrElse(sys.error("config missing usage_api.tls"))
    val wmObj = nestedObject(json, "watermark").getOrElse(sys.error("config missing watermark"))
    val svcObj = nestedObject(json, "service").getOrElse("{}")

    MeterConfig(
      service = ServiceConfig(
        contenderId = optStr(svcObj, "contender_id").getOrElse("capacity-meter-1"),
        tickIntervalMs = long(svcObj, "tick_interval_ms", 60_000),
        tickInitialDelayMs = long(svcObj, "tick_initial_delay_ms", 5_000),
        leaderLatchBasePath =
          optStr(svcObj, "leader_latch_base_path").getOrElse("/services/capacity-meter/leaders")
      ),
      usageApi = UsageApiConfig(
        baseUrl = req(usageObj, "base_url").stripSuffix("/"),
        path = optStr(usageObj, "path").getOrElse("/api/v1/usage"),
        manifestPath = optStr(usageObj, "manifest_path"),
        sourceId = req(usageObj, "source_id"),
        usageType = optStr(usageObj, "usage_type").getOrElse("hosted.ram"),
        manifestUsageType = optStr(usageObj, "manifest_usage_type").getOrElse("hosted.ram.manifest"),
        batchSize = int(usageObj, "batch_size", 500),
        timeoutMs = long(usageObj, "timeout_ms", 30_000),
        maxRetries = int(usageObj, "max_retries", 5),
        initialBackoffMs = long(usageObj, "initial_backoff_ms", 200),
        tls = TlsConfig(
          keystorePath = Path.of(req(tlsObj, "keystore")),
          keystorePassword = req(tlsObj, "keystore_password"),
          truststorePath = Path.of(req(tlsObj, "truststore")),
          truststorePassword = req(tlsObj, "truststore_password"),
          keystoreType = optStr(tlsObj, "keystore_type").getOrElse("PKCS12"),
          truststoreType = optStr(tlsObj, "truststore_type").getOrElse("PKCS12")
        )
      ),
      watermark = WatermarkConfig(
        connectString = req(wmObj, "connect_string"),
        basePath = optStr(wmObj, "base_path").getOrElse("/services/capacity-meter/watermarks"),
        sessionTimeoutMs = int(wmObj, "session_timeout_ms", 30_000),
        connectionTimeoutMs = int(wmObj, "connection_timeout_ms", 15_000),
        namespace = optStr(wmObj, "namespace").getOrElse("")
      )
    )
  }

  /** Extract a nested `{...}` object value for `key` from a flat-ish JSON document. */
  private def nestedObject(json: String, key: String): Option[String] = {
    val marker = s""""$key""""
    val idx = json.indexOf(marker)
    if (idx < 0) return None
    val brace = json.indexOf('{', idx + marker.length)
    if (brace < 0) return None
    var depth = 0
    var i = brace
    while (i < json.length) {
      json.charAt(i) match {
        case '{' => depth += 1
        case '}' =>
          depth -= 1
          if (depth == 0) return Some(json.substring(brace, i + 1))
        case _ => ()
      }
      i += 1
    }
    None
  }
}
