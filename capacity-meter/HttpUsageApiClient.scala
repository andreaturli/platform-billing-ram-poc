package capacitymeter

import org.apache.pekko.actor.ActorSystem

import scala.concurrent.duration._
import scala.concurrent.{ExecutionContext, Future}

/**
 * usage-api client: `POST {baseUrl}{path}` with mTLS (G8).
 *
 * Cloud landing notes:
 * - Prefer a shared HTTP client wrapper + Circe/`jsonEntity` over raw Pekko calls.
 * - Wrap with `RetryingHttpClient` (or `RetryUtils` + exponential backoff).
 * - Build client SSLContext with `SecurityUtil.createTLSContext` / `FileSslContextLoader`.
 *
 * Contract: usage API `POST /api/v1/usage` → 201.
 * Non-transient 4xx fail the Future — caller must not advance watermark.
 */
final class HttpUsageApiClient(cfg: UsageApiConfig, http: JsonHttpClient)(
  implicit ec: ExecutionContext
) extends UsageApiClient {

  def this(cfg: UsageApiConfig)(implicit system: ActorSystem, ec: ExecutionContext) =
    this(cfg, new PekkoMtlsJsonHttpClient(cfg.tls, cfg.timeoutMs.millis))

  def submit(region: String, records: Seq[CapacityUsageRecord]): Future[Unit] =
    if (records.isEmpty) Future.successful(())
    else {
      records
        .grouped(cfg.batchSize)
        .foldLeft(Future.successful(())) { (acc, batch) =>
          acc.flatMap { _ =>
            val body = UsageRecordCodec.encodeBatch(cfg, batch)
            JsonHttpClient.postWithRetry(
              http,
              s"${cfg.baseUrl}${cfg.path}",
              body,
              cfg.maxRetries,
              cfg.initialBackoffMs
            )
          }
        }
    }

  def submitManifest(region: String, manifest: HourManifest): Future[Unit] = {
    val path = cfg.manifestPath.getOrElse(cfg.path)
    val body = UsageRecordCodec.encodeManifest(cfg, region, manifest)
    JsonHttpClient.postWithRetry(
      http,
      s"${cfg.baseUrl}$path",
      body,
      cfg.maxRetries,
      cfg.initialBackoffMs
    )
  }
}

final case class UsageApiException(message: String, status: Option[Int]) extends RuntimeException(message)

object UsageApiException {
  def apply(message: String, status: Int): UsageApiException = UsageApiException(message, Some(status))
}
