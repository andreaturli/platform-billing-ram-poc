package capacitymeter

import scala.concurrent.Future

/**
 * Delivery to usage-api (stage 1).
 *
 * POC: [[FileUsageApiClient]] — JSONL under `--out`.
 * Prod: [[HttpUsageApiClient]] — mTLS `POST /api/v1/usage` from [[UsageApiConfig]].
 */
trait UsageApiClient {
  def submit(region: String, records: Seq[CapacityUsageRecord]): Future[Unit]
  def submitManifest(region: String, manifest: HourManifest): Future[Unit]
}
