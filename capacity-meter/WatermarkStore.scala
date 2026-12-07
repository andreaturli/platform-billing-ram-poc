package capacitymeter

import java.time.Instant
import scala.concurrent.Future

/** Per-region last fully ACK'd metered hour. POC: FileWatermarkStore; prod: ZkWatermarkStore. */
trait WatermarkStore {
  def get(region: String): Future[Option[Instant]]

  /** Advance only when `hour` is watermark+1h (or first write). Returns false if not contiguous. */
  def advanceIfContiguous(region: String, hour: Instant): Future[Boolean]
}
