package capacitymeter

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.Instant

final case class CapacityUsageRecord(
  id: String,
  organizationId: String,
  clusterId: String,
  region: String,
  kind: String,
  instanceConfigurationId: String,
  /** The instance configuration id (no SKU lookup in metering); kept for usage-api schema. */
  instanceConfigName: String,
  level: String,
  usageTimestamp: Instant,
  creationTimestamp: Instant,
  usageCount: BigDecimal,
  pli: String,
  planAttemptId: Long,
  isHidden: Boolean,
  role: String = SegmentRoles.Data,
  instanceConfigurationVersion: Option[Int] = None
)

final case class HourManifest(
  region: String,
  hour: Instant,
  recordCount: Int,
  totalGbHours: BigDecimal,
  contentHash: String
)

object RecordIds {
  /** `level` is set only when the hour holds two levels (org level changed mid-hour). */
  def apply(clusterId: String, icId: String, hour: Instant, level: Option[String] = None): String = {
    val raw = s"$clusterId|$icId|${hour.toString}" + level.fold("")(l => s"|$l")
    val digest = MessageDigest.getInstance("SHA-256").digest(raw.getBytes(StandardCharsets.UTF_8))
    digest.take(16).map("%02x".format(_)).mkString
  }
}

object Manifests {
  def of(region: String, hour: Instant, records: Seq[CapacityUsageRecord]): HourManifest = {
    val total = records.map(_.usageCount).sum
    val hashInput = records.map(r => s"${r.id}:${r.usageCount}").sorted.mkString("|")
    val digest = MessageDigest.getInstance("SHA-256").digest(hashInput.getBytes(StandardCharsets.UTF_8))
    val hash = digest.take(8).map("%02x".format(_)).mkString
    HourManifest(region, hour, records.size, total, hash)
  }
}
