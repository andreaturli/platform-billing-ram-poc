package capacitymeter

import java.time.Instant
import java.time.temporal.ChronoUnit
import scala.concurrent.{ExecutionContext, Future}

trait PlanRepository {
  def loadPlanTimeline(region: String): Future[Seq[PlanSegment]]
}

object SegmentRoles {
  val Data = "data"
  val Master = "master"
  val Tiebreaker = "tiebreaker"
}

final case class PlanSegment(
  clusterId: String,
  organizationId: String,
  region: String,
  kind: String,
  instanceConfigurationId: String,
  instanceSizeGb: BigDecimal,
  instanceCount: Int,
  availabilityZones: Int,
  level: String,
  started: Instant,
  stopped: Option[Instant],
  planAttemptId: Long,
  isHidden: Boolean,
  /** Version of the instance configuration the plan pins; None on unversioned plans. */
  instanceConfigurationVersion: Option[Int] = None,
  /** data | master | tiebreaker. Data sections count as master-eligible. */
  role: String = SegmentRoles.Data
) {
  def capacityGb: BigDecimal =
    instanceSizeGb * instanceCount * availabilityZones
}

/**
 * Metering only: what ran, for how long. No SKU and no price lookup. Rating prices each
 * record by `instance_configuration_id` (prices API) and owns every fallback, e.g. a
 * tiebreaker priced at its master section. A wrong mapping is then fixed by re-pricing,
 * never by re-metering (unknown SKU fallback).
 */
final class PlanCapacitySampler(plans: PlanRepository)(implicit ec: ExecutionContext) {

  def sample(region: String, hour: Instant): Future[Seq[CapacityUsageRecord]] = {
    val hourStart = Hours.floor(hour)
    val hourEnd = hourStart.plus(1, ChronoUnit.HOURS)
    val now = Instant.now()

    plans.loadPlanTimeline(region).map { segments =>
      segments
        .filter(_.region == region)
        .filter(_.capacityGb > 0)
        .flatMap { seg =>
          val frac = overlapFraction(seg.started, seg.stopped, hourStart, hourEnd)
          if (frac <= 0) None
          else {
            val gbHours = seg.capacityGb * frac
            Some(
              CapacityUsageRecord(
                id = RecordIds(seg.clusterId, seg.instanceConfigurationId, hourStart),
                organizationId = seg.organizationId,
                clusterId = seg.clusterId,
                region = seg.region,
                kind = seg.kind,
                instanceConfigurationId = seg.instanceConfigurationId,
                instanceConfigName = seg.instanceConfigurationId,
                level = seg.level,
                usageTimestamp = hourStart,
                creationTimestamp = now,
                usageCount = gbHours,
                pli = s"hosted.ram.${seg.instanceConfigurationId}",
                planAttemptId = seg.planAttemptId,
                isHidden = seg.isHidden,
                role = seg.role,
                instanceConfigurationVersion = seg.instanceConfigurationVersion
              )
            )
          }
        }
        .groupBy(r => (r.clusterId, r.instanceConfigurationId))
        .values
        .flatMap { group =>
          // An org level change mid-hour gives two levels: one record each, priced at its own level.
          val byLevel = group.groupBy(_.level)
          byLevel.values.map { rs =>
            val head = rs.head
            val id =
              if (byLevel.size > 1) RecordIds(head.clusterId, head.instanceConfigurationId, hourStart, Some(head.level))
              else head.id
            head.copy(id = id, usageCount = rs.map(_.usageCount).sum)
          }
        }
        .toSeq
    }
  }

  private def overlapFraction(
    started: Instant,
    stopped: Option[Instant],
    hourStart: Instant,
    hourEnd: Instant
  ): BigDecimal = {
    val segEnd = stopped.getOrElse(hourEnd)
    val start = if (started.isAfter(hourStart)) started else hourStart
    val end = if (segEnd.isBefore(hourEnd)) segEnd else hourEnd
    if (!end.isAfter(start)) BigDecimal(0)
    else BigDecimal(end.getEpochSecond - start.getEpochSecond) / BigDecimal(3600)
  }
}

object Hours {
  def floor(ts: Instant): Instant =
    ts.truncatedTo(ChronoUnit.HOURS)

  def lastCompleteHour(now: Instant): Instant =
    floor(now).minus(1, ChronoUnit.HOURS)
}
