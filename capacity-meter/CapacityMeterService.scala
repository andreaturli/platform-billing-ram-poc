package capacitymeter

import java.time.Instant
import java.time.temporal.ChronoUnit
import scala.concurrent.{ExecutionContext, Future}

final class CapacityMeterService(
  sampler: PlanCapacitySampler,
  watermarks: WatermarkStore,
  usageApi: UsageApiClient
)(implicit ec: ExecutionContext) {

  def tick(region: String, now: Instant = Instant.now()): Future[TickResult] = {
    val target = Hours.lastCompleteHour(now)
    for {
      current <- watermarks.get(region)
      hours = hoursToFill(current, target)
      results <- runHours(region, hours)
    } yield TickResult(region, hours, results)
  }

  /** POC helper: emit exactly one hour (mirrors Python emit_hour). */
  def emitHour(region: String, hour: Instant): Future[TickResult] = {
    val h = Hours.floor(hour)
    processHour(region, h).map(r => TickResult(region, List(h), List(r)))
  }

  private def hoursToFill(current: Option[Instant], target: Instant): List[Instant] =
    current match {
      case None => List(target)
      case Some(prev) =>
        val start = prev.plus(1, ChronoUnit.HOURS)
        if (start.isAfter(target)) Nil
        else Iterator.iterate(start)(_.plus(1, ChronoUnit.HOURS)).takeWhile(!_.isAfter(target)).toList
    }

  private def runHours(region: String, hours: List[Instant]): Future[List[HourResult]] =
    hours.foldLeft(Future.successful(List.empty[HourResult])) { (accF, hour) =>
      accF.flatMap { acc =>
        processHour(region, hour).map(acc :+ _)
      }
    }

  private def processHour(region: String, hour: Instant): Future[HourResult] =
    for {
      records <- sampler.sample(region, hour)
      billable = records.filterNot(_.isHidden)
      _ <- usageApi.submit(region, billable)
      manifest = Manifests.of(region, Hours.floor(hour), billable)
      _ <- usageApi.submitManifest(region, manifest)
      advanced <- watermarks.advanceIfContiguous(region, hour)
    } yield HourResult(hour, billable.size, manifest.totalGbHours, advanced, manifest.contentHash)
}

final case class TickResult(region: String, hours: List[Instant], results: List[HourResult])
final case class HourResult(
  hour: Instant,
  recordCount: Int,
  totalGbHours: BigDecimal,
  watermarkAdvanced: Boolean,
  contentHash: String
)
