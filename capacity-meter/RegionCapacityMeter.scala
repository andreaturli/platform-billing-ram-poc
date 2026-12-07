package capacitymeter

import java.util.concurrent.{Executors, ScheduledExecutorService, ScheduledFuture, ThreadLocalRandom, TimeUnit}
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.{ExecutionContext, Future}
import scala.util.Try
import scala.util.control.NonFatal

import capacitymeter.leadership._

/**
 * Per-region runner: LeaderLatch + fixed-delay tick.
 *
 * Mirrors the production API-key expiration notification tick:
 * - latch path under `/services/...`
 * - on AcquiredLeadership → scheduleWithFixedDelay (randomized initial delay)
 * - on LostLeadership → cancel schedule
 * - tick failures logged and swallowed so the schedule keeps running
 *
 * Production: inject `ZkLeadershipService(regionCurator)` and Pekko `Scheduler`
 * instead of [[StandaloneLeadershipService]] / JDK scheduler.
 */
final class RegionCapacityMeter(
  region: String,
  settings: CapacityMeterSettings,
  service: CapacityMeterService,
  leadership: LeadershipService,
  contenderId: String
)(implicit ec: ExecutionContext)
    extends AutoCloseable {

  private val latchPath =
    s"${settings.leaderLatchBasePath.stripSuffix("/")}/$region"

  private val leaderLatch: LeaderLatch =
    leadership.newLeaderLatch(latchPath, contenderId)

  private val scheduler: ScheduledExecutorService =
    Executors.newSingleThreadScheduledExecutor { r =>
      val t = new Thread(r, s"capacity-meter-$region")
      t.setDaemon(true)
      t
    }

  private val recurringRun = new AtomicReference[ScheduledFuture[_]]()

  def start(): Unit = {
    def cancelCurrentRecurringRunAndSetNewOne(): Unit =
      Option(recurringRun.getAndSet(createRecurringRun())).foreach(_.cancel(false))

    leaderLatch.open() match {
      case Right(_) | Left(_: AlreadyOpen) if leaderLatch.isLeader =>
        cancelCurrentRecurringRunAndSetNewOne()
      case Right(_) =>
        leaderLatch.listen {
          case LeadershipEvent.AcquiredLeadership =>
            cancelCurrentRecurringRunAndSetNewOne()
          case LeadershipEvent.LostLeadership =>
            Try(Option(recurringRun.get()).foreach(_.cancel(false)))
            ()
        }
      case _ =>
        ()
    }
  }

  private def createRecurringRun(): ScheduledFuture[_] = {
    val baseMs = settings.tickInitialDelayMs
    val delayMs =
      ThreadLocalRandom.current().nextLong(baseMs, math.max(baseMs + 1, 2 * baseMs))
    scheduler.scheduleWithFixedDelay(
      (() => {
        val _ = runTick().recover { case NonFatal(_) =>
          // Keep schedule alive so one failed tick does not stop future ticks.
          ()
        }
      }): Runnable,
      delayMs,
      settings.tickIntervalMs,
      TimeUnit.MILLISECONDS
    )
  }

  private def runTick(): Future[Unit] =
    service.tick(region).map(_ => ())

  def close(): Unit = {
    Try(Option(recurringRun.get()).foreach(_.cancel(false)))
    Try(leaderLatch.close())
    scheduler.shutdownNow()
    ()
  }
}

/**
 * Typesafe-config shaped settings for when this lands under
 * `capacity-meter` config namespace in the production service (see `reference.conf.example`).
 */
final case class CapacityMeterSettings(
  tickIntervalMs: Long = 60_000,
  tickInitialDelayMs: Long = 5_000,
  leaderLatchBasePath: String = "/services/capacity-meter/leaders",
  watermarkBasePath: String = "/services/capacity-meter/watermarks"
)

object CapacityMeterSettings {
  def fromMeterConfig(cfg: MeterConfig): CapacityMeterSettings =
    CapacityMeterSettings(
      tickIntervalMs = cfg.service.tickIntervalMs,
      tickInitialDelayMs = cfg.service.tickInitialDelayMs,
      leaderLatchBasePath = cfg.service.leaderLatchBasePath,
      watermarkBasePath = cfg.watermark.basePath
    )
}
