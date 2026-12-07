package capacitymeter

import java.nio.file.Path
import java.time.Instant

import org.apache.pekko.actor.ActorSystem

import scala.concurrent.Await
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._
import scala.util.Try

/**
 * Capacity meter CLI.
 *
 * POC (default): file backends — `--plans`, `--out`, `--watermarks`.
 * Prod sketch: `--config config.json` → HttpUsageApiClient (mTLS) + ZkWatermarkStore.
 *              Still needs `--plans` (or later: live PlanRepository).
 * Long-running leader+tick: wire RegionCapacityMeter (see README production alignment).
 *
 * Args:
 *   --plans <path>       JSONL plan segments
 *   --out <dir>          file-backend output (required unless --config)
 *   --watermarks <path>  file watermark store (POC)
 *   --config <path>      meter.json → real usage-api + ZK watermarks
 *   --region <name>      default: us-east-1
 *   --hour <iso>         process exactly this hour (POC emit_hour)
 *   --now <iso>          clock override for tick mode
 */
object Main {
  def main(args: Array[String]): Unit = {
    val opts = parse(args)
    val plansPath = Path.of(opts.getOrElse("plans", sys.error("--plans required")))
    val region = opts.getOrElse("region", "us-east-1")
    val configPath = opts.get("config").map(Path.of(_))

    val plans = new FilePlanRepository(plansPath)
    val sampler = new PlanCapacitySampler(plans)

    val maybeSystem: Option[ActorSystem] =
      if (configPath.isDefined) Some(ActorSystem("capacity-meter")) else None

    val (watermarks, usageApi, closeables) = configPath match {
      case Some(cfgPath) =>
        val cfg = MeterConfig.load(cfgPath)
        val system = maybeSystem.get
        val zk = ZkWatermarkStore.connect(cfg.watermark)
        val http = new HttpUsageApiClient(cfg.usageApi)(system, system.dispatcher)
        (
          zk: WatermarkStore,
          http: UsageApiClient,
          List[() => Unit](
            () => zk.close(),
            () => { val _ = Await.result(system.terminate(), 10.seconds) }
          )
        )
      case None =>
        val outDir = Path.of(opts.getOrElse("out", sys.error("--out required (or pass --config)")))
        val wmPath = Path.of(opts.getOrElse("watermarks", outDir.resolve("watermarks.jsonl").toString))
        (
          new FileWatermarkStore(wmPath): WatermarkStore,
          new FileUsageApiClient(outDir): UsageApiClient,
          List.empty[() => Unit]
        )
    }

    try {
      val service = new CapacityMeterService(sampler, watermarks, usageApi)
      val result = opts.get("hour") match {
        case Some(h) =>
          Await.result(service.emitHour(region, Instant.parse(h)), 60.seconds)
        case None =>
          val now = opts.get("now").map(Instant.parse).getOrElse(Instant.now())
          Await.result(service.tick(region, now), 60.seconds)
      }
      println(
        s"""{"region":"${result.region}","hours":${result.hours.size},"results":[${result.results
            .map { r =>
              s"""{"hour":"${r.hour}","record_count":${r.recordCount},"total_gb_hours":${r.totalGbHours},"watermark_advanced":${r.watermarkAdvanced},"content_hash":"${r.contentHash}"}"""
            }
            .mkString(",")}]}"""
      )
    } finally {
      closeables.foreach(c => Try(c()))
    }
  }

  private def parse(args: Array[String]): Map[String, String] = {
    def loop(rest: List[String], acc: Map[String, String]): Map[String, String] =
      rest match {
        case Nil => acc
        case flag :: value :: tail if flag.startsWith("--") =>
          loop(tail, acc + (flag.drop(2) -> value))
        case other :: _ =>
          sys.error(s"unexpected arg: $other")
      }
    loop(args.toList, Map.empty)
  }
}
