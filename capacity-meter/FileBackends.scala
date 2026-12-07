package capacitymeter

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.time.Instant
import java.time.temporal.ChronoUnit
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters._
import scala.util.Try

/** Plan segments as JSONL (one object per line). Minimal field parser for the POC. */
final class FilePlanRepository(path: Path)(implicit ec: ExecutionContext) extends PlanRepository {
  def loadPlanTimeline(region: String): Future[Seq[PlanSegment]] = Future {
    if (!Files.exists(path)) Seq.empty
    else
      Files
        .readAllLines(path, StandardCharsets.UTF_8)
        .asScala
        .map(_.trim)
        .filter(_.nonEmpty)
        .flatMap(parseSegment)
        .filter(_.region == region)
        .toSeq
  }

  private def parseSegment(line: String): Option[PlanSegment] = Try {
    def s(k: String): String = JsonLite.str(line, k).getOrElse(sys.error(s"missing $k"))
    def optS(k: String): Option[String] = JsonLite.str(line, k)
    def n(k: String): BigDecimal = JsonLite.num(line, k).getOrElse(sys.error(s"missing $k"))
    def i(k: String): Int = JsonLite.num(line, k).map(_.intValue).getOrElse(sys.error(s"missing $k"))
    def l(k: String): Long = JsonLite.num(line, k).map(_.longValue).getOrElse(sys.error(s"missing $k"))
    def b(k: String): Boolean = JsonLite.bool(line, k).getOrElse(false)

    PlanSegment(
      clusterId = s("cluster_id"),
      organizationId = s("organization_id"),
      region = s("region"),
      kind = s("kind"),
      instanceConfigurationId = s("instance_configuration_id"),
      instanceSizeGb = n("instance_size_gb"),
      instanceCount = i("instance_count"),
      availabilityZones = i("availability_zones"),
      level = optS("level").getOrElse("production"),
      started = Instant.parse(s("started")),
      stopped = optS("stopped").filter(_.nonEmpty).map(Instant.parse),
      planAttemptId = l("plan_attempt_id"),
      isHidden = b("is_hidden"),
      instanceConfigurationVersion = JsonLite.num(line, "instance_configuration_version").map(_.intValue),
      role = optS("role").getOrElse(SegmentRoles.Data)
    )
  }.toOption
}

final class FileWatermarkStore(path: Path)(implicit ec: ExecutionContext) extends WatermarkStore {
  def get(region: String): Future[Option[Instant]] = Future {
    if (!Files.exists(path)) None
    else
      Files
        .readAllLines(path, StandardCharsets.UTF_8)
        .asScala
        .map(_.trim)
        .filter(_.nonEmpty)
        .flatMap { line =>
          for {
            r <- JsonLite.str(line, "region")
            h <- JsonLite.str(line, "hour") if r == region
          } yield Instant.parse(h)
        }
        .lastOption
  }

  def advanceIfContiguous(region: String, hour: Instant): Future[Boolean] = Future {
    val hourFloor = Hours.floor(hour)
    val current = if (!Files.exists(path)) None
    else
      Files
        .readAllLines(path, StandardCharsets.UTF_8)
        .asScala
        .map(_.trim)
        .filter(_.nonEmpty)
        .flatMap { line =>
          for {
            r <- JsonLite.str(line, "region")
            h <- JsonLite.str(line, "hour") if r == region
          } yield Instant.parse(h)
        }
        .lastOption

    val ok = current match {
      case None => true
      case Some(prev) =>
        val expected = prev.plus(1, ChronoUnit.HOURS)
        !hourFloor.isBefore(expected) && !hourFloor.isAfter(expected)
    }
    if (ok) {
      Files.createDirectories(path.getParent)
      val line = s"""{"region":"$region","hour":"$hourFloor"}"""
      Files.writeString(
        path,
        line + "\n",
        StandardCharsets.UTF_8,
        java.nio.file.StandardOpenOption.CREATE,
        java.nio.file.StandardOpenOption.APPEND
      )
    }
    ok
  }
}

final class FileUsageApiClient(outDir: Path)(implicit ec: ExecutionContext) extends UsageApiClient {
  Files.createDirectories(outDir)

  def submit(region: String, records: Seq[CapacityUsageRecord]): Future[Unit] = Future {
    val file = outDir.resolve(s"records-$region.jsonl")
    val lines = records.map(toJson).mkString("\n") + (if (records.nonEmpty) "\n" else "")
    Files.writeString(
      file,
      lines,
      StandardCharsets.UTF_8,
      java.nio.file.StandardOpenOption.CREATE,
      java.nio.file.StandardOpenOption.TRUNCATE_EXISTING
    )
  }

  def submitManifest(region: String, manifest: HourManifest): Future[Unit] = Future {
    val file = outDir.resolve(s"manifest-$region.jsonl")
    val line =
      s"""{"region":"${manifest.region}","hour":"${manifest.hour}","record_count":${manifest.recordCount},"total_gb_hours":${manifest.totalGbHours},"content_hash":"${manifest.contentHash}"}"""
    Files.writeString(
      file,
      line + "\n",
      StandardCharsets.UTF_8,
      java.nio.file.StandardOpenOption.CREATE,
      java.nio.file.StandardOpenOption.APPEND
    )
  }

  private def toJson(r: CapacityUsageRecord): String =
    s"""{"id":"${r.id}","organization_id":"${r.organizationId}","cluster_id":"${r.clusterId}","region":"${r.region}","kind":"${r.kind}","instance_configuration_id":"${r.instanceConfigurationId}","instance_config_name":"${r.instanceConfigName}","level":"${r.level}","usage_timestamp":"${r.usageTimestamp}","creation_timestamp":"${r.creationTimestamp}","usage_count":${r.usageCount},"pli":"${r.pli}","plan_attempt_id":${r.planAttemptId},"is_hidden":${r.isHidden},"role":"${r.role}","instance_configuration_version":${r.instanceConfigurationVersion.fold("null")(_.toString)}}"""
}

/** Tiny JSON field extractor for flat objects — enough for POC JSONL. */
object JsonLite {
  def str(json: String, key: String): Option[String] = {
    val pat = s""""$key"\\s*:\\s*"([^"]*)"""".r
    pat.findFirstMatchIn(json).map(_.group(1))
  }

  def num(json: String, key: String): Option[BigDecimal] = {
    val pat = s""""$key"\\s*:\\s*(-?[0-9]+(?:\\.[0-9]+)?)""".r
    pat.findFirstMatchIn(json).map(m => BigDecimal(m.group(1)))
  }

  def bool(json: String, key: String): Option[Boolean] = {
    val pat = s""""$key"\\s*:\\s*(true|false)""".r
    pat.findFirstMatchIn(json).map(_.group(1) == "true")
  }
}
