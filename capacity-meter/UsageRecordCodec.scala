package capacitymeter

import java.time.Instant

import io.circe.Json
import io.circe.syntax._

/**
 * Maps capacity-meter records → usage-api stage-1 JSON via Circe
 * (Circe JSON support).
 *
 * Snake_case field names match Circe `Configuration.default.withSnakeCaseMemberNames`.
 *
 * Stage-1 `usage.quantity` is int64. We send micro-GB-hours
 * (`floor(gb_hours * 1e6)`) with `period_seconds=3600` and unit metadata so
 * Glue (stage 3) can set `usage.count` / `usage.pli`.
 */
object UsageRecordCodec {

  def encodeBatch(cfg: UsageApiConfig, records: Seq[CapacityUsageRecord]): String =
    Json.arr(records.map(r => encodeOneJson(cfg, r)): _*).noSpaces

  def encodeOne(cfg: UsageApiConfig, r: CapacityUsageRecord): String =
    encodeOneJson(cfg, r).noSpaces

  def encodeOneJson(cfg: UsageApiConfig, r: CapacityUsageRecord): Json = {
    val qty = toMicroGbHours(r.usageCount)
    val meta = Json.obj(
      "instance_configuration_id" -> r.instanceConfigurationId.asJson,
      "instance_config_name" -> r.instanceConfigName.asJson,
      "level" -> r.level.asJson,
      "kind" -> r.kind.asJson,
      "plan_attempt_id" -> r.planAttemptId.toString.asJson,
      "pli_hint" -> r.pli.asJson,
      "role" -> r.role.asJson,
      "instance_configuration_version" -> r.instanceConfigurationVersion.map(_.toString).asJson,
      "is_hidden" -> r.isHidden.toString.asJson,
      "unit" -> Json.fromString("micro_gb_hour"),
      "organization_id" -> r.organizationId.asJson
    )
    Json.obj(
      "id" -> r.id.asJson,
      "usage_timestamp" -> r.usageTimestamp.toString.asJson,
      "creation_timestamp" -> r.creationTimestamp.toString.asJson,
      "usage" -> Json.obj(
        "type" -> cfg.usageType.asJson,
        "quantity" -> qty.asJson,
        "period_seconds" -> Json.fromInt(3600),
        "sub_type" -> r.instanceConfigName.asJson,
        "metadata" -> meta
      ),
      "source" -> Json.obj(
        "id" -> cfg.sourceId.asJson,
        "instance_group_id" -> r.clusterId.asJson,
        "instance_group_type" -> Json.fromString("stateful_deployment"),
        "metadata" -> Json.obj(
          "cluster_id" -> r.clusterId.asJson,
          "region" -> r.region.asJson
        )
      )
    )
  }

  def encodeManifest(cfg: UsageApiConfig, region: String, m: HourManifest): String = {
    val id = s"manifest|$region|${m.hour}"
    val qty = toMicroGbHours(m.totalGbHours)
    val now = Instant.now()
    val meta = Json.obj(
      "region" -> region.asJson,
      "hour" -> m.hour.toString.asJson,
      "record_count" -> m.recordCount.toString.asJson,
      "content_hash" -> m.contentHash.asJson,
      "unit" -> Json.fromString("micro_gb_hour"),
      "kind" -> Json.fromString("hour_manifest")
    )
    Json
      .arr(
        Json.obj(
          "id" -> id.asJson,
          "usage_timestamp" -> m.hour.toString.asJson,
          "creation_timestamp" -> now.toString.asJson,
          "usage" -> Json.obj(
            "type" -> cfg.manifestUsageType.asJson,
            "quantity" -> qty.asJson,
            "period_seconds" -> Json.fromInt(3600),
            "metadata" -> meta
          ),
          "source" -> Json.obj(
            "id" -> cfg.sourceId.asJson,
            "instance_group_id" -> region.asJson,
            "instance_group_type" -> Json.fromString("stateful_deployment"),
            "metadata" -> Json.obj(
              "region" -> region.asJson,
              "cluster_id" -> Json.fromString("__region_manifest__")
            )
          )
        )
      )
      .noSpaces
  }

  def toMicroGbHours(gbHours: BigDecimal): Long =
    (gbHours * BigDecimal(1000000)).setScale(0, BigDecimal.RoundingMode.HALF_UP).longValue
}
