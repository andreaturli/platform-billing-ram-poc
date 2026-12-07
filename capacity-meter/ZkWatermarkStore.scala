package capacitymeter

import java.nio.charset.StandardCharsets
import java.time.Instant
import java.time.temporal.ChronoUnit
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal

import org.apache.curator.framework.{CuratorFramework, CuratorFrameworkFactory}
import org.apache.curator.retry.ExponentialBackoffRetry
import org.apache.zookeeper.KeeperException
import org.apache.zookeeper.data.Stat

/**
 * Per-region watermark in ZooKeeper (prod).
 *
 * Path: `{basePath}/{region}` → UTF-8 ISO-8601 of last fully ACK'd hour
 * (default base `/services/capacity-meter/watermarks`).
 *
 * `advanceIfContiguous` uses versioned setData so concurrent leaders cannot skip hours.
 *
 * Production landing notes:
 * - Prefer a typed ZooKeeper entity repository over hand-rolled node models.
 * - Build Curator through the shared framework helper with the service ACL provider.
 * - Use Curator's async helpers for get/set when on the Pekko dispatcher.
 * - Leadership latch lives on a sibling path under `/services/capacity-meter/leaders/{region}`
 *   via the ZooKeeper leadership service, never a raw Curator `LeaderLatch`.
 */
final class ZkWatermarkStore(cfg: WatermarkConfig, curator: CuratorFramework)(
  implicit ec: ExecutionContext
) extends WatermarkStore {

  private val base = cfg.basePath.stripSuffix("/")

  def get(region: String): Future[Option[Instant]] = Future {
    read(regionPath(region)).map(_._1)
  }

  def advanceIfContiguous(region: String, hour: Instant): Future[Boolean] = Future {
    val hourFloor = Hours.floor(hour)
    val path = regionPath(region)
    ensureParent()

    val current = read(path)
    val contiguous = current match {
      case None => true
      case Some((prev, _)) =>
        val expected = prev.plus(1, ChronoUnit.HOURS)
        !hourFloor.isBefore(expected) && !hourFloor.isAfter(expected)
    }
    if (!contiguous) false
    else writeContiguous(path, hourFloor, current.map(_._2))
  }

  private def writeContiguous(path: String, hourFloor: Instant, version: Option[Int]): Boolean = {
    val payload = hourFloor.toString.getBytes(StandardCharsets.UTF_8)
    try {
      version match {
        case None =>
          createOrRecover(path, hourFloor, payload)
        case Some(ver) =>
          curator.setData().withVersion(ver).forPath(path, payload)
          true
      }
    } catch {
      case _: KeeperException.BadVersionException => false
      case NonFatal(e)                            => throw e
    }
  }

  private def createOrRecover(path: String, hourFloor: Instant, payload: Array[Byte]): Boolean =
    try {
      curator.create().creatingParentsIfNeeded().forPath(path, payload)
      true
    } catch {
      case _: KeeperException.NodeExistsException =>
        read(path) match {
          case Some((prev, _)) if prev == hourFloor =>
            true
          case Some((prev, ver)) if prev.plus(1, ChronoUnit.HOURS) == hourFloor =>
            try {
              curator.setData().withVersion(ver).forPath(path, payload)
              true
            } catch {
              case _: KeeperException.BadVersionException => false
            }
          case _ =>
            false
        }
    }

  private def read(path: String): Option[(Instant, Int)] = {
    val stat = new Stat()
    try {
      val bytes = curator.getData.storingStatIn(stat).forPath(path)
      if (bytes == null || bytes.isEmpty) None
      else Some((Instant.parse(new String(bytes, StandardCharsets.UTF_8).trim), stat.getVersion))
    } catch {
      case _: KeeperException.NoNodeException => None
    }
  }

  private def regionPath(region: String): String = s"$base/$region"

  private def ensureParent(): Unit =
    try {
      if (curator.checkExists().forPath(base) == null)
        curator.create().creatingParentsIfNeeded().forPath(base, Array.emptyByteArray)
    } catch {
      case _: KeeperException.NodeExistsException => ()
    }

  /** Close underlying Curator client (call on process shutdown). */
  def close(): Unit = curator.close()
}

object ZkWatermarkStore {
  def connect(cfg: WatermarkConfig)(implicit ec: ExecutionContext): ZkWatermarkStore = {
    val builder = CuratorFrameworkFactory
      .builder()
      .connectString(cfg.connectString)
      .sessionTimeoutMs(cfg.sessionTimeoutMs)
      .connectionTimeoutMs(cfg.connectionTimeoutMs)
      .retryPolicy(new ExponentialBackoffRetry(1000, 3))
    val withNs = if (cfg.namespace.nonEmpty) builder.namespace(cfg.namespace) else builder
    val client = withNs.build()
    client.start()
    if (!client.blockUntilConnected(cfg.connectionTimeoutMs, java.util.concurrent.TimeUnit.MILLISECONDS)) {
      client.close()
      sys.error(s"ZooKeeper connect timed out: ${cfg.connectString}")
    }
    new ZkWatermarkStore(cfg, client)
  }
}
