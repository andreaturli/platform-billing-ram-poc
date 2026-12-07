package capacitymeter.leadership

/**
 * Sketch of a ZooKeeper-backed leader latch.
 *
 * In the production service, obtain via:
 *   `new ZkLeadershipService(curator).newLeaderLatch(key, contenderId)(logContext)`
 * Never use raw `org.apache.curator.framework.recipes.leader.LeaderLatch`
 * (wartremover `CuratorLeaderLatchAnalyzer`).
 */
trait LeaderLatch {
  def isLeader: Boolean
  def open(): Either[OpenError, LeaderLatch]
  def close(): Either[CloseError, Unit]
  def listen(handler: LeadershipEvent => Unit): Unit
}

sealed trait LeadershipEvent
object LeadershipEvent {
  case object AcquiredLeadership extends LeadershipEvent
  case object LostLeadership extends LeadershipEvent
}

sealed trait OpenError
case class AlreadyOpen(path: String, detail: String) extends OpenError

sealed trait CloseError
case class AlreadyClosed(path: String) extends CloseError
case class NeverOpened(path: String) extends CloseError

/**
 * POC / single-process latch: always leader. Production replaces with
 * `ZkLeadershipService` latch under `/services/capacity-meter/leaders/{region}`.
 */
final class AlwaysLeaderLatch(path: String) extends LeaderLatch {
  private var listeners: List[LeadershipEvent => Unit] = Nil
  private var opened = false

  def isLeader: Boolean = true

  def open(): Either[OpenError, LeaderLatch] =
    if (opened) Left(AlreadyOpen(path, "already open"))
    else {
      opened = true
      listeners.foreach(_(LeadershipEvent.AcquiredLeadership))
      Right(this)
    }

  def close(): Either[CloseError, Unit] =
    if (!opened) Left(NeverOpened(path))
    else {
      opened = false
      listeners.foreach(_(LeadershipEvent.LostLeadership))
      Right(())
    }

  def listen(handler: LeadershipEvent => Unit): Unit =
    listeners = handler :: listeners
}

trait LeadershipService {
  def newLeaderLatch(key: String, contenderId: String): LeaderLatch
}

/** Sketch stand-in for the production ZooKeeper leadership service. */
final class StandaloneLeadershipService extends LeadershipService {
  def newLeaderLatch(key: String, contenderId: String): LeaderLatch =
    new AlwaysLeaderLatch(s"$key#$contenderId")
}
