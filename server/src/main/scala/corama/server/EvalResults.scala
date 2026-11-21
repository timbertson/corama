package corama.server

import cats.effect.std.Random
import cats.syntax.all.*
import cats.effect.IO
import cats.effect.kernel.Ref
import corama.*
import corama.error.Util.*

import scala.util.*
import flogger.*
import cats.effect.Deferred
import corama.internal.HexString
import corama.internal.HexId
import cats.effect.SyncIO
import java.time.Instant
import scala.concurrent.duration.FiniteDuration
import cats.effect.Clock
import flogger.api.Level

// Tracker for every topology spawned by a given depot append (or query)
private[corama] final class EvalResults(results: Map[TopologyId, LocalEvalSink[?]])(using log: Log[SyncIO]) extends SyncIOLogging {
	def forTopology[R](topology: Topology[?, R]): Try[LocalEvalSink[R]] =
		results.get(topology.id)
			.toRight(err(s"TopologyResults(${topology.id}) not found")).toTry
			.map(_.asInstanceOf[LocalEvalSink[R]])

	def await: IO[Map[TopologyId, Any]] = results.toList.traverse { (id, results) =>
		log.debug(s"Awaiting results for append on topology $id").to[IO] *>
		results.await.map(id -> _).flatMap { r =>
			log.debug(s"Got results from append on topology $id").to[IO].as(r)
		}
	}.map(_.toMap)
}

private[corama] object EvalResults extends SyncIOLogging {
	def apply(clusterConfig: ClusterConfig, instanceId: InstanceId, topologies: List[Topology[?, ?]])(using baseLog: Log[SyncIO]): SyncIO[EvalResults] = {
		baseLog.debug(s"Creating a local result sink for ${topologies.map(_.id)}") *>
		(topologies.traverse { topology =>
			given log: Log[SyncIO] = baseLog.addContext("topology" -> topology.id.value.toString())
			EvalSink.local[topology.Result](
				clusterConfig.evalTimeout,
				instanceId,
				topology.output.vid,
				topology.agg,
				EdgeId.startingEdge(topology.id)
			).map(topology.id -> _)
		}.map { topologyResults =>
			new EvalResults(topologyResults.toMap)
		})
	}
}


case class EdgeId(id: Long) extends HexId {
	// A single ID with parent & ID XOR'd can close the parent edge and atomically spawn a child edge
	def xor(other: EdgeId) = EdgeId(id ^ other.id)
	override def toString(): String = s"EdgeId($hex)"
}

object EdgeId {
	val empty = EdgeId(0L)

	private[corama] def startingEdge(topologyId: TopologyId) =
		// edge IDs must not start at 0
		EdgeId(topologyId.value.toLong + 1)

	def generate(using rnd: Random[SyncIO]): SyncIO[EdgeId] = {
		rnd.nextLong.map(apply)
	}
	
	def union(ids: List[EdgeId]) = ids.foldLeft(empty)(_.xor(_))
}

// TODO: remove?
trait EvalSink[R] {
	val varId: VarId

	def notify(edge: EdgeId, value: Option[R]): IO[Unit]

	def completeList(edge: EdgeId, values: List[R]): IO[Unit]
}

sealed trait EvalSource {
	val origin: Origin
}

case class Origin(
	instanceId: InstanceId,
	evalId: EvalId, // unique key for this specific append / query root
) extends EvalSource {
	val origin = this
}

/* The object which lives on the origin instance for a given evaluation.
 * Performs aggregation, and tracks the event tree. The tree is extended by xoring a
 * (randomly generated) edge ID, and is complete when every edge extension
 * is canceled out (i.e. the state returns to zero).
 *
 * This technique is based on https://storm.apache.org/releases/2.6.0/Acking-framework-implementation.html
 */
private[corama] final class LocalEvalSink[R](
	val origin: Origin,
	val varId: VarId,
	val agg: Agg[R],
	log: Log[SyncIO],
	xorState: Ref[IO, Long],
	acc: Ref[IO, R],
	val deadline: Instant,
	done: Deferred[IO, Try[R]],
) extends EvalSink[R] with EvalSource with SyncIOLogging {
	def asAny: LocalEvalSink[Any] = this.asInstanceOf[LocalEvalSink[Any]]

	// NOTE: this can open a new edge, close an edge, or do _both_
	// (by xoring an open edge with a new edge, the open one is closed
	// and the new one is opened atomically)
	def notify(edge: EdgeId, value: Option[R]) = {
		for {
			_ <- value.traverse_(value => acc.updateAndGet(x => agg.combine(x, value)))
			xorValue <- xorState.updateAndGet(x => x ^ edge.id)
			_ <- log.debug(s"Received notification $edge|${value.fold("None")(_ => "Some")}, state(${HexString(xorValue ^ edge.id)} => ${HexString(xorValue)})").to[IO]
			_ <- IO.whenA(xorValue === 0L) {
				log.debug(s"eval complete").to[IO] *>
				acc.get.flatMap(x => done.complete(Success(x))).flatMap { wasFirst =>
					IO.whenA(!wasFirst) {
						log.warn(s"results returned more than once").to[IO]
					}
				}
			}
		} yield ()
	}

	def completeList(edge: EdgeId, values: List[R]) = notify(edge, Option.when(!values.isEmpty)(agg.merge(values)))

	def fail(t: Throwable): IO[Unit] = done.complete(Failure(t)).void
	
	def await: IO[R] =
		log.isEnabledFor(Level.Debug).to[IO].flatMap(IO.whenA(_) {
			xorState.get.flatMap { state =>
				log.debug(s"Awaiting... (current value ${HexString(state)})").to[IO]
			}
		}) *>
		done.get.flatMap(r => log.debug(s"Await returning $r").to[IO].as(r)).flatMap(IO.fromTry)
}

private [corama] object EvalSink {
	def local[R](timeout: FiniteDuration, instanceId: InstanceId, out: VarId, agg: Agg[R], start: EdgeId)(using log: Log[SyncIO]): SyncIO[LocalEvalSink[R]] = {
		for {
			now <- Clock[SyncIO].realTimeInstant
			deadline = now.plusMillis(timeout.toMillis)
			evalId <- EvalId.generate
			xorState <- Ref.in[SyncIO, IO, Long](start.id)
			acc <- Ref.in[SyncIO, IO, R](agg.zero)
			done <- Deferred.in[SyncIO, IO, Try[R]]
			sinkLog = log.addContext("evalId" -> HexString(evalId.id))
		} yield new LocalEvalSink(Origin(instanceId, evalId), out, agg, sinkLog, xorState, acc, deadline, done)
	}
}
