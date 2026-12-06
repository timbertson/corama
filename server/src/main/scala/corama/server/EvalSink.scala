package corama.server

import cats.effect.Clock
import cats.effect.Deferred
import cats.effect.IO
import cats.effect.SyncIO
import cats.effect.kernel.Ref
import cats.syntax.all.*
import corama.*
import corama.internal.HexString
import flogger.*
import flogger.api.Level

import java.time.Instant
import scala.util.*


// // TODO: remove?
// trait EvalSink[R] {
// 	val varId: VarId

// 	def notify(edge: EdgeId, value: Option[R]): IO[Unit]

// 	def completeList(edge: EdgeId, values: List[R]): IO[Unit]
// }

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
	owner: Ref[IO, Option[IncomingEvalRouter]],
) extends EvalSource with IOLogging {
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
	
	def setOwner(owner: IncomingEvalRouter) = {
		this.owner.set(Some(owner))
	}
	
	def await: IO[R] =
		log.isEnabledFor(Level.Debug).to[IO].flatMap(IO.whenA(_) {
			xorState.get.flatMap { state =>
				log.debug(s"Awaiting... (current value ${HexString(state)})").to[IO]
			}
		}) *>
		done.get.flatMap { result =>
			log.debug(s"Await returning $result").to[IO] *>
			owner.get.flatMap(_.traverse(_.uninstall(origin.evalId))).as(result)
		}.flatMap(IO.fromTry)

	def isComplete: IO[Boolean] = done.tryGet.map(_.isDefined)
}

private [corama] object EvalSink {
	def local[R](
		deadline: Instant,
		instanceId: InstanceId,
		out: VarId,
		agg: Agg[R],
		start: EdgeId
	)(using log: Log[SyncIO]): SyncIO[LocalEvalSink[R]] = {
		for {
			now <- Clock[SyncIO].realTimeInstant
			evalId <- EvalId.generate
			xorState <- Ref.in[SyncIO, IO, Long](start.id)
			acc <- Ref.in[SyncIO, IO, R](agg.zero)
			owner <- Ref.in[SyncIO, IO, Option[IncomingEvalRouter]](None)
			done <- Deferred.in[SyncIO, IO, Try[R]]
			sinkLog = log.addContext("evalId" -> HexString(evalId.id))
		} yield new LocalEvalSink(Origin(instanceId, evalId), out, agg, sinkLog, xorState, acc, deadline, done, owner)
	}
}

