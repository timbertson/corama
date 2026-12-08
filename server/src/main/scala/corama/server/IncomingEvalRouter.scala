package corama.server

import cats.syntax.all.*
import cats.effect.IO
import cats.effect.Resource
import cats.effect.kernel.Ref
import cats.effect.std.Random
import corama.*
import cats.effect.Clock
import scala.util.Failure
import scala.util.Success
import scala.util.Try
import corama.error.ApiError

// manages incoming eval messages for a single instance
// TODO: do we need to prevent leaks? Should we cap slot availability?
class IncomingEvalRouter(config: ClusterConfig, slots: Ref[IO, Map[EvalId, LocalEvalSink[Any]]])(using Random[IO]) {
	private val timeoutError = new RuntimeException(s"Eval timed out after ${config.evalTimeout.toSeconds}s")
	
	def cleanupLoop: IO[Nothing] = {
		// TODO: cleanup eagerly in response to an eval completing, and only cleanup
		// expired slots here
		(IO.sleep(config.evalTimeout * 1.5) *> cleanupSlots).foreverM
	}
	
	private def cleanupSlots: IO[Unit] = {
		Clock[IO].realTimeInstant.flatMap { now =>
			// first get the IDs of completed slots
			slots.get.flatMap { slotMap =>
				slotMap.toList.traverseFilter { (evalId, slot) =>
					slot.isComplete.flatMap { isComplete =>
						if (isComplete) {
							IO.pure(Some(evalId))
						} else if (slot.deadline.isBefore(now)) {
							slot.fail(timeoutError).as(Some(evalId))
						} else {
							IO.pure(None)
						}
					}
				}.flatMap { (expiredIds: List[EvalId]) =>
					// then update the map
					slots.update(_.removedAll(expiredIds))
				}
			}
		}
	}
	
	def install[A](destination: LocalEvalSink[A]): IO[Unit] = {
		destination.setOwner(this) *>
		slots.update { slotMap =>
			slotMap.updated(destination.origin.evalId, destination.asInstanceOf[LocalEvalSink[Any]])
		}
	}

	def uninstall[A](evalId: EvalId): IO[Unit] = {
		slots.update(_.removed(evalId))
	}

	def invoke(evalId: EvalId, edge: EdgeId, value: Try[Option[Bytes]]): IO[Unit] = {
		for {
			map <- slots.get
			slot <- map.get(evalId).fold(IO.raiseError(ApiError.notFound(s"No slot for $evalId")))(IO.pure)
			_ <- value match {
				case Success(bytesOpt) => {
					bytesOpt.traverse { bytes =>
						IO.fromTry(Codec.decode(slot.agg.codec, bytes))
					}.flatMap(slot.notify(edge, _))
				}
				case Failure(e) => slot.fail(e)
			}
		} yield ()
	}
}

object IncomingEvalRouter {
	def apply(config: ClusterConfig): ActiveResource[IO, IncomingEvalRouter] = {
		val acquire = Ref[IO].of(Map.empty[EvalId, LocalEvalSink[Any]]).map(new IncomingEvalRouter(config, _))
		ActiveResource(Resource.eval(acquire).map(router => (router, router.cleanupLoop)))
	}
}

