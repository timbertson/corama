package corama.client

import cats.syntax.all.*
import scala.concurrent.duration.*
import cats.effect.IO
import retry.RetryPolicy
import retry.RetryPolicies
import retry.ResultHandler
import flogger.Log
import flogger.SyncIOLogging
import flogger.api.Level
import cats.effect.SyncIO
import retry.HandlerDecision
import retry.RetryDetails
import corama.error.ApiError
import corama.error.ErrorTag
import corama.error.ErrorTag.NotLeader
import corama.error.ErrorTag.NotFound
import corama.error.ErrorTag.Timeout
import corama.error.ErrorTag.Unknown
import corama.InstanceId
import flogger.SyncIOLog
import flogger.SyncLogging
import flogger.IOLogging
import cats.effect.Ref

case class RetryConfig(
	limit: Int,
	interval: FiniteDuration,
	backoffFactor: Float,
)

object Retry extends SyncIOLogging {
	val default: RetryPolicy[IO, Any] =
		RetryPolicies.fibonacciBackoff[IO](1.second).join(RetryPolicies.limitRetries[IO](10))

	// Error handler that's aware of leadership hints. Won't retry the same leader
	// TODO: update the logic behind `getLeader` with the new information if it succeeds?
	private class LeaderAwareHandler[A](
		attemptedLeaders: Ref[IO, Set[InstanceId]],
		currentLeader: Ref[IO, InstanceId],
	)(implicit log: Log[SyncIO]) extends ResultHandler[IO, Throwable, A] with SyncIOLogging {

		override def apply(t: Throwable, details: RetryDetails): IO[HandlerDecision[IO[A]]] = {
			ErrorTag.extract(t) match {
				case NotLeader(Some(newLeader)) =>
					attemptedLeaders.modify { set =>
						if (set.contains_(newLeader)) {
							(set, false)
						} else {
							(set.incl(newLeader), true)
						}
					}.flatMap {
						case false => IO.pure(HandlerDecision.Stop)
						case true => {
							log.info(s"Retrying on newly discovered leader: $newLeader").to[IO] *>
							currentLeader.set(newLeader) *>
							IO.pure(HandlerDecision.Continue)
						}
					}
				
				// TODO add other nonretriable codes
				case NotFound | NotLeader(None) => IO.pure(HandlerDecision.Stop)

				case _ => {
					log.isEnabledFor(Level.Debug).flatMap {
						case true => log.debug(s"Retrying request (retries:${details.retriesSoFar}, delay:${details.cumulativeDelay.toMillis}ms)", t)
						case false => log.info(s"Retrying request (retries:${details.retriesSoFar}, delay:${details.cumulativeDelay.toMillis}ms): $t")
					}.to[IO].as(HandlerDecision.Continue)
				}
			}
		}
	}
	
	def followLeadership[A](config: RetryPolicy[IO, Any], getLeader: IO[InstanceId])(block: InstanceId => IO[A])(using log: Log[SyncIO]): IO[A] = {
		for {
			initial <- getLeader
			currentLeader <- Ref[IO].of(initial)
			attemptedLeaders <- Ref[IO].of(Set(initial))
			handler = new LeaderAwareHandler(attemptedLeaders, currentLeader)
			result <- retry.retryingOnErrors(currentLeader.get.flatMap(block))(
				config,
				handler
			)
		} yield result
	}
}
