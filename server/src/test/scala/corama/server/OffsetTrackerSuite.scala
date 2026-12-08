package corama.server

import corama.CoramaSuite
import scala.util.Try
import cats.syntax.all.*

object OffsetTrackerSuite extends CoramaSuite {
	val base = 55L

	// It's a property of ServerTask that this cannot happen
	pureTest("explodes when completing an offset greater than 64 ahead of the base") {
		val result = Try(
			OffsetState.from(base).markComplete(base + OffsetTracker.MAX_INFLIGHT_ACKS.toLong + 1L)
		)
		expect(
			clue(result).toEither.swap.map(_.getMessage()) == Right("log index 120 is more than MAX_INFLIGHT_ACKS beyond current base (55)")
		)
	}

	pureTest("allows completing up to MAX_INFLIGHT_ACKS ahead") {
		val max = 55L + OffsetTracker.MAX_INFLIGHT_ACKS
		expect(
			clue(OffsetState.from(base).markComplete(max)).isComplete(max)
		)
	}
	
	pureTest("resolving MAX_INFLIGHT_ACKS at once") {
		val nearlyComplete = Range.inclusive(OffsetTracker.MAX_INFLIGHT_ACKS, 2, -1)
			.foldLeft(OffsetState.zero) { (state, index) =>
			state.markComplete(index)
		}
		val complete = nearlyComplete.markComplete(1L)
		expect.all(
			clue(nearlyComplete).base === 0L,
			clue(complete).base === OffsetTracker.MAX_INFLIGHT_ACKS
		)
	}

	pureTest("increments as much as possible after each completion") {
		val initial = OffsetState.from(base)
		val futureCompleted = initial
			.markComplete(base + 2)
			.markComplete(base + 5)
			.markComplete(base + 7)
			.markComplete(base + 3)
			.markComplete(base + 4)
		expect.all(
			clue(futureCompleted).base == base,
			clue(futureCompleted.markComplete(base + 1)).base == base + 5
		)
	}

	pureTest("completing a prior offset is a no-op") {
		val initial = OffsetState.from(base)
		expect(
			clue(initial.markComplete(base - 2L)) == initial
		)
	}
}
