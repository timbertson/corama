package corama

import cats.syntax.all._
import weaver.Expectations
import cats.Show
import weaver.scalacheck.Checkers
import weaver.SimpleIOSuite
import cats.Monoid
import weaver.scalacheck.CheckConfig
import flogger.weavercompat.WeaverLogging
import flogger.SyncLogging

abstract class CoramaSuite extends SimpleIOSuite with Checkers with WeaverLogging with SyncLogging {
	// TODO: more in CI?
	override def checkConfig: CheckConfig = super.checkConfig
		.withMinimumSuccessful(50)
		.withPerPropertyParallelism(1)

	def expectSeq(expectations: Seq[Expectations]): Expectations = {
		if (expectations.isEmpty) {
			Monoid[Expectations].empty // "success", but accessible outside the helpers trait
		} else {
			expectations.reduce(_ and _)
		}
	}
	def expectAll(expectations: Expectations*): Expectations = expectSeq(expectations)

	// usage: expect(clue(hint("unrelated")).as(items).length == 1)
	def hint[A](value: A) = new CoramaSuite.Hint(value)

	implicit def showAny[A]: Show[A] = Show.fromToString
}


object CoramaSuite {
	class Hint[A](value: A) {
		override def toString(): String = value.toString()
		def as[B](b: B) = b
	}
}
