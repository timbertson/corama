package corama.server

import scala.concurrent.duration.*
import cats.syntax.all.*
import weaver.Expectations
import flogger.Log
import cats.effect.IO
import cats.effect.testkit.TestControl
import flogger.LogOutput
import java.{util => ju}
import flogger.api.Level
import cats.effect.Ref
import scala.collection.immutable.Queue
import cats.effect.unsafe.IORuntimeConfig
import org.scalacheck.Gen
import cats.effect.SyncIO
import flogger.SyncLogging

object TestUtil extends SyncLogging {
	val LOGCAPTURE: Boolean = sys.env.get("LOGCAPTURE") =!= Some("0")

	class LogBuffer(underlying: Log[SyncIO]) {
		val ref = Ref.unsafe[SyncIO, Queue[(Level, ju.Map[String, String], String, Option[Throwable])]](Queue.empty)
		
		def flush: SyncIO[Unit] = {
			val output = underlying.output
			ref.get.flatMap { entries =>
				entries.traverse_ {
					case (level, ctx, msg, err) => err match {
						case Some(err) => output.log(level, ctx, msg, err)
						case None => output.log(level, ctx, msg)
					}
				}
			}
		}
	}

	object LogBuffer {
		class LogOutputWrapper(ref: LogBuffer, underlying: LogOutput[SyncIO]) extends LogOutput[SyncIO] {
			override val name: String = underlying.name

			override def log(level: Level, ctx: ju.Map[String, String], msg: => String): SyncIO[Unit] = {
				ref.ref.update(_.appended((level, ctx, msg, None)))
			}

			override def log(level: Level, ctx: ju.Map[String, String], msg: => String, error: Throwable): SyncIO[Unit] = {
				ref.ref.update(_.appended((level, ctx, msg, Some(error))))
			}

			override def isEnabledFor(level: Level): SyncIO[Boolean] = underlying.isEnabledFor(level)
		}

		class LogWrapper(ref: LogBuffer, underlying: Log[SyncIO]) extends Log[SyncIO] {
			override def output(implicit implicitOutput: LogOutput[SyncIO]): LogOutput[SyncIO] =
				new LogOutputWrapper(ref, underlying.output(using implicitOutput))

			override def unsafeContext: ju.Map[String, String] = underlying.unsafeContext

			override def addContext(ctx: (String, String)*): Log[SyncIO] = {
				new LogWrapper(ref, underlying.addContext(ctx*))
			}
		}
	}

	class RunSyncFn(seed: String) extends Expectations.Helpers {
		def apply(io: Log[SyncIO] ?=> IO[Expectations])(using baseLog: Log[SyncIO]): Expectations = {
			val ref = new LogBuffer(baseLog)
			given log: Log[SyncIO] = if (LOGCAPTURE) {
				new LogBuffer.LogWrapper(ref, baseLog)
			} else {
				Log.empty
			}
			val fullTask: IO[Expectations] = {
				log.info(s"-- starting test case").to[IO] *> io.timeout(10.minutes).attempt.flatMap {
					case Left(err) => ref.flush.to[IO] *> IO.raiseError(err)
					case Right(expectations) => {
						IO.whenA(expectations.run.isInvalid) {
							ref.flush.to[IO]
						}.as(expectations)
					}
				}
			}

			val runtimeConfig = IORuntimeConfig(
				cancelationCheckThreshold = 1,
				autoYieldThreshold = 2, // must be >1
			)
			try {
				val runtime = cats.effect.unsafe.implicits.global
				TestControl.executeEmbed(fullTask, seed = Some(seed), config = runtimeConfig).unsafeRunSync()(using runtime)
			} catch {
				case e => {
					ref.flush.unsafeRunSync()
					failure(GrpcError.format(e))
				}
			}
		}
	}
	
	object RunSync {
		val gen: Gen[RunSyncFn] = Gen.long.map { l =>
			val seed = java.util.Base64.getEncoder().encodeToString(l.toString().getBytes())
			new RunSyncFn(seed)
		}
	}
}
