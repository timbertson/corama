package flogger.weaverlog
import flogger.*
import _root_.weaver.{Log => WeaverLog}
import cats.effect.*
import flogger.api.Level
import java.{util => ju}
import _root_.weaver.SourceLocation
import scala.jdk.CollectionConverters.*

// class WeaverLogOutputSync(wl: WeaverLog[SyncIO], implicitOutput: LogOutput[SyncIO]) extends LogOutput[SyncIO] {
// 	override val name: String = implicitOutput.name

// 	override def isEnabledFor(level: Level): SyncIO[Boolean] = SyncIO.pure(true)

// 	override def log(level: Level, jctx: ju.Map[String, String], msg: => String): SyncIO[Unit] =
// 		log(level, jctx, msg, null)

// 	override def log(level: Level, jctx: ju.Map[String, String], msg: => String, error: Throwable): SyncIO[Unit] = {
// 		// construct a fake source location that's slightly better than everything coming from this file
// 		implicit val sl: SourceLocation = SourceLocation(
// 			filePath = implicitOutput.name,
// 			fileRelativePath = implicitOutput.name,
// 			line = 0,
// 			sourceLineAndColumn = None
// 		)
// 		val ctx = jctx.asScala.toMap
// 		if (error == null) {
// 			level match {
// 				case Level.Error => wl.error(msg, ctx)
// 				case Level.Warn => wl.warn(msg, ctx)
// 				case Level.Info => wl.info(msg, ctx)
// 				case Level.Debug => wl.debug(msg, ctx)
// 				case Level.Trace => wl.debug(msg, ctx)
// 			}
// 		} else {
// 			level match {
// 				case Level.Error => wl.error(msg, ctx, error)
// 				case Level.Warn => wl.warn(msg, ctx, error)
// 				case Level.Info => wl.info(msg, ctx, error)
// 				case Level.Debug => wl.debug(msg, ctx, error)
// 				case Level.Trace => wl.debug(msg, ctx, error)
// 			}
// 		}
// 	}
// }

// class WeaverLogCtxSync(wl: WeaverLog[SyncIO], val context: ju.Map[String, String]) extends Log[SyncIO] {

// 	override def unsafeContext: ju.Map[String, String] = context

// 	override def output(implicit implicitOutput: LogOutput[SyncIO]): LogOutput[SyncIO] = {
// 		new WeaverLogOutputSync(wl, implicitOutput)
// 	}

// 	override def addContext(ctx: (String, String)*): Log[SyncIO] = new WeaverLogCtxSync(wl, Log.Impl.addContext(context, ctx))
// }

// // Note: intended to be used at the root level, so there should be no context requiring propagation
// implicit def weaverLogCtx(implicit wl: WeaverLog[IO]): Log[SyncIO] =
// 	new WeaverLogCtxSync(SyncIOUtil.syncLog(wl), Log.emptyCtx)


object SyncIOUtil {
	import cats.~>
	import cats.effect.{IO, SyncIO}
	import cats.effect.unsafe.{IORuntime, IORuntimeConfig, Scheduler}
	import scala.concurrent.ExecutionContextExecutor
	import scala.concurrent.duration.FiniteDuration

	private val callingThreadEC: ExecutionContextExecutor = new ExecutionContextExecutor {
		def execute(r: Runnable): Unit = r.run()
		def reportFailure(t: Throwable): Unit = t.printStackTrace()
	}

	private val noopScheduler: Scheduler = new Scheduler {
		def sleep(delay: FiniteDuration, task: Runnable): Runnable = () => ()
		def nowMillis(): Long = System.currentTimeMillis()
		def monotonicNanos(): Long = System.nanoTime()
	}

	private val callingThreadRuntime: IORuntime = IORuntime(
		compute = callingThreadEC,
		blocking = callingThreadEC,
		scheduler = noopScheduler,
		shutdown = () => (),
		config = IORuntimeConfig()
	)

	private val ioToSyncIO: IO ~> SyncIO = new (IO ~> SyncIO) {
		def apply[A](fa: IO[A]): SyncIO[A] =
			SyncIO.delay(fa.unsafeRunSync()(using callingThreadRuntime))
	}

	// Convert weaver.Log[IO] to weaver.Log[SyncIO]:
	def syncLog(log: WeaverLog[IO]): WeaverLog[SyncIO] = log.mapK(ioToSyncIO)
}
