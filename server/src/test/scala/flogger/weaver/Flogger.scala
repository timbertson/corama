package flogger.weaverlog
import flogger.*
import _root_.weaver.{Log => WeaverLog}
import cats.effect.*
import cats.~>
import cats.effect.unsafe.{IORuntime, IORuntimeConfig, Scheduler}
import scala.concurrent.ExecutionContextExecutor
import scala.concurrent.duration.FiniteDuration

object SyncIOUtil {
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
