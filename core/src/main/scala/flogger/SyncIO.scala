package flogger

import cats.effect.SyncIO

// TODO: upstream
trait SyncIOLogging {
	protected implicit val logOutputSyncIO: LogOutput[SyncIO] = LogOutput[SyncIO](this.getClass)
}

// object LogSync {
// 	/** Interpret a Log[SyncIO] as a Log[IO].
// 	 *  Unlike Logger.from(), this doesn't discard the output
// 	 */
// 	def toIO(sync: Log[SyncIO])(implicit syncOut: LogOutput[SyncIO]): Log[IO] = {
// 		new Log[IO] {
// 			override def output(implicit ioOut: LogOutput[IO]): LogOutput[IO] =
// 				new LogOutput[IO] {
// 					val name = syncOut.name

// 					def log(l: Level, ctx: ju.Map[String, String], msg: => String): IO[Unit] =
// 						IO(sync.output(using syncOut).log(l, ctx, msg).unsafeRunSync())

// 					def log(l: Level, ctx: ju.Map[String, String], msg: => String, err: Throwable): IO[Unit] =
// 						IO(sync.output(using syncOut).log(l, ctx, msg, err).unsafeRunSync())

// 					def isEnabledFor(l: Level): IO[Boolean] =
// 						IO(sync.isEnabledFor(l)(using syncOut).unsafeRunSync())
// 				}

// 			def unsafeContext: ju.Map[String, String] = sync.unsafeContext
// 			def addContext(ctx: (String, String)*): Log[IO] = LogSync.toIO(sync.addContext(ctx*))
// 		}
// 	}
// }
