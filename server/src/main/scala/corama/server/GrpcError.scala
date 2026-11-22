package corama.server

import awry.Error
import cats.MonadError
import cats.syntax.all.*
import io.grpc.StatusRuntimeException
import io.grpc.StatusException
import awry.TaggedError
import corama.error.ErrorTag

object GrpcError {
	def wrap[F[_], A](block: F[A])(using err: MonadError[F, Throwable]): F[A] = {
		block.handleErrorWith { t =>
			err.raiseError(t match {
				case _: StatusRuntimeException | _: StatusException => t
				case other: Throwable =>
					val tag = TaggedError.extract[ErrorTag](other).map(_.tag).getOrElse(ErrorTag.Unknown)
					// TODO: awry
					StatusRuntimeException.apply(tag.grpcCode.toStatus().withDescription(format(t)))
			})
		}
	}
	
	def format(t: Throwable): String = {
		Error.extract(t) match {
			case Some(e) => Error.showWithContext(e)
			case None => {
				val base = s"${t.getClass.getSimpleName()}: ${t.getMessage}\n at ${t.getStackTrace().mkString("\n")}"
				Option(t.getCause()).fold(base) { cause =>
					s"${base}\ncaused by:\n${format(cause)}"
				}
			}
		}
	}
}
