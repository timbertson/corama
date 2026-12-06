package corama.error

import cats.ApplicativeError
import cats.effect.IO
import cats.data.NonEmptyList
import scala.util.Try

object Util {
	def err(s: String) = new RuntimeException(s)

	def neverReached: IO[Nothing] =
		IO.raiseError(new IllegalStateException("neverReached: this should be impossible"))

	def joinNothings(tasks: List[IO[Nothing]]) = tasks.parSequence_ *> neverReached

	def withContext[F[_], T](desc: => String)(value: F[T])(implicit E: ApplicativeError[F, Throwable]): F[T] = {
		E.handleErrorWith(value) { e =>
			E.raiseError(new RuntimeException(desc, e))
		}
	}
	
	def requireNel[A](desc: String, list: List[A]): Try[NonEmptyList[A]] = {
		NonEmptyList.fromList(list).toRight(err(s"${desc} is empty")).toTry
	}

	def require[A](name: String, v: Option[A]): IO[A] =
		IO.fromEither(v.toRight(new RuntimeException(s"Missing property: $name")))

	extension[F[_], A](value: F[A]) {
		def asAnyF: F[Any] = value.asInstanceOf[F[Any]]
		def remapGenericF[B, C](implicit ev: B =:= A): F[C] = (value).asInstanceOf[F[C]]
	}

	extension[F[_, _], A, B](value: F[A, B]) {
		def asAnyF2: F[Any, Any] = value.asInstanceOf[F[Any, Any]]
	}

	extension[F[_, _], M, A](value: F[M, A]) {
		def asAnyM: F[M, Any] = value.asInstanceOf[F[M, Any]]
		def remapGenericF2[B, C](implicit ev: B =:= A): F[M, C] = (value).asInstanceOf[F[M, C]]
	}
}
