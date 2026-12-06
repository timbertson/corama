package corama

import cats.syntax.all.*
import io.circe as circe
import java.nio.charset.StandardCharsets
import scala.util.Try
import scala.util.Success
import com.google.protobuf
import scala.util.Failure
import com.google.protobuf.ByteString
import java.nio.ByteBuffer
import corama.api.rpc.Either.Value.Empty
import scalapb.GeneratedMessageCompanion
import scalapb.GeneratedMessage
import corama.error.Util._
import scala.reflect.ClassTag

// TODO: use ByteString
// TODO: Add embedding field, describing how values are embedded in a stream:
// - fixed length
// - len prefixed
// - null-terminated
trait Codec[A] {
	def encode(a: A): Bytes
	def decode(bytes: Bytes): Try[A]
	def decodeEx(bytes: Bytes): A = decode(bytes).get
}

type AnyCodec = Codec[Any]

object Codec {
	private val zeroByte: Byte = 0

	def apply[A](implicit codec: Codec[A]) = codec

	def via[A, B](to: A => B)(from: B => A)(using codec: Codec[B]): Codec[A] = new Codec[A] {
		def encode(a: A): Bytes = codec.encode(to(a))
		def decode(bytes: Bytes): Try[A] = codec.decode(bytes).map(from)
	}

	def tryVia[A, B](to: A => B)(from: B => Try[A])(using codec: Codec[B]): Codec[A] = new Codec[A] {
		def encode(a: A): Bytes = codec.encode(to(a))
		def decode(bytes: Bytes): Try[A] = codec.decode(bytes).flatMap(from)
	}
	
	// this one's explicit, otherwise we may pick up unintended instances
	def json[T](implicit cd: circe.Decoder[T], ce: circe.Encoder[T]): Codec[T] = new Codec[T] {
		import io.circe.syntax.*
		def decode(bytes: Bytes): Try[T] = {
			Try(new String(bytes, StandardCharsets.UTF_8)).flatMap { str =>
				(for {
					json <- circe.parser.parse(str).toTry
					t <- cd.decodeJson(json).toTry
				} yield t).adaptErr(cause => new RuntimeException(s"Failed to decode JSON: ${str}", cause))
			}
		}
		def encode(t: T): Bytes = t.asJson.noSpaces.getBytes(StandardCharsets.UTF_8)
	}

	implicit val forString: Codec[String] = new Codec {
		def decode(bytes: Bytes): Try[String] = Try(new String(bytes, StandardCharsets.UTF_8))
		def encode(a: String): Bytes = a.getBytes(StandardCharsets.UTF_8)
	}

	implicit def forEither[L, R](implicit cl: Codec[L], cr: Codec[R]): Codec[Either[L, R]] = new Codec[Either[L, R]] {
		override def decode(bytes: Bytes) = {
			Try(corama.api.rpc.Either.parseFrom(bytes)).flatMap { parsed =>
				parsed.value match {
					case Empty => Failure(err("Either is empty"))
					case corama.api.rpc.Either.Value.Left(l) => cl.decode(l.toByteArray()).map(Left.apply)
					case corama.api.rpc.Either.Value.Right(r) => cr.decode(r.toByteArray()).map(Right.apply)
				}
			}
		}
		
		override def encode(v: Either[L, R]): Bytes = {
			val bytestr = v match {
				case Left(l) => corama.api.rpc.Either(corama.api.rpc.Either.Value.Left(ByteString.copyFrom(cl.encode(l))))
				case Right(r) => corama.api.rpc.Either(corama.api.rpc.Either.Value.Right(ByteString.copyFrom(cr.encode(r))))
			}
			bytestr.toByteArray
		}
	}

	implicit val forUnit: Codec[Unit] = new Codec {
		def decode(bytes: Bytes): Try[Unit] = Success(())
		def encode(a: Unit): Bytes = Array.empty[Byte]
	}

	implicit val forBool: Codec[Boolean] = new Codec {
		def decode(bytes: Bytes): Try[Boolean] = bytes match {
			case Array(c) => c match {
				case 0 => Success(false)
				case 1 => Success(true)
				case other => Failure(err(s"Invalid boolean byte: ${other.toShort}"))
			}
			case other => Failure(err("Bytes has incorrect length"))
		}

		def encode(b: Boolean): Array[Byte] = Array[Byte](if b then 1 else 0)
	}

	implicit val forInt: Codec[Int] = new Codec {
		def decode(bytes: Bytes): Try[Int] = Try(ByteBuffer.wrap(bytes).getInt())
		def encode(a: Int): Bytes = viaByteBuffer { b => b.putInt(a); () }
	}

	implicit val forLong: Codec[Long] = new Codec {
		def decode(bytes: Bytes): Try[Long] = Try(ByteBuffer.wrap(bytes).getLong())
		def encode(a: Long): Bytes = viaByteBuffer { b => b.putLong(a); () }
	}

	implicit val forBytes: Codec[Bytes] = new Codec {
		def decode(bytes: Bytes) = Success(bytes)
		def encode(bytes: Bytes) = bytes
	}

	implicit def forSet[A](implicit c: Codec[A]): Codec[Set[A]] = new Codec {
		def decode(bytes: Bytes) = forList[A].decode(bytes).map(_.toSet)
		def encode(a: Set[A]): Bytes = forSeq[A].encode(a.toSeq)
	}

	implicit def forSeq[A](implicit c: Codec[A]): Codec[Seq[A]] = new Codec {
		def decode(bytes: Bytes) = decodeList(bytes)

		def encode(a: Seq[A]): Bytes = encodeSeq(a)
	}
	
	private def decodeList[A](bytes: Bytes)(using c: Codec[A]) =
		Try(corama.api.rpc.RepeatedBytes.parseFrom(bytes)).flatMap(_.value.toList.traverse(b => c.decode(b.toByteArray())))

	private def encodeSeq[A](a: Seq[A])(using c: Codec[A]) =
		corama.api.rpc.RepeatedBytes.of(a.map(i => ByteString.copyFrom(c.encode(i)))).toByteArray

	implicit def forList[A](implicit c: Codec[A]): Codec[List[A]] = new Codec {
		def decode(bytes: Bytes) = decodeList(bytes)

		def encode(a: List[A]): Bytes = encodeSeq(a)
	}

	// // TODO array is used for internal RPC, make sure it's not doing unnecessary conversions
	// implicit def forArray[A : ClassTag](implicit c: Codec[A]): Codec[Array[A]] = new Codec {
	// 	def decode(bytes: Bytes) = forList[A].decode(bytes).map(_.toArray)
	// 	def encode(a: Array[A]): Bytes = forList[A].encode(a.toList)
	// }

	implicit def forMap[K : Codec, V: Codec]: Codec[Map[K, V]] =
		via[Map[K,V], Seq[(K, V)]](_.toList)(_.toMap)

	implicit def forOption[A](implicit c: Codec[A]): Codec[Option[A]] = new Codec[Option[A]] {
		def encode(a: Option[A]) = a.fold(Array.empty[Byte])(a => Array(zeroByte).appendedAll(c.encode(a)))
		def decode(bytes: Bytes) = {
			if (bytes == null || bytes.isEmpty) {
				Success(None)
			} else {
				val firstByte = bytes.head
				if (firstByte === zeroByte) {
					c.decode(bytes.drop(1)).map(Some.apply)
				} else {
					Failure(err(s"Expected null byte; got ${firstByte}"))
				}
			}
		}
	}

	implicit def forTuple[A, B](implicit A: Codec[A], B: Codec[B]): Codec[(A,B)] = new Codec {
		def encode(t: (A, B)): Bytes =
			forList[Bytes].encode(List(A.encode(t._1), B.encode(t._2)))
		
		def decode(bytes: Bytes): Try[(A, B)] = {
			forList[Bytes].decode(bytes).flatMap {
				case List(ab, bb) => for {
					a <- A.decode(ab)
					b <- B.decode(bb)
				} yield (a,b)
				case other => Failure(err(s"Expected 2 items, got ${other.size}"))
			}
		}
	}

	implicit def forTuple3[A, B, C](implicit A: Codec[A], B: Codec[B], C: Codec[C]): Codec[(A,B,C)] = new Codec {
		def encode(t: (A, B, C)): Bytes =
			forList[Bytes].encode(List(A.encode(t._1), B.encode(t._2), C.encode(t._3)))
		
		def decode(bytes: Bytes): Try[(A, B, C)] = {
			forList[Bytes].decode(bytes).flatMap {
				case List(ab, bb, cb) => for {
					a <- A.decode(ab)
					b <- B.decode(bb)
					c <- C.decode(cb)
				} yield (a,b,c)
				case other => Failure(err(s"Expected 3 items, got ${other.size}"))
			}
		}
	}

	implicit def forProtobufMessage[M <: GeneratedMessage](implicit C: GeneratedMessageCompanion[M]): Codec[M] = new Codec {
		def decode(bytes: Bytes): Try[M] = Try(C.parseFrom(bytes))
		def encode(a: M): Bytes = a.toByteArray
	}
	
	def notImplemented[A] = new Codec[A] {
		def encode(a: A): Bytes = Array.emptyByteArray
		def decode(bytes: Bytes): Try[A] = Failure(new NotImplementedError("Codec.notImplemented"))
	}

	private def viaByteBuffer(fn: ByteBuffer => Unit, sizeHint: Int = 64): Bytes = {
		val b = ByteBuffer.allocate(sizeHint)
		fn(b)
		b.flip()
		b.array()
	}

}
