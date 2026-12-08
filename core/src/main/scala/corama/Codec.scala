package corama

import cats.syntax.all.*
import io.circe
import scala.util.Try
import com.google.protobuf
import java.nio.ByteBuffer
import Codec.*
import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets
import scala.util.Failure
import scala.reflect.ClassTag
import scalapb.GeneratedMessage
import scalapb.GeneratedMessageCompanion
import com.google.protobuf.CodedInputStream
import scala.collection.Factory
import com.google.protobuf.ByteString
import java.io.DataOutputStream

type AnyCodec = Codec[Any]

object Codec {
	// high level API
	def apply[A](implicit codec: Codec[A]) = codec

	def encode[T](value: T)(using codec: Codec[T]): Bytes = {
		val dest = new Output()
		codec.encode(dest, value)
		dest.flush()
		dest.toByteArray()
	}

	def decode[T](codec: Codec[T], bytes: ByteString): Try[T] =
		// TODO: prevent this copy?
		decode(codec, bytes.toByteArray())

	def decode[T](codec: Codec[T], bytes: Bytes): Try[T] = {
		val source = ByteBuffer.wrap(bytes)
		Try {
			codec.decode(source)
		}.handleErrorWith { e =>
			throw new RuntimeException(s"Error decoding ${bytes.length} bytes with ${codec}", e)
		}
	}

	def decodeEx[T](codec: Codec[T], bytes: Bytes): T = decode(codec, bytes).get

	def via[A, B](to: A => B)(from: B => A)(using codec: Codec[B]): Codec[A] = new Codec[A] {
		val embed: EmbedStrategy = codec.embed
		def encode(dest: Output, a: A) = codec.encode(dest, to(a))
		def decode(source: Input): A = from(codec.decode(source))
	}

	enum EmbedStrategy {
		case Custom extends EmbedStrategy
		case Noop extends EmbedStrategy
		case Sentinel(sentinalValue: Byte) extends EmbedStrategy
		case FixedLength(len: Int) extends EmbedStrategy
		case LengthPrefixed extends EmbedStrategy
	}
	
	object EmbedStrategy {
		val NullTerminated = EmbedStrategy.Sentinel(0)
	}
	
	type Input = ByteBuffer
	class Output extends ByteArrayOutputStream {
		private val dataOutput = new DataOutputStream(this)

		def writeShort(value: Int) = {
			dataOutput.writeShort(value)
			dataOutput.flush()
		}

		def writeInt(value: Int) = {
			dataOutput.writeInt(value)
			dataOutput.flush()
		}

		def writeLong(value: Long) = {
			dataOutput.writeLong(value)
			dataOutput.flush()
		}

		def patchShort(offset: Int, value: Int): Unit = {
			if (offset < 0 || offset + 2 > count) {
				throw new IndexOutOfBoundsException(s"Invalid offset: $offset")
			}
			buf(offset)     = (value >>> 8).toByte
			buf(offset + 1) = value.toByte
		}
	}

	private val zeroByte: Byte = 0
	private val oneByte: Byte = 1

	// this one's explicit, otherwise we may pick up unintended instances
	def json[T](implicit cd: circe.Decoder[T], ce: circe.Encoder[T]): Codec[T] = {
		import io.circe.syntax.*
		def render(t: T): String = t.asJson.noSpaces
		def parse(s: String): T = {
			val t = for {
				json <- circe.parser.parse(s).toTry
				t <- cd.decodeJson(json).toTry
			} yield t
			t.handleErrorWith { e =>
				Failure(new RuntimeException(s"Failed to decode JSON: ${s}", e))
			}.get
		}

		via[T, String](render)(parse)
	}

	implicit val forString: Codec[String] = new Codec {
		override val embed = EmbedStrategy.NullTerminated
		override def decode(source: Input): String = {
			StandardCharsets.UTF_8.decode(source).toString()
		}

		override def encode(dest: Output, value: String) =
			dest.write(value.getBytes(StandardCharsets.UTF_8))
	}
	
	implicit def forEither[L, R](implicit cl: Codec[L], cr: Codec[R]): Codec[Either[L, R]] = new Codec[Either[L, R]] {
		// L/R embeddings are applied after the leading byte
		val embed: EmbedStrategy = EmbedStrategy.Custom

		override def decode(source: Input) = {
			if (forBool.decode(source)) {
				Right(cr.decode(source))
			} else {
				Left(cl.decode(source))
			}
		}

		override def decodeEmbedded(source: Input) = {
			if (forBool.decode(source)) {
				Right(cr.decodeEmbedded(source))
			} else {
				Left(cl.decodeEmbedded(source))
			}
		}
		
		override def encodeEmbedded(dest: Output, value: Either[L, R]): Unit = {
			// prefix with a single byte, then embed the value
			value match {
				case Left(l) => {
					dest.write(zeroByte)
					cl.encodeEmbedded(dest, l)
				}
				case Right(r) => {
					dest.write(oneByte)
					cr.encodeEmbedded(dest, r)
				}
			}
		}

		override def encode(dest: Output, v: Either[L, R]) = {
			v match {
				case Left(l) => {
					dest.write(zeroByte)
					cl.encode(dest, l)
				}
				case Right(r) => {
					dest.write(oneByte)
					cr.encode(dest, r)
				}
			}
		}
	}

	implicit val forUnit: Codec[Unit] = new Codec {
		val embed: EmbedStrategy = EmbedStrategy.FixedLength(0)
		override def encode(dest: Output, value: Unit): Unit = ()
		override def decode(source: Input): Unit = ()
	}

	implicit val forBool: Codec[Boolean] = new Codec {
		val embed: EmbedStrategy = EmbedStrategy.FixedLength(1)
		override def encode(dest: Output, value: Boolean): Unit = dest.write(if value then oneByte else zeroByte)
		override def decode(source: Input): Boolean = {
			source.get() match {
				case `zeroByte` => false
				case `oneByte` => true
				case other => throw new RuntimeException("Malformed `Boolean`")
			}
		}
	}
	
	implicit val forInt: Codec[Int] = new Codec {
		val embed: EmbedStrategy = EmbedStrategy.FixedLength(4)
		def encode(dest: Output, value: Int) = dest.writeInt(value)
		def decode(source: Input): Int = source.getInt()
	}

	implicit val forShort: Codec[Short] = new Codec {
		val embed: EmbedStrategy = EmbedStrategy.FixedLength(2)
		def encode(dest: Output, value: Short) = dest.writeShort(value)
		def decode(source: Input): Short = source.getShort()
	}

	implicit val forLong: Codec[Long] = new Codec {
		val embed: EmbedStrategy = EmbedStrategy.FixedLength(8)
		def encode(dest: Output, value: Long) = dest.writeLong(value)
		def decode(source: Input): Long = source.getLong()
	}

	implicit val forBytes: Codec[Bytes] = new Codec {
		val embed: EmbedStrategy = EmbedStrategy.LengthPrefixed
		def encode(dest: Output, value: Bytes) = dest.writeBytes(value)
		def decode(source: Input): Bytes = {
			val buffer = new Array[Byte](source.remaining())
			source.get(buffer)
			buffer
		}
	}

	implicit val forByte: Codec[Byte] = new Codec {
		val embed: EmbedStrategy = EmbedStrategy.FixedLength(1)
		def encode(dest: Output, value: Byte) = dest.write(value)
		def decode(source: Input): Byte = source.get
	}

	private def decodeCollection[A, C](source: Input)(using c: Codec[A], factory: Factory[A, C]): C = {
		val len = source.getShort()
		val builder = factory.newBuilder
		builder.sizeHint(len)
		Range(0, len).foreach { _ =>
			builder.addOne(c.decodeEmbedded(source))
		}
		builder.result()
	}

	private def encodeCollection[A](dest: Output, value: Iterable[A])(using c: Codec[A]) = {
		dest.writeShort(value.size)
		value.foreach { item =>
			c.encodeEmbedded(dest, item)
		}
	}

	def forCollection[A, C <: Iterable[A]](using c: Codec[A])(using f: Factory[A, C]): Codec[C] = new Codec[C] {
		val embed: EmbedStrategy = EmbedStrategy.LengthPrefixed
		def encode(dest: Output, value: C) = encodeCollection(dest, value)
		def decode(source: Input): C = decodeCollection(source)
	}

	implicit def forSeq[A](implicit c: Codec[A]): Codec[Seq[A]] = forCollection

	// Not implicit - don't want to accidentally use this for Bytes
	def forArray[A: ClassTag](implicit c: Codec[A]): Codec[Array[A]] = new Codec {
		val embed: EmbedStrategy = EmbedStrategy.LengthPrefixed
		def encode(dest: Output, value: Array[A]) = {
			dest.writeShort(value.size.toShort)
			val it = value.iterator
			while it.hasNext do
				c.encodeEmbedded(dest, it.next())
		}
		def decode(source: Input): Array[A] = decodeCollection[A, Array[A]](source)
	}

	implicit def forList[A](implicit c: Codec[A]): Codec[List[A]] = forCollection

	implicit def forSet[A](implicit c: Codec[A]): Codec[Set[A]] = forCollection

	implicit def forMap[K : Codec, V: Codec]: Codec[Map[K, V]] = forCollection

	implicit def forOption[A](implicit c: Codec[A]): Codec[Option[A]] = new Codec[Option[A]] {
		// prefix is 1 byte, value itself is embedded
		override val embed: EmbedStrategy = EmbedStrategy.Noop

		def encode(dest: Output, a: Option[A]) = {
			a match {
				case None => forBool.encode(dest, false)
				case Some(value) => {
					forBool.encode(dest, true)
					c.encodeEmbedded(dest, value)
				}
			}
		}

		def decode(source: Input) = {
			Option.when(forBool.decode(source)) {
				c.decodeEmbedded(source)
			}
		}
	}

	// NOTE: forTuple maintains prefixes - that is, if you have (x,y,z) then it will share a byte prefix with (x,y).
	// Elements are embedded though, so e.g. (a, b) won't necessarily share a prefix with (a, b++c)
	// This property is relied upon for for range scans in the DB
	given forEmptyTuple: Codec[EmptyTuple] with {
		val embed: EmbedStrategy = EmbedStrategy.Noop
		override def encode(dest: Output, t: EmptyTuple): Unit = ()
		override def decode(source: Input): EmptyTuple = EmptyTuple
	}

	given forTuple[H, T <: Tuple](using hCodec: Codec[H], tCodec: Codec[T]): Codec[H *: T] with {
		val embed: EmbedStrategy = EmbedStrategy.Noop

		override def encode(dest: Output, t: H *: T): Unit = {
			hCodec.encodeEmbedded(dest, t.head)
			tCodec.encodeEmbedded(dest, t.tail)
		}

		override def decode(source: Input): H *: T = {
			val h = hCodec.decodeEmbedded(source)
			val t = tCodec.decodeEmbedded(source)
			h *: t
		}
	}

	implicit def forProtobufMessage[M <: GeneratedMessage](implicit C: GeneratedMessageCompanion[M]): Codec[M] = new Codec {
		val embed: EmbedStrategy = EmbedStrategy.LengthPrefixed
		def encode(dest: Output, value: M) = value.writeTo(dest)
		def decode(source: Input): M = {
			val inputStream = CodedInputStream.newInstance(source)
			val result = C.parseFrom(inputStream)
			// parseFrom advances the input stream position, not the underlying source
			source.position(source.position() + inputStream.getTotalBytesRead)
			result
		}
	}
	
	def notImplemented[A] = new Codec[A] {
		val embed: EmbedStrategy = EmbedStrategy.FixedLength(0)
		def encode(dest: Output, value: A) = throw new RuntimeException(s"NotImplemented.encode: ${value}")
		def decode(source: Input): A = throw new RuntimeException(s"NotImplemented.decode")
	}
}

trait Codec[A] {
	val embed: EmbedStrategy
	def encode(dest: Output, value: A): Unit
	def decode(source: Input): A // throws on error

	// TODO: lengthHint: Option[Int]?

	def encodeEmbedded(dest: Output, value: A): Unit = {
		embed match {
			case EmbedStrategy.Sentinel(sentinalValue) => {
				encode(dest, value)
				dest.write(sentinalValue)
			}
			case EmbedStrategy.FixedLength(_) | EmbedStrategy.Noop => encode(dest, value)
			case EmbedStrategy.LengthPrefixed => {
				val startPos = dest.size()
				// reserve a short
				dest.write(0)
				dest.write(0)
				encode(dest, value)
				val len = dest.size() - startPos - 2
				dest.patchShort(startPos, len)
			}
			case EmbedStrategy.Custom => throw new RuntimeException("encodeEmbedded must be overridden")
		}
	}
	
	def decodeEmbedded(source: Input): A = {
		// TODO: factor out common logic
		embed match {
			case EmbedStrategy.Sentinel(sentinalValue) => {
				val position = source.position
				var sentinalIndex = position
				while(source.get(sentinalIndex) != sentinalValue) {
					sentinalIndex += 1
				}
				val len = sentinalIndex - position
				val view = ByteBuffer.wrap(source.array(), position, len)
				val value = decode(view)
				source.position(sentinalIndex + 1)
				value
			}

			case EmbedStrategy.FixedLength(len) => {
				val position = source.position
				val view = ByteBuffer.wrap(source.array(), position, len)
				val value = decode(view)
				source.position(position + len)
				value
			}

			case EmbedStrategy.LengthPrefixed => {
				val position = source.position() + 2
				val len = source.asReadOnlyBuffer().getShort()
				source.position(position)
				val view = ByteBuffer.wrap(source.array(), position, len)
				val value = decode(view)
				source.position(position + len)
				value
			}

			case EmbedStrategy.Noop => decode(source)

			case EmbedStrategy.Custom => throw new RuntimeException("decodeEmbedded must be overridden")
		}
	}
}



