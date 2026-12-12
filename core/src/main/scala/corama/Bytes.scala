package corama

import java.util.Arrays
import cats.Eq
import cats.kernel.Order
import scala.reflect.ClassTag
import scala.util.Try
import corama.internal.HexString
import cats.Show

type Bytes = Array[Byte]
object Bytes {
	implicit val order: Order[Bytes] = new Order {
		override def compare(a: Bytes, b: Bytes): Int = Arrays.compare(a, b)
	}

	implicit val ordering: Ordering[Bytes] = order.toOrdering

	implicit val show: Show[Bytes] = Show.show(HexString.slowDebug)

	def eq(a: Bytes, b: Bytes) = Arrays.equals(a, b)

	implicit val eqInstance: Eq[Bytes] = Eq.instance(eq)

	// A wrapper type with proper equality / hashcode
	class Value(val raw: Array[Byte]) extends Serializable {
		override def equals(obj: Any): Boolean = obj match {
			case v: Value => eqInstance.eqv(v.raw, raw)
			case _ => false
		}
		override def hashCode(): Int = Arrays.hashCode(raw)
		override def toString(): String = HexString.slowDebug(raw)
	}
	
	object Value {
		implicit val order: Order[Value] = Order.by(_.raw)

		implicit val ordering: Ordering[Value] = order.toOrdering

		implicit val eq: Eq[Value] = Eq.by(_.raw)

		implicit val show: Show[Value] = Show.show(v => HexString.slowDebug(v.raw))

		implicit val codec: Codec[Value] = Codec.via[Value, Bytes](_.raw)(Value.apply)

		def apply(raw: Bytes) = new Value(raw)
	}

	private [corama] val NULL_BYTE = 0.byteValue()

	private [corama] val MAX_BYTE = ~NULL_BYTE
	
	def empty: Bytes = Array.empty
}

// Carry a value along with its bytes
class Encoded[A](val value: A, val bytes: Bytes) {
	override def toString(): String = s"Encoded($value,[${bytes.length}b])"
}
object Encoded {
	def apply[A](value: A)(using codec: Codec[A]) = new Encoded(value, Codec.encode(value))

	def fromBytes[A](bytes: Bytes, codec: Codec[A]): Try[Encoded[A]] =
		Codec.decode(codec, bytes).map(new Encoded(_, bytes))
}

// Carry a value along with its codec
class Encodable[A](val value: A, val codec: Codec[A]) {
	override def toString(): String = s"Encodable($value)"
}
object Encodable {
	def apply[A](value: A)(using codec: Codec[A]) = new Encodable(value, codec)
}
