package corama

import cats.syntax.all.*
import cats.Applicative
import cats.Eq
import izumi.reflect.Tag
import org.tpolecat.sourcepos.*
import izumi.reflect.macrortti.LightTypeTag
import scala.util.Try
import scala.util.Success
import scala.util.Failure
import corama.error.Util.asAnyF

// Allocates var ids within one topology.
private[corama] class VarRegistry {
	private var list: Vector[Var[Any]] = Vector.empty

	def add[A](hint: String, tag: Tag[A], codec: Codec[A], pos: SourcePos): Var[A] = {
		val v = new Var[A](new VarId(list.length, hint, tag.tag, codec.asAnyF), tag, codec, pos)
		list = list.appended(v.asAnyF)
		v
	}

	def count: Int = list.length

	def lookup(raw: Int): Try[Var[Any]] = Try(list(raw)).flatMap { v =>
		// TODO this should be true by construction, write a test instead
		if (v.vid.id == raw) {
			Success(v)
		} else {
			Failure(new RuntimeException("varID mismatch"))
		}
	}
	
	private [corama] def all = list
}

private[corama] final class VarId(
	private[corama] val id: Int,
	private[corama] val hint: String,
	private[corama] val tag: LightTypeTag,
	private[corama] val codec: AnyCodec,
) {
	override def equals(other: Any): Boolean = other match {
		case that: VarId => that.id == id
		case _           => false
	}
	override def hashCode: Int = id.hashCode
	override def toString: String = s"${hint}_${id}: ${tag}"
}

object VarId {
	implicit val eq: Eq[VarId] = Eq.fromUniversalEquals
}

// Some parts of the API require either a literal or a var,
// in particular paths. This trait allows you to accept
// either a var or anything else, and you'll summon the
// appropriate instance.
// TODO: put a constraint on `serializable` for the any instance,
// since Var should never be serializable.
private [corama] sealed trait MaybeVar[A] {
	val tag: Tag[?]
}

trait IntoVar[A] {
	// type T will either be `A` or `Var[A]`
	type T
	def intoVar(value: A): MaybeVar[T]
}

trait DefaultIntoVar {
	implicit def anyIntoVar[A](implicit tag: Tag[A], codec: Codec[A]): IntoVar[A] = new IntoVar[A] {
		type T = A
		def intoVar(value: A): MaybeVar[T] = Var.Literal(value, codec, tag)
	}
}

object IntoVar extends DefaultIntoVar {
	implicit def varIntoVar[A]: IntoVar[Var[A]] = new IntoVar[Var[A]] {
		type T = A
		def intoVar(value: Var[A]): MaybeVar[T] = value
	}
}

final class Var[A] private[corama] (private[corama] val vid: VarId, val tag: Tag[A], val codec: Codec[A], pos: SourcePos) extends MaybeVar[A] {
	def map[B](f: A => B)(implicit pos: SourcePos, tag: Tag[B], codec: Codec[B]): Flow[B, Any] = Flow.MapN(tag, codec, pos, List(this.asAnyF), {
		case List(v) => f(v.asInstanceOf[A])
		case other   => impossible(s"map with ${other.length}")
	})

	def mapWith[B, C](b: Var[B])(f: (A, B) => C)(implicit pos: SourcePos, tag: Tag[C], codec: Codec[C]): Flow[C, Any] = Flow.MapN(tag, codec, pos, List(this.asAnyF, b.asAnyF), {
		case List(a, b) => f(a.asInstanceOf[A], b.asInstanceOf[B])
		case other => impossible(s"mapWith[2] with ${other.length}")
	})

	def mapWith[B, C, D](b: Var[B], c: Var[C])(f: (A, B, C) => D)(implicit pos: SourcePos, tag: Tag[D], codec: Codec[D]): Flow[D, Any] = Flow.MapN(tag, codec, pos, List(this.asAnyF, b.asAnyF, c.asAnyF), {
		case List(a, b, c) => f(a.asInstanceOf[A], b.asInstanceOf[B], c.asInstanceOf[C])
		case other => impossible(s"mapWith[3] with ${other.length}")
	})

	def filter(p: A => Boolean)(implicit pos: SourcePos): Flow[A, Any] =
		Flow.FilterOp(pos, List(this.asAnyF), {
			case List(a) => p(a.asInstanceOf[A])
			case other => impossible(s"filter with ${other.length}")
		}).as(this)

	def filterWith[B](b: Var[B])(p: (A, B) => Boolean)(implicit pos: SourcePos): Flow[A, Any] =
		Flow.FilterOp(pos, List(this.asAnyF, b.asAnyF), {
			case List(a,b) => p(a.asInstanceOf[A],b.asInstanceOf[B])
			case other => impossible(s"filter[2] with ${other.length}")
		}).as(this)

	// TODO this could probably be optimised
	def mapFilter[B: Tag : Codec](f: A => Option[B])(implicit pos: SourcePos): Flow[B, Any] = for {
		opt <- this.map(f)
		_ <- opt.filter(_.isDefined)
		result <- opt.map(_.get)
	} yield result

	def foreach(f: A => Unit)(implicit pos: SourcePos) = map[Unit](f)

	def into[F[_]](using f: Applicative[F])(implicit pos: SourcePos, tag: Tag[F[A]], codec: Codec[F[A]]): Flow[F[A], Any] = this.map(f.pure)

	/** Fan out: emit one value per element, running everything downstream per element. */
	def explode[B](implicit pos: SourcePos, tag: Tag[B], codec: Codec[B], ev: A <:< Seq[B]): Flow[B, Any] = explodeBy(identity)

	def explodeBy[B](f: A => Seq[B])(implicit pos: SourcePos, tag: Tag[B], codec: Codec[B]): Flow[B, Any] = Flow.ExplodeOp(tag, codec, pos, List(this.asAnyF), {
		case List(a) => f(a.asInstanceOf[A])
		case other => impossible(s"explode with ${other.length}")
	})

	def void: Flow[Unit, Any] = Flow.Pure(Var.unit)

	override def toString: String = s"Var($vid @ $pos)"
	override def equals(other: Any): Boolean = other match {
		case that: Var[?] => that.vid == vid
		case _            => false
	}
	override def hashCode: Int = vid.hashCode
}

private def impossible(reason: String) = throw new IllegalStateException(reason)

object Var {
	case class Literal[A](value: A, codec: Codec[A], tag: Tag[A]) extends MaybeVar[A]
	object Literal {
		def of[A](value: A)(using codec: Codec[A])(using tag: Tag[A]): Literal[A] = Literal(value, codec, tag)
	}

	// Virtual vars have a unique id < 0 and are never given a Rama name
	val unit: Var[Unit] = new Var[Unit](
		new VarId(-2, "unit", implicitly[Tag[Unit]].tag, implicitly[Codec[Unit]].asAnyF),
		implicitly[Tag[Unit]],
		implicitly[Codec[Unit]],
		implicitly[SourcePos]
	)

	def getVirtual(v: VarId): Any = {
		if (v === unit.vid) {
			return ()
		} else {
			throw new RuntimeException(s"Unknown virtual var: ${v}")
		}
	}

	private [corama] val internal = SourcePos("internal", 1)

	extension [A: Codec](v: Var[Option[A]]) {
		def fold[B, C](ifNone: Flow[B, C])(ifSome: Var[A] => Flow[B, C])(implicit taga: Tag[A], tagb: Tag[B], codecb: Codec[B]): Flow[B, C] = {
			Flow.If[B, Any, C, C](
				tagb,
				codecb,
				v.map(_.isEmpty),
				ifNone,
				v.map(_.get).flatMap(ifSome)
			)
		}
	}
}
