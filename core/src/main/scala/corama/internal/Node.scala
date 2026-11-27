package corama.internal

import corama.*
import izumi.reflect.Tag
import org.tpolecat.sourcepos.*
import java.util.concurrent.atomic.AtomicInteger
import cats.kernel.Eq
import izumi.reflect.macrortti.LightTypeTag
import corama.error.Util.asAnyF

// ---------------------------------------------------------------------------
// base AST
// ---------------------------------------------------------------------------

case class Dependencies(val inputs: List[VarId], val output: Option[VarId])

// unique per topology
case class NodeId(id: Int)
object NodeId {
	implicit val eq: Eq[NodeId] = Eq.fromUniversalEquals
}

case class Node(
	op: NodeOp,
	id: NodeId,

	// TODO: do a pass over compiled nodes to populate this
	transitiveDeps: Set[VarId] = Set.empty
)

private[corama] sealed trait NodeOp {
	val children: List[List[Node]] = Nil
	val deps: Dependencies
}

private[corama] class NodeBuilder {
	private val counter = AtomicInteger(0)
	def apply(op: NodeOp): Node = {
		Node(op, NodeId(counter.getAndIncrement()))
	}
}

private[corama] object Node {
	// operations backed by a user-supplied function
	sealed trait DynamicOp
	object DynamicOp {
		case class Map(out: VarId) extends DynamicOp
		case class Explode(out: VarId) extends DynamicOp
		case class Filter(condVar: VarId) extends DynamicOp
	}

	// Dynamic node represents anything with a user-supplied function.
	// The `op` contains the output var, if present
	case class Dynamic(pos: SourcePos, ins: List[VarId], fn: List[Any] => Any, op: DynamicOp) extends NodeOp {
		val deps = {
			val opDeps = op match {
				case DynamicOp.Map(out) => Dependencies(Nil, Some(out))
				case DynamicOp.Explode(out) => Dependencies(Nil, Some(out))
				case DynamicOp.Filter(cond) => Dependencies(List(cond), None)
			}
			opDeps.copy(inputs = ins ++ opDeps.inputs)
		}
	}

	case class Assign(in: VarId, out: VarId) extends NodeOp {
		val deps = Dependencies(List(in), Some(out))
	}

	case class Partition(in: VarId) extends NodeOp {
		val deps = Dependencies(List(in), None)
	}

	case object AllPartitions extends NodeOp {
		val deps = Dependencies(Nil, None)
	}

	case class If(cond: VarId, ifBlock: List[Node], elseBlock: List[Node], out: VarId) extends NodeOp {
		val deps = Dependencies(List(cond), Some(out))
		override val children = List(ifBlock, elseBlock)
	}

	case class Combine(block: List[Node], agg: corama.Agg[?], collectFrom: VarId, out: VarId) extends NodeOp {
		val deps = Dependencies(List(collectFrom), Some(out))
		override val children = List(block)
	}

	case class LocalAppend(depot: DepotId, arg: VarId) extends NodeOp {
		val deps = Dependencies(List(arg), None)
	}

	sealed trait PStateOp
	object PStateOp {
		case class Add(v: VarId) extends PStateOp
		case class Remove(v: VarId) extends PStateOp
		
		case class Select(out: VarId, options: SelectOptions[?]) extends PStateOp
		case class Get(out: VarId) extends PStateOp

		case class Put(v: VarId) extends PStateOp
	}

	case class PStateNode(pstate: PStateId, path: CompiledPath, op: PStateOp) extends NodeOp {
		val deps = {
			val opDeps = op match {
				case PStateOp.Add(v) => Dependencies(List(v), None)
				case PStateOp.Remove(v) => Dependencies(List(v), None)
				case PStateOp.Put(v) => Dependencies(List(v), None)

				case PStateOp.Select(v, _) => Dependencies(Nil, Some(v))
				case PStateOp.Get(v) => Dependencies(Nil, Some(v))
			}
			opDeps.copy(inputs = opDeps.inputs ++ path.ins)
		}
	}

	case class PStateUpdate(
		pos: SourcePos, pstate: PStateId, path: CompiledPath, ins: List[VarId],
		fn: (Option[Any], List[Any]) => Option[Any]
	) extends NodeOp {
		val deps = Dependencies(ins ++ path.ins, None)
	}

	/** Compiles the higher-order [[Flow]] to a [[Node]] list.
		*
		* TODO: remove unnecessary var return?
		*
		* NOTE: for the rama backend, _always_ extract `f` to a value first. Otherwise
		*       the closure captures Var[T], which isn't serializable.
		*/
	def compile[A](t: TopologyBuilder[?], n: NodeBuilder, flow: Flow[A, ?]): (List[Node], Var[A]) = {
		flow match {
			case Flow.Pure(v) => (Nil, v)

			case e: Flow.MapN[A] =>
				val out = t.define[A](e.tag, e.codec, e.pos, "map")
				val f = e.f
				(List(n(Node.Dynamic(e.pos, e.ins.map(_.vid), f, DynamicOp.Map(out.vid)))), out)

			case e: Flow.ExplodeOp[A] =>
				val out = t.define[A](e.tag, e.codec, e.pos, "exploded")
				val f = e.f
				(List(n(Node.Dynamic(e.pos, e.ins.map(_.vid), f, DynamicOp.Explode(out.vid)))), out)

			case e: Flow.FilterOp[i] =>
				val f = e.f
				val condVar = t.define[Boolean](Tag[Boolean], Codec[Boolean], Var.internal, "cond")
				(List(n(Node.Dynamic(e.pos, e.ins.map(_.vid), f, DynamicOp.Filter(condVar.vid)))), Var.unit.asInstanceOf[Var[A]])

			case p: Flow.Partition[i] =>
				(List(n(Node.Partition(p.in.vid))), Var.unit.asInstanceOf[Var[A]])

			case Flow.AllPartitions =>
				(List(n(Node.AllPartitions)), Var.unit.asInstanceOf[Var[A]])

			case b: Flow.Bind[a, A, c1, c2] =>
				val (n1, v1) = compile(t, n, b.fa)
				val (n2, v2) = compile(t, n, b.k(v1))
				(n1 ++ n2, v2)

			case i: Flow.If[a, ccond, c1, c2] =>
				val out = t.define[a](i.tag, i.codec, Var.internal, "ifOut")
				val (condBlock, vCond) = compile(t, n, i.cond)
				val (ifBlock, vIf) = compile(t, n, i.ifBlock)
				val (elseBlock, vElse) = compile(t, n, i.elseBlock)
				val bodyNodes = List(n(Node.If(
					vCond.vid,
					ifBlock.appended(n(Node.Assign(vIf.vid, out.vid))),
					elseBlock.appended(n(Node.Assign(vElse.vid, out.vid))),
					out.vid
				)))

				(condBlock ++ bodyNodes, out)

			case a: Flow.Combine[a, ctx] =>
				val (block, innerVar) = compile(t, n, a.block)
				val out = t.define[A](a.tag, a.codec, Var.internal, "agg")
				(List(n(Node.Combine(block, a.agg, innerVar.vid, out.vid))), out)

			case g: Flow.Get[a] =>
				val out = t.define[Option[a]](g.lens.schema.optionTag, g.lens.schema.optionCodec, Var.internal, "get")
				val path = CompiledPath.from(g.lens.path, g.lens.schema.tag.tag, g.lens.schema.codec.asAnyF)
				(List(n(Node.PStateNode(g.lens.pstate.id, path, PStateOp.Get(out.vid)))), out.asInstanceOf[Var[A]])

			case Flow.Put(lens, value) =>
				val path = CompiledPath.from(lens.path, lens.schema.tag.tag, lens.schema.codec.asAnyF)
				(List(n(Node.PStateNode(lens.pstate.id, path, PStateOp.Put(value.vid)))), Var.unit.asInstanceOf[Var[A]])

			case Flow.Add(lens, value) =>
				val path = CompiledPath.from(lens.path, lens.schema.itemTag.tag, lens.schema.codec.asAnyF)
				(List(n(Node.PStateNode(lens.pstate.id, path, PStateOp.Add(value.vid)))), Var.unit.asInstanceOf[Var[A]])

			case Flow.Remove(lens, value) =>
				val path = CompiledPath.from(lens.path, lens.schema.itemTag.tag, lens.schema.codec.asAnyF)
				(List(n(Node.PStateNode(lens.pstate.id, path, PStateOp.Remove(value.vid)))), Var.unit.asInstanceOf[Var[A]])

			case u: Flow.Update[v] =>
				val f = u.f
				val path = CompiledPath.from(u.lens.path, u.lens.schema.tag.tag, u.lens.schema.codec.asAnyF)
				(List(n(Node.PStateUpdate(u.pos, u.lens.pstate.id, path, u.ins.map(_.vid), f))), Var.unit.asInstanceOf[Var[A]])

			case s: Flow.Select[v] =>
				val out = t.define[List[v]](s.lens.schema.listTag, Codec.forList(s.lens.schema.v.codec), Var.internal, "select")
				val path = CompiledPath.from(s.lens.path, s.lens.schema.itemTag.tag, s.lens.schema.v.codec.asAnyF)
				(List(n(Node.PStateNode(s.lens.pstate.id, path, PStateOp.Select(out.vid, s.options)))), out.asInstanceOf[Var[A]])

			case Flow.LocalAppend(depot, value) =>
				(List(n(Node.LocalAppend(depot.id, value.vid))), Var.unit.asInstanceOf[Var[A]])
		}
	}
}
