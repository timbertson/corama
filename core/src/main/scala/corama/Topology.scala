package corama

import corama.error.Util.*
import scala.collection.mutable
import cats.syntax.all.*
import corama.internal.*
import izumi.reflect.Tag
import org.tpolecat.sourcepos.*

import scala.annotation.unused
import scala.util.Try
import cats.Eq
import corama.error.Util.err
import cats.Order
import scala.collection.mutable.ListBuffer

final case class TopologyId(value: Int) extends AnyVal
object TopologyId {
	implicit val eq: Eq[TopologyId] = Eq.fromUniversalEquals
}

enum TopologyKind {
	// TODO: add MicroBatch
	case Stream, Query
}

// S represents the source type, e.g. the type of elements from a depot
// or query input
final class TopologyBuilder[S] private[corama] (
	val id: TopologyId,
	val source: PublicIdentity,
	private [corama] val tag: Tag[S],
	pos: SourcePos
)(implicit codec: Codec[S]) {

	private[corama] val vars = new VarRegistry()

	val input: Var[S] = vars.add[S](source.value, tag, codec, pos) // mint a generated var name for elements in the source

	def define[A](tag: Tag[A], codec: Codec[A], pos: SourcePos, hint: String = "var"): Var[A] = vars.add[A](hint, tag, codec, pos)

	override def toString: String = s"TopologyBuilder($source)"
}

/** The topologies of one module, and the declarations they share.
  *
  * PState names, depot names and query names are enforced to be unique within this module.
  */

final class Topologies {
	private [corama] var ids = Set.empty[Identity]
	private var built = List.empty[Topology[Any, Any]]

	private val builtPstates = ListBuffer.empty[PState]
	private val builtDepots = ListBuffer.empty[Depot[Any]]
	private val builtQueries = ListBuffer.empty[QueryTopology[Any, Any]]

	def topologies: List[Topology[Any, Any]] = built.reverse

	def pstates: Map[PStateId, PState] = builtPstates.map(p => p.id -> p).toMap
	def depots: Map[DepotId, Depot[Any]] = builtDepots.map(d => d.id -> d).toMap
	def queries: Map[QueryId, QueryTopology[Any, Any]] = builtQueries.map(q => q.id -> q).toMap
	
	private[corama] def getDepot(id: DepotId) = {
		depots.get(id).toRight(new RuntimeException(s"Unknown depot: $id"))
	}

	private[corama] def declared(t: Topology[?, ?]): Boolean = built.exists(_ eq t)

	// TODO build a map
	private[corama] def get(id: TopologyId): Try[Topology[?, ?]] =
		topologies.find(_.id === id)
			.toRight(err(s"Unknown topology ID: ${id}"))
			.toTry

	private[corama] def continuationAfter(id: TopologyId, afterNode: NodeId): Try[Continuation] = {
		get(id).flatMap(_.continuationAfter(afterNode))
	}

	private def claim[A <: Identity](identity: A): A = {
		if (ids.contains(identity)) {
			throw new RuntimeException(s"Multiple definition of $identity")
		}
		ids = ids.incl(identity)
		identity
	}
	
	private def registerPstate[A](value: A, access: A => PState): A = {
		builtPstates.append(access(value))
		value
	}

	def pstateKV[K: Tag : Codec, V: Tag : Codec](name: String): PStateKV[K, V] =
		registerPstate(PStateKV[K, V](claim(PStateId(name))), _.inner)

	def pstateKVSet[K: Tag : Codec, V: Tag : Codec : Order](name: String, subindex: Subindex = Subindex.default): PStateKVSet[K, V] =
		registerPstate(PStateKVSet[K, V](claim(PStateId(name)), subindex), _.inner)

	def pstate(name: String, schema: Schema): PState =
		registerPstate(PState(claim(PStateId(name)), schema), identity)

	def depot[A](name: String, @unused /* TODO */ partitionBy: Any = ())(using codec: Codec[A]): Depot[A] = {
		val registered = Depot[A](claim(DepotId(name)), codec)
		builtDepots.append(registered.asAnyF)
		registered
	}

	/** Declare a query topology: invoked by a client, returns one aggregated value.
	  */
	def query[S, R](name: String, agg: Agg[R])(
		block: Var[S] => Flow[R, QueryContext],
	)(implicit tagS: Tag[S], tagR: Tag[R], codecS: Codec[S], codecR: Codec[R], pos: SourcePos): QueryTopology[S, R] = {
		val id = claim(QueryId(name))
		val result = QueryTopology(id, declare[S, R, QueryContext](id, agg, tagS, tagR, pos)(block))
		builtQueries.append(result.asAnyF2)
		result
	}

	/** A stream topology: driven by an append, writes PStates, returns nothing.
	  *
	  * The context provided is `StreamContext[Nothing]`, making `Flow.ackReturn` impossible.
	  */
	def stream_[A](depot: Depot[A])(
		block: Var[A] => Flow[Unit, StreamContext[Nothing]]
	)(implicit tagA: Tag[A], codecS: Codec[A], pos: SourcePos): StreamTopology[A, Unit] = {
		StreamTopology(declare[A, Unit, StreamContext[Nothing]](depot.id, Agg.unit, tagA, implicitly[Tag[Unit]], pos)(block))
	}

	// A stream topology returning `R` aggregated values
	def stream[S, R](depot: Depot[S], agg: Agg[R])(
		block: Var[S] => Flow[R, StreamContext[R]]
	)(implicit tagS: Tag[S], codecS: Codec[S], tagR: Tag[R], codecR: Codec[R], pos: SourcePos): StreamTopology[S, R] = {
		StreamTopology(declare[S, R, StreamContext[R]](depot.id, agg, tagS, tagR, pos)(block))
	}

	private def declare[S, R, C](source: PublicIdentity, agg: Agg[R], tagS: Tag[S], tagR: Tag[R], pos: SourcePos)(
		block: Var[S] => Flow[R, C]
	)(implicit codecS: Codec[S], codecR: Codec[R]): Topology[S, R] = {
		val b = new TopologyBuilder[S](TopologyId(built.length), source, tagS, pos)
		val t = Topology[S, R](b, block(b.input), agg, tagR, codecR)
		built = t.asAnyF2 :: built
		t
	}
}

object Topologies {
	def apply(): Topologies = new Topologies()
}

/** A declared topology, and how it produces its result.
	* S: source type (input variable)
	* R: aggregated return type
	*/
final case class Topology[S, R](
	builder: TopologyBuilder[S],
	flow: Flow[R, Nothing],
	agg: Agg[R],
	tagR: Tag[R],
	codec: Codec[R]
) {
	type Result = R

	def input: Var[S] = builder.input
	
	def id = builder.id

	val compiled = Node.compile(builder, new NodeBuilder(), flow)
	
	def prettyPrint: String = PrettyPrint.format(this)

	private [corama] def output: Var[R] = compiled._2
	
	private [corama] def continuationAfter(afterNode: NodeId): Try[Continuation] = {
		continuationAfterOpt(afterNode, compiled._1)
			.toRight(err(s"Node $afterNode not found in topology $id"))
			.toTry
	}

	private def continuationAfterOpt(
		afterNode: NodeId,
		remainingNodes: List[Node] // remaining nodes at this level
	): Option[Continuation] = {
		remainingNodes match {
			case Nil => None
			case node :: tail => {
				if (node.id === afterNode) {
					Some(Continuation.Basic(this, tail))
				} else {
					node.op match {
						// non-branching nodes just continue onto tail
						case _ : Node.Dynamic
							| _ : Node.Assign
							| _ : Node.Partition
							| _ : Node.PStateNode
							| _ : Node.PStateUpdate
							| _ : Node.LocalAppend
							| Node.AllPartitions
								=> continuationAfterOpt(afterNode, tail)

						case Node.If(cond, ifBranch, elseBranch, _branchOut) =>
							continuationInBranches(afterNode, List(ifBranch, elseBranch)) match {
								case None => continuationAfterOpt(afterNode, tail)
								case Some(cont) => Some(cont.withParent(tail))
							}

						case combine: Node.Combine =>
							continuationInBranches(afterNode, List(combine.block)) match {
								case None => continuationAfterOpt(afterNode, tail)
								case Some(cont) => Some(cont.withinAggregation(combine))
							}
					}
				}
			}
		}
	}

	private def continuationInBranches(
		afterNode: NodeId,
		branches: List[List[Node]],
	): Option[Continuation] = {
		branches match {
			case Nil => None
			case headBranch :: tailBranches => continuationAfterOpt(afterNode, headBranch).orElse {
				// not in this branch, search next
				continuationInBranches(afterNode, tailBranches)
			}
		}
	}
}

private [corama] sealed trait Continuation {
	def agg: Agg[?]
	def output: VarId
	val nodes: List[Node]

	// modifiers
	def withParent(tail: List[Node]): Continuation
	def withinAggregation(node: Node.Combine): Continuation
}

object Continuation {
	case class WithinAggregation(agg: Agg[?], output: VarId, nodes: List[Node]) extends Continuation {
		// aggregations terminate at the end of the block, continuation of parent tail
		// occurs back on the original (aggregating) node
		override def withParent(tail: List[Node]) = this
		override def withinAggregation(combine: Node.Combine): Continuation = this
	}

	case class Basic(topology: Topology[?, ?], nodes: List[Node]) extends Continuation {
		override def withParent(tail: List[Node]) = copy(nodes = nodes ++ tail)
		override def withinAggregation(combine: Node.Combine): Continuation = {
			Continuation.WithinAggregation(combine.agg, combine.out, nodes)
		}
		
		def agg = topology.agg
		def output = topology.output.vid
	}
}

// wrappers for the different types of topology
final case class QueryTopology[S, R] private[corama](id: QueryId, topology: Topology[S, R])

final case class StreamTopology[S, R] private[corama](topology: Topology[S, R])


// Shared trait for PState, Depot and Query which all
// have publicly referenceable names

sealed trait Identity {
	val value: String
}

// IDs which can be referenced directly by clients
sealed trait PublicIdentity extends Identity {
	val value: String
}

case class PStateId(value: String) extends Identity
object PStateId {
	implicit val codec: Codec[PStateId] = Codec.via[PStateId, String](_.value)(PStateId.apply)
}

case class DepotId(value: String) extends PublicIdentity
object DepotId {
	implicit val codec: Codec[DepotId] = Codec.via[DepotId, String](_.value)(DepotId.apply)
}

case class QueryId(value: String) extends PublicIdentity

