package example

import corama._
import cats.syntax.all._
import cats.effect._
import flogger.Log
import corama.server.ClusterConfig
import corama.server.Cluster
import corama.client.TopologyClient
import corama.internal.PrettyPrint
import flogger.IOLogging
import org.slf4j.bridge.SLF4JBridgeHandler

/** A slice of `example.HelloWorldModule` rewritten in [[Flow]], as an API check.
  *
  * The chosen slice is the assignment-propagation path from Main.scala:198-230 and
  * the `userTickets` query from Main.scala:233-269. Those are the parts that fan out
  * and re-partition, so they exercise exactly what the eager builder handles badly.
  *
  * Compare `Main.scala`'s version: every var is a string literal, every type is
  * `Object`, and the fan-out at `.each(Ops.EXPLODE, "*ticketIds").out("*ticketId")`
  * is invisible in the types. Here the same shape typechecks, and `Interp` runs it.
  */
object Example extends IOApp with IOLogging {
	SLF4JBridgeHandler.removeHandlersForRootLogger(); SLF4JBridgeHandler.install()

	import io.circe.generic.auto._
	implicit val log: Log[SyncIO] = Log.empty

	case class Ticket(id: Long, requester: String, description: String)
	object Ticket {
		implicit val codec: Codec[Ticket] = Codec.json
	}

	case class FullTicket(ticket: Ticket, assignee: Option[Long])
	object FullTicket {
		implicit val codec: Codec[FullTicket] = Codec.json
	}

	case class Assignment(ticketId: Long, assigneeId: Long)
	object Assignment {
		implicit val codec: Codec[Assignment] = Codec.json
	}

	val topologies: Topologies = Topologies()

	val fullTickets = topologies.pstateKV[Long, FullTicket]("fullTickets")
	val userTickets = topologies.pstateKVSet[Long, Long]("userTickets")
	val users = topologies.pstateKV[Long, String]("users")

	val newTickets: Depot[Ticket] = topologies.depot("newTickets")
	val ticketAssignment: Depot[Assignment] = topologies.depot("ticketAssignment")

	/** Propagate an assignment: update the ticket, add to the new owner's set,
	  * remove from the previous owner's. Ack returns whoever owned it before.
	  *
	  * The `AckReturning[Option[Long]]` in the requirement is what `Flow.ackReturn`
	  * below contributes: this fragment only goes in a topology declared to aggregate
	  * ack returns of that type.
	  */
	def propagateAssignment(assignment: Var[Assignment]) =
		for {
			ticketId <- assignment.map(_.ticketId)
			newOwner <- assignment.map(_.assigneeId)

			// Partition by ticket: read the previous assignee before overwriting it.
			// Rama's version carries `prevAssignee` on an intermediate depot record so
			// a retry can't lose it (Main.scala:196-200); the same concern applies here.
			_ <- Flow.hashPartition(ticketId)
			_ <- ticketId.foreach { id => println(s"Getting ticket ${id}") }
			existingOpt <- fullTickets.key(ticketId).get
			_ <- existingOpt.foreach { id => println(s"Got ticket ${id} @ ${existingOpt}") }
			// TODO: filterMap is clearer
			existing <- existingOpt.explodeBy(_.toList)
			previousOwner <- existing.map(_.assignee)
			_ <- fullTickets.key(ticketId).updateWith(newOwner) { (cur, owner) =>
				cur.map(_.copy(assignee = Some(owner)))
			}
			previousOwnerList <- previousOwner.into[List]

			// Partition by the new owner: add the ticket to their set.
			// This write is in a different transaction (in terms of pstate upates)
			_ <- Flow.hashPartition(newOwner)
			_ <- userTickets.key(newOwner).add(ticketId)

			// And remove from the previous owner, when there was a different one.
			oldOwnerOpt <- previousOwner.mapWith(newOwner)((prev, now) => prev.filter(_ != now))
			oldOwner <- oldOwnerOpt.explodeBy(_.toList)
			_ <- Flow.hashPartition(oldOwner)
			_ <- userTickets.key(oldOwner).remove(ticketId)
		} yield previousOwnerList

	/** List a user's tickets: fan out over their ticket ids, look each one up on its
	  * own partition, then collapse the results back into a single list.
	  */
	def listUserTickets(userId: Var[Long]): Flow[List[Ticket], Any] = {
		for {
			_ <- Flow.hashPartition(userId)
			ids <- userTickets.key(userId).selectAll

			// Each ticket lives on its own partition. Explode
			// fans out each ID
			ticketId <- ids.explodeBy(_.toList.sorted)
			_ <- Flow.hashPartition(ticketId)
			fullOpt <- fullTickets.key(ticketId).get
			full <- fullOpt.explodeBy(_.toList)
			ticket <- full.map(_.ticket)
			tickets <- ticket.into[List]
		} yield tickets
	}

	val userTicketsQuery: QueryTopology[Long, List[Ticket]] =
		topologies.query("userTickets", Agg.list[Ticket])(listUserTickets)

	val fullTicketsQuery: QueryTopology[Long, List[FullTicket]] =
		topologies.query("fullTicket", Agg.list[FullTicket]){ ticketId =>
			for {
				_ <- Flow.hashPartition(ticketId)
				ticket <- fullTickets.key(ticketId).get
				tickets <- ticket.map(_.toList)
			} yield tickets
		}

	val assigning: StreamTopology[Assignment, List[Option[Long]]] =
		topologies.stream(ticketAssignment, Agg.list[Option[Long]])(propagateAssignment)

	val ticketCreation = topologies.stream(newTickets, Agg.unit) { ticket =>
		for {
			ticketId <- ticket.map(_.id)
			_ <- Flow.hashPartition(ticketId)
			// lens = fullTickets.key(ticketId)
			fullTicket <- ticket.map(FullTicket(_, None))
			existing <- fullTickets.key(ticketId).get
			result <- existing.fold {
				fullTickets.key(ticketId).put(fullTicket).as(Flow.unit)
			} { _existing =>
				// ignore resubmission
				Flow.unit
			}
		} yield result
	}

	override def run(args: List[String]): IO[ExitCode] = {
		println("flow.Example")
		
		// Seed three tickets owned by user 111, one by 222.
		val tickets = List(
			Ticket(1, "Troubles McGee", "My printer is on fire!"),
			Ticket(2, "Troubles McGee", "I don't have water"),
			Ticket(3, "Passerby", "There seems to be a fire"))

		ClusterConfig.ephemeral(numPartitions = 12, numTasks = 1, numInstances = 1).use { config =>
			TopologyClient(config.clientConfig, topologies).use { client =>
				Cluster.runningCluster(config, topologies).use { _ =>
					def createTicket(ticket: Ticket) = {
						client.append(newTickets, ticket).void
					}

					def assignTicket(userId: Long, ticketId: Long): IO[AckReturns] = {
						client.append(ticketAssignment, Assignment(ticketId = ticketId, assigneeId = userId))
					}

					for {
						_ <- log.info(s"Cluster config: ${config}").to[IO]
						_ <- log.info(s"Topologies:\n${PrettyPrint.format(topologies)}").to[IO]
						_ <- tickets.traverse_(createTicket)
						_ <- assignTicket(111L, 1L)
						_ <- assignTicket(111L, 2L)
						_ <- assignTicket(222L, 3L)

						_ = println("Getting user tickets")
						listed <- client.query(userTicketsQuery, 111L)
						_ = println(s"  user 111 tickets: $listed")

						expected = List(tickets(0), tickets(1))
						_ = assert(listed == expected, s"expected $expected, got $listed")
						

						// Reassign ticket 1 from user 111 to user 222 and check both sets moved.
						acks <- assignTicket(222L, 1L)

						// And the ack *return* carries a value back: who owned the ticket before.
						previous <- IO.fromTry(acks.unique(assigning))
						_ = println(s"  reassigned ticket 1, previously owned by: $previous")
						_ = assert(previous == Some(111L), s"ack return: $previous")

						_ <- client.query(userTicketsQuery, 222L).map { result =>
							assert(result.map(_.id).toSet === Set(3L, 1L), s"new owner: ${result}")
						}
						_ <- client.query(userTicketsQuery, 111L).map { result =>
							assert(result.map(_.id).toSet === Set(2L), s"old owner: ${result}")
						}
						_ <- client.query(fullTicketsQuery, 1L).map { result =>
							assert(result == List(FullTicket(tickets(0), Some(222L))), s"ticket: ${result}")
						}

						// Reassigning to the same owner must not remove the ticket.
						_ <- assignTicket(222L, 1L)
						_ <- client.query(userTicketsQuery, 222L).map { result =>
							assert(result.map(_.id).toSet == Set(3L, 1L), s"self-reassign: ${result}")
						}
					} yield ExitCode.Success
				}
			}
		}
	}
}
