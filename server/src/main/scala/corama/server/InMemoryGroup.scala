package corama.server

import cats.data.NonEmptyList
import cats.effect.Deferred
import cats.effect.IO
import cats.effect.Resource
import cats.effect.SyncIO
import cats.effect.std.Queue
import cats.syntax.all.*
import corama.ActiveResource
import corama.InstanceId
import corama.error.ErrorTag.NotLeader
import corama.error.Util
import corama.server.InMemoryGroup.LogEntry
import corama.server.StateMachine.InMemoryStateMachine
import corama.server.ratis.LocalProposer
import flogger.Log
import fs2.concurrent.SignallingRef
import org.apache.ratis.protocol.ClientId
import org.apache.ratis.protocol.RaftGroupId
import corama.server.InMemoryGroup.Submission
import flogger.SyncLogging

class InMemoryGroup(
	private val taskId: TaskId,
	val stateMachines: IOMap[InstanceId, InMemoryStateMachine],
	val submissions: IOMap[InstanceId, Queue[IO, Submission]],
	val logRef: SignallingRef[IO, Vector[Indexed[LogEntry]]],
	state: SignallingRef[IO, InMemoryGroup.State]
)(using log: Log[SyncIO]) extends SyncLogging {
	def currentLeader = state.get.map(_.leader)

	private def leadershipChanges = state.discrete.map(_.leader).changes

	private val group = this

	def leadership(instance: InstanceId): InstanceTaskLeadership = new InstanceTaskLeadership {
		override val taskId: TaskId = group.taskId

		override def isLeader: IO[Boolean] = group.currentLeader.map(_ === Some(instance))

		override def currentLeader = group.currentLeader
	}

	def replog(instance: InstanceId): IO[RepLog] = stateMachine(instance).map { stateMachine =>
		new RepLog {
			override def submit(id: ProposalId, update: ReplicationUpdate): IO[PendingProposal] = {
				val entry = new LogEntry(stateMachine.base.proposerClientId, id, update)
				InMemoryGroup.Submission(entry).flatMap { submission =>
					submissions.use(instance)(_.offer(submission)).as(PendingProposal(id, submission.reply.get))
				}
			}
		}
	}
	
	def stateMachine(instance: InstanceId) = stateMachines.getIO(instance)
	
	def background: IO[Nothing] = Util.joinNothings(List(
		leadershipNotificationLoop,
		processProposalsLoop,
		notifyReplicasLoop
	))

	private def processProposalsLoop: IO[Nothing] = {
		submissions.inner.toList.parTraverse_ { (instance, queue) =>
			stateMachine(instance).flatMap { stateMachine =>
				def loop: IO[Nothing] = {
					queue.take.flatMap { submission =>
						currentLeader.flatMap { leader =>
							if (leader.contains(instance)) {
								logRef.modify { vec =>
									val index = LogIndex(vec.length)
									log.debug(s"Accepting proposal ${submission.entry.id} from ${instance} as ${index}").unsafeRunSync()
									val newLog = vec.appended(Indexed(index, submission.entry))
									(newLog, index)
								}.map(Right.apply)
							} else {
								log.debug(s"Rejecting proposal ${submission.entry.id} from ${instance}").unsafeRunSync()
								// NOTE: ratis does this once with a list of failed proposals, but doing it
								// many times with a single proposal is equivalent enough
								stateMachine.base.notifyNotLeader(List(submission.entry.id))
									.as(Left(NotLeader(leader)))
							}
						}.flatMap { result =>
							submission.reply.complete(result)
						} >> loop
					}
				}
				loop
			}
		} *> Util.neverReached
	}
	
	private def notifyReplicasLoop: IO[Nothing] = {
		stateMachines.inner.toList.parTraverse_ { (_, stateMachine) =>
			Util.drainForever(logRef.discrete.mapAccumulate(0) { (lastSize, vec) =>
				(vec.length, vec.drop(lastSize))
			}.map(_._2).evalMap { changes =>
				// TODO: inject some delay
				changes.toList.traverse { case indexed =>
					val entry = indexed.value
					stateMachine.base.applyTransaction(
						stateMachine.db,
						indexed.logIndex,
						entry.client,
						entry.id,
						entry.update
					)
				}
			})
		} *> Util.neverReached
	}

	private def leadershipNotificationLoop: IO[Nothing] = {
		Util.drainForever(leadershipChanges.evalMap { newLeader =>
			stateMachines.inner.toList.traverse { (instance, sm) =>
				// TODO: inject delay? Leader should probably find out first
				if(newLeader.contains(instance)) {
					sm.base.notifyLeaderReady
				} else {
					// Note: non-leader notifications are also sent once per proposal in the queue
					sm.base.notifyNotLeader(Nil)
				}
			}
		})
	}
	
}

object InMemoryGroup {
	case class Submission(entry: LogEntry, reply: Deferred[IO, Either[NotLeader, LogIndex]])
	object Submission {
		def apply(entry: LogEntry): IO[Submission] = {
			Deferred[IO, Either[NotLeader, LogIndex]].map(new Submission(entry, _))
		}
	}
	
	case class LogEntry(client: ClientId, id: ProposalId, update: ReplicationUpdate)

	def apply(config: ClusterConfig, taskId: TaskId)(using log: Log[SyncIO]): ActiveResource[IO, InMemoryGroup] = {
		val acquire = for {
			instances <- IO.fromTry(config.groupInstances(taskId))
			stateMachines <- instances.traverse { i =>
				given instanceLog: Log[SyncIO] = log.addContext("instanceId" -> i.id.id.toString)
				LocalProposer.generateId.to[IO].flatMap { proposerId =>
					StateMachine.inMemory(taskId, proposerId)
				}.map(i.id -> _)
			}.map(IOMap.apply)
			submissions <- instances.traverse { i =>
				Queue.bounded[IO, Submission](10).map(i.id -> _)
			}.map(IOMap.apply)
			instanceIds = instances.map(_.id)
			state <- SignallingRef[IO].of(State(
				leader = Some(instanceIds.head),
			))
			logRef <- SignallingRef[IO].of(Vector.empty[Indexed[LogEntry]])
			group = new InMemoryGroup(taskId, stateMachines, submissions, logRef, state)
		} yield (group, group.background)
		ActiveResource(Resource.eval(acquire))
	}

	case class State(
		val leader: Option[InstanceId],
	)
}

class InMemoryGroups(val groups: IOMap[RaftGroupId, InMemoryGroup])
