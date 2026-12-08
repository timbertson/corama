package corama.server.ratis

import awry.syntax.*
import corama.server.*
import corama.server.db.RocksDb
import org.apache.ratis.protocol.{Message, RaftGroupId}
import org.apache.ratis.server.RaftServer
import org.apache.ratis.server.storage.RaftStorage
import org.apache.ratis.statemachine.{StateMachineStorage, TransactionContext}
import org.apache.ratis.statemachine.impl.{BaseStateMachine, SimpleStateMachineStorage}
import java.io.File
import java.util.concurrent.CompletableFuture
import cats.effect.SyncIO
import java.{util => ju}
import scala.jdk.CollectionConverters.*
import org.apache.ratis.protocol.RaftClientRequest
import cats.effect.unsafe.IORuntime
import cats.effect.IO
import corama.Codec

class RatisStateMachine(
	val base: StateMachineLogic,
	val runtime: IORuntime
) extends BaseStateMachine with StateMachine {
	private val storage = new SimpleStateMachineStorage()
	private var dbOpt: Option[RocksDb] = None
	private var release: Option[SyncIO[Unit]] = None

	override def db: RocksDb = dbOpt.getOrElse(throw new IllegalStateException("StateMachine not initialized"))

	override def initialize(server: RaftServer, group: RaftGroupId, raftStorage: RaftStorage): Unit = {
		super.initialize(server, group, raftStorage)
		storage.init(raftStorage)
		val dir = new File(raftStorage.getStorageDir().getStateMachineDir(), s"db-${base.task.id}")
		val (db, release) = RocksDb(dir.getPath()).allocated.unsafeRunSync()
		dbOpt = Some(db)
		this.release = Some(release)
		base.init(db).unsafeRunSync()(using runtime)
	}

	override def getStateMachineStorage(): StateMachineStorage = storage

	override def close(): Unit = {
		release.foreach(_.unsafeRunSync())
		dbOpt = None
		release = None
	}

	def proposalId(req: RaftClientRequest) = ProposalId(req.getCallId())

	// override def query(request: Message): CompletableFuture[Message] = {
	// }

	// // Only occurs on leader
	// override def startTransaction(request: RaftClientRequest): TransactionContext = {
	// 	super.startTransaction(request).setStateMachineContext(true) // any non-null object will do
	// }

	override def notifyNotLeader(pendingEntries: ju.Collection[TransactionContext]): Unit = {
		val ids = pendingEntries.asScala.map(ctx => proposalId(ctx.getClientRequest())).toSeq
		base.notifyNotLeader(ids)
	}.unsafeRunSync()

	// override def notifyLeaderReady(): Unit = ???
	// TODO: trigger evaluation of replicated-but-not-completed appends
	// and clear state?
	
	override def applyTransaction(trx: TransactionContext): CompletableFuture[Message] = {
		val entry = trx.getLogEntry
		val rawIndex = entry.getIndex()
		val logIndex = LogIndex(rawIndex)
		val clientRequest = trx.getClientRequest()
		val id = proposalId(clientRequest)
		(
			for {
				update <- IO.fromTry(Codec.decode(implicitly[Codec[ReplicationUpdate]], entry.getStateMachineLogEntry.getLogData.toByteArray()))
					.withContext(s"Decoding ReplicationUpdate at log index ${logIndex}")
				_ <- base.applyTransaction(db, logIndex, clientRequest.getClientId(), id, update)
				_ <- IO.delay(updateLastAppliedTermIndex(entry.getTerm(), rawIndex))
			} yield Message.EMPTY
		).unsafeToCompletableFuture()(runtime)
	}
}
