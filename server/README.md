# TODO:

 - versioning identity (protect against execution across mismatched nodes)
 - backpressure for incoming depot appends
 - topology when the appender isn't waiting
 - batching should be done for multiple appends, currently it only really helps for fanouts

# Naming and organisation

Execution begins on a partition. E.g. when triggered by a depot append, it's that depot's partition.

Execution installs a `EvalReceiver` slot in the global `EvalReceivers` registry. This setup produces an `Origin` object which is passed along when the computation jumps to other partitions. Any instance can notify the origin partition of results by invoking that instance's `AcceptEval` GRPC service.

## Concensus via apache ratis

Each task forms an apache ratis group. Each server participates in each of the tasks it replicates (this is statically defined based on taskId ordering and the number of nodes).

Replication updates are written to the ratis log. Application of updates trails the consensus algorithm - i.e the ratis state tracks the canonical log of events, but that log can advance before replicas (even in-sync ones) have actually applied those writes.

## Lifecycle of an append / query

 - 1: append is added to the replog from the leader
      (track: generated seq & response ACK)
       - TODO: store this in SpeculativeState? It already tracks this
 - 2: once replicated (acked), state machine advances replicatedOffset to the highest replicated offset
      (tracking: update generated seq to concrete LogIndex)
   - for APPEND_ACK, the server can return to the client now
 - 3: the leader's ServerTask sees update to replicatedOffset, and collects all depot appends in the log since the last replicatedOffset value
 - 4: For each batch of evaluations (appends/queries)
   - it creates a LocalEvalSink for each item, paired with the LogIndex (None for queries)
   - it spawns evaluations locally
   - local mutations / continuations are captured into EvalState
     - EITHER:
       - don't complete the current edge until this is replicated & acked
         - read-your-writes will be maintained by the SpeculativeView I think,
           so nothing in the same topology can see a regression
           (unless leadership changes, but in that case this execution will be abandoned)
       - or, do the replication before sending continuations (seems bad)
 - 5: as results return (to LocalEvalSink)
   - return results to the client immediately via associated Deferred
   - mark depot offsets as completed locally
     - we can only advance topology in order. So if 3 finishes, that still has to wait on 1 & 2
     - use an in memory state for this, with watermark / sliding window bitset for gaps
   - submit an update to `completedOffset` for each topology advanced
     - this can be periodic, if it gets dropped the consequence is replays, but that's valid

Queries jump straight to step 3 (i.e. it's a combined queue of appends & queries).

Note that submitting an update to completedOffset only needs to happen immediately if there are any ack returns waiting. If the batch was just APPEND acks, nothing's waiting on that update (so it can happen lazily every ~1s)
