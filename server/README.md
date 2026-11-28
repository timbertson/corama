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
