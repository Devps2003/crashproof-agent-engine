# Failure matrix

| Failure boundary | Current behavior | Evidence and limits |
| --- | --- | --- |
| Submission response lost | Tenant/key uniqueness returns the existing run for an identical request | Unit test; SQLite durability depends on local disk and configuration |
| Worker killed after checkpoint | Lease expires; a new generation resumes from recorded step | `make chaos-worker`; one local host |
| Old worker attempts completion | Status, generation, and unexpired lease are checked in the write transaction | `make chaos-zombie`; simulated expiration |
| Mock provider commits, response is lost | Retry uses the same operation key; provider uniqueness returns the same effect | `make chaos-payment`; provider is a table in the same database |
| Tenant concurrency race | Claims and counts occur under a serialized SQLite write transaction | Concurrent unit test; does not validate PostgreSQL row-lock semantics |
| Cancellation | Queued work is cancelled; running work observes cancellation at checkpoints | Unit test; cancellation cannot undo an effect already committed |
| Host or disk loss | Not recovered by this implementation | Backups and replicated persistence required |
| Non-idempotent provider loses response | No general exactly-once guarantee | Explicit reconciliation/unresolved state is future work |

The fault hooks are local experiment controls, not an API feature. Do not enable them in a shared deployment.
