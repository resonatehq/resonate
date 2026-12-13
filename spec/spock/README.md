# Atomic Resonate in Spock

Run `spec/spock/check.sh` with Spock 0.17.0. It checks all eight finite
models without partial-order reduction, then replays the JSONL fixtures
and requires a false success by a stale worker to diverge (exit 14).
For one model: `spock check spec/spock/Abstract.spock --model awaits --no-por`.

This is a bounded translation of [the Lean machine](../spec/02-abstract),
not the split executor, a server trace adapter, or a proof of equivalence.
Each action is one `stepOf`. `tick` advances time without running jobs.
A read projects settlement before lease expiry. The default models persist
that projection; `_view` variants return it without writing it back.
Explicit writes and internal touches still persist. Retry dispatch reads a
view and only writes when due. `Ready` means a pending task, not a promise.

| Alphabet | Interleavings checked |
| --- | --- |
| `workers` | Two workers, delayed offer, lease loss and renewal, version checks, release, halt/continue, settlement and retry |
| `awaits` | Runnable parent, internal/external/timer child, fences, suspension, registration, callback and listener drains |
| `peers` | Two runnable objects can await one another, settle, drain and retry |
| `schedules` | One schedule, deletion, catch-up, collision with a timer or worker, timeout and retry |

The `next` actions list the exact requests and arguments explored. They are
separate workloads, not the Cartesian product. Time runs from 0 to 3;
acquisitions past version 2 are excluded, not rejected. Lease TTL and retry
interval are each two ticks. There are two same-origin IDs, one target,
one listener address, singleton heartbeat and suspend lists, and no payloads.
Tags reduce to kind and delay. Schedule occurrences are one tick apart with
literal ID 1 and timeout two ticks after the occurrence. Execute messages
retain the latest offered version per ID; notification presence is sufficient
because settlement is immutable. Search handlers collapse to one 501 action.

Trace fields are post-state observations: `status` (0 for silent), `inner`
for nested fence status, and `observed_promise`/`observed_task` for GET
verdicts. Other response records and malformed wire inputs are out of scope.
The hand-written examples test lease takeover, callback-driven re-acquisition
and schedule deletion without canceling the created promise. A matching prefix
is not evidence of run completion.

`promises`, `tasks`, `obligations`, `schedule` and `preserves` check selected
safety properties: timestamps and deadline verdicts, task/promise consistency,
lease and retry ownership, callback and outbox consistency, schedule progress
on firing, immutable settlement and monotonic versions. They do not port the
entire Lean catalogue or check liveness.
