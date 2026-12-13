# Atomic Resonate in Spock

Run `spec/spock/check.sh` with Spock 0.17.0. It checks all eight atomic
models without partial-order reduction, then replays the JSONL fixtures
and requires a false success by a stale worker to diverge (exit 14).
It then checks the two concurrent models and the histories below.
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

## Concurrent histories

`History.spock` tracks each operation separately from the participant who
issued it. It is generic over request and reply types and knows nothing about
Resonate. `Concurrent.spock` supplies the request alphabet and calls the same
atomic actions as the standalone models. From this directory:

```sh
spock trace Concurrent.spock histories/overlap.jsonl --model concurrent
spock trace Concurrent.spock histories/nonoverlap.jsonl --model concurrent  # expected exit 14
```

A history begins with `{"state":{}}`. Only these events are observed:

- `invoke(id, participant, request)` reserves a fresh operation ID.
- `tick()` advances the clock by one. Include each elapsed tick, even when
  no request arrives. Applications may occur on either side of a tick.
- `respond(id, participant, reply)` delivers the reply fixed at application.

`apply(id)` is hidden. Spock searches for an instant between invocation and
return to apply each completed call exactly once. It can also materialize an
expired lease or promise via hidden `timeout`. Neither invocation nor return
updates the server. A pending call can have taken effect or not; a match
only explains the observed prefix. The empty observations deliberately
avoid exposing the machine or guessing a linearization point.

Both `concurrent` and `concurrent_view` start with runnable object 0 ready
at version 0 and deadline 3. At most three single-use IDs (0–2) and two
participants (0–1, also worker IDs) can issue task acquire (versions 0/1),
task get, resolving fulfillment (versions 1/2) and promise get. Replies are
projections, not wire envelopes. This is a bounded linearizability experiment,
not a checker for arbitrary production histories. A request outside this
alphabet or beyond these bounds cannot be judged by this model.

| History | Expected observation |
| --- | --- |
| `overlap` | The second caller can win before the first returns a conflict. |
| `nonoverlap` | The same conflict before the second invocation is impossible. |
| `pending` | Two identical calls from one participant; the unanswered one must have acquired the task. |
| `delayed` | Version 1 returns after lease takeover and fulfillment at version 2. |
| `deadline` | A read spanning the deadline can return pending; a later read must see timeout. |

## Differential experiment

Run `python3 spec/spock/differential.py` from the repository root with Go
and Spock 0.17.0 on PATH. This opt-in comparison builds the existing
`valid/porc/cmd/conccheck` in a temporary directory. It exits 1 on a
verdict mismatch. Tool errors and inconclusive results abort the run rather
than being counted as rejections. It is separate from `check.sh`.

Each history is encoded twice. Porcupine receives a non-overlapping setup
create, then call/return intervals; Spock starts with the same ready task
and receives invocation and return events. Lowercase letters invoke, uppercase
letters return, and `.` advances one tick. `A0` acquires at version 0, `F1`
fulfills version 1, etc. The status tuple is in invocation order. Spock checks
the grant version; Porcupine also gets the fixed worker and TTL fields.
No call crosses a tick: `conccheck` assigns one `now` per operation.

The corpus has 192 two-call cases at time zero (all four requests, both
outcomes, all three interval orders up to renaming), 144 selected three-call
cases and 24 deadline probes. Of the 360 histories, 248 overlap. Each runs
under both read disciplines. These are generated observations, not captures.

At base `5b1a3701`, the two models disagree on two histories in both modes:
`aA..bB` with `A0 A1` returning `200 409`, and `A0 F1` returning `200 200`.
Spock rejects both. The Go model permits skipping the background lease
step, while Lean's `Object.project` applies `TaskObject.lapse` on every read.
These differences are intentionally reported, not allowlisted.
