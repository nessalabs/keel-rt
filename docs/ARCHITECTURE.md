# Keel-rt architecture

Current-thread DAG kernel. One execution = one apply loop + N execute tasks.
No work-stealing, no product resource types, no YAML/HTTP/CLI.

## Modules

```
src/domain/          rules. No tokio, no runtime, no std::net.
  definition.rs      validated DAG; OnFailure + Join live here only
  ids.rs             NodeId / WorkflowId / ExecutionId / ExecutorId / ResumeToken
  outcome.rs         NodeOutcome, Resume, Recover, NodeError
  policy.rs          Policy port + Accept / Retry / NeverWait
  snapshot.rs        persistable ExecutionSnapshot (HashMap + definition order)
  state.rs           Execution aggregate + NodeState / ExecutionState
  apply.rs           apply / join / fail-fast / FailSubtree (impl Execution)
  events.rs          Event as data (no EventLog, no NodeReady)
  time.rs            Timestamp value object

src/runtime/         bundle. May import domain. Never imported by domain.
  runtime.rs         Runtime / RuntimeBuilder / drive wait (inbox vs Clock::wait_until)
  scheduler.rs       apply → dispatch → persist → emit. Given now; does not wait.
  spawn.rs           one tokio::spawn per execute; completions are Events
  inject.rs          Event + unbounded mpsc (see docs/adr/0001)
  handle.rs          ExecutionHandle; Drop cancels; not Clone
  executor.rs        Executor port, FunctionExecutor, ExecutionContext
  store.rs           StateStore port; MemoryStore / NoopStore
  sink.rs            EventSink port; FnSink / NoopSink
  time.rs            Clock port; SystemClock

src/testing/         feature test-util. Harness + doubles. Not the kernel.
```

**Dependency arrow:** `testing → runtime → domain`. Never reverse. No cycles
between crate modules.

**Public surface** is the crate root (`lib.rs` re-exports). `domain` and
`runtime` are `pub(crate)`. `Execution::apply` is the documented domain API
(used by apply-only benches and stale/timer packs). Inspect live runs through
`ExecutionHandle` / `ExecutionSnapshot`.

These two diagrams are the **committed baseline** for PRs (`AGENTS.md`).
Regenerate from `src/**/mod.rs` + `src/lib.rs` re-exports — do not invent modules
or types.

### (a) Repo / module map

```mermaid
flowchart TB
  subgraph crate["keel-rt  lib.rs re-exports"]
    ROOT["pub use: WorkflowDefinition Runtime RuntimeBuilder<br/>ExecutionHandle Execution Executor Policy<br/>StateStore EventSink Event Clock NodeOutcome ExecutionState<br/>ResumeError"]
  end

  subgraph testing["src/testing/  feature test-util"]
    Tclock[clock]
    Tfail[failpoint]
    Tfaults[faults]
    Tharness[harness]
    Trec[recording]
    Tscript[scripted]
    Tstore[store]
  end

  subgraph runtime["src/runtime/  may import domain"]
    Rrt[runtime]
    Rsched[scheduler]
    Rspawn[spawn]
    Rinj[inject]
    Rhandle[handle]
    Rexec[executor]
    Rstore[store]
    Rsink[sink]
    Rtime[time]
  end

  subgraph domain["src/domain/  no tokio / runtime / std::net"]
    Ddef[definition]
    Dids[ids]
    Dout[outcome]
    Dpol[policy]
    Dsnap[snapshot]
    Dstate["state/  mod.rs + apply.rs + restore.rs"]
    Dev[events]
    Dtime[time]
  end

  subgraph siblings["sibling crates (depend on keel-rt, not reverse)"]
    sqlite[keel-rt-sqlite]
    http[keel-rt-http]
    sched[keel-rt-schedule]
  end

  ROOT --> testing
  ROOT --> runtime
  ROOT --> domain
  testing --> runtime
  testing --> domain
  runtime --> domain
  sqlite --> crate
  http --> crate
  sched --> crate
```

`keel-rt-http` `KeelClient` POSTs `StartBody` to `POST /start`
(`Runtime::start`, returns `ExecutionId`). `StartBody` **is** kernel
`WorkflowDefinition::durable_bytes` (`id`, `on_failure`, nodes with
`join`, edges) — not a snapshot dump. Live handles stay on the server
so Drop does not cancel; terminals are reaped. GETs `InspectView` from
`GET /inspect/:id`, then POSTs `CompleteBody` to `POST /complete`, or
thin aliases `POST /approve` / `POST /reject` (`OutputBody` /
`TokenBody` → the same complete apply), or
`POST /cancel/:id` (`Runtime::cancel` by id — same inbox Cancel as
handle Drop). `GET /executors` returns `ExecutorsView` from
`Runtime::executor_ids` (registered ids plus builtin `wait`).
Same secret. The server wraps [`Runtime::start`] / [`Runtime::inspect`]
/ [`Runtime::complete`] / [`Runtime::cancel`]. No HTTP types in kernel
`src/`. `InspectView` JSON carries the wait token once
(`InspectNodeState::Waiting { token }`, not a cloned kernel `NodeState`).
Succeeded owns output bytes as one base64 field — the same compact
wire as `POST /complete` Succeeded and `POST /approve` `output`
(kernel Resume `[u8]` serde stays in-process). Running / Waiting /
Failed do not. Inspect JSON over `MAX_BODY` is **413**.
Custom node types: implement [`Executor`],
[`RuntimeBuilder::register`] before listen; `GET /executors` lists those
ids plus builtin `wait`. No `POST /register`, no YAML, no typed I/O on
`StartNode`.
`POST /complete` and `POST /cancel/:id` ClaimedElsewhere is
**423 Locked** `{"error":"claimed_elsewhere"}` (not 400, not 409).

```mermaid
flowchart LR
  author[author Executor type]
  builder["RuntimeBuilder::register"]
  catalog["GET /executors"]
  start["POST /start"]
  author --> builder --> catalog
  catalog -->|"missing id → 400 names only that id"| start
```

```mermaid
flowchart LR
  other[other process]
  client[KeelClient]
  httpStart["keel-rt-http POST /start"]
  httpGet["keel-rt-http GET /inspect"]
  httpExec["keel-rt-http GET /executors"]
  httpPost["keel-rt-http POST /complete"]
  httpApprove["keel-rt-http POST /approve"]
  httpReject["keel-rt-http POST /reject"]
  httpCancel["keel-rt-http POST /cancel"]
  rts["Runtime::start"]
  rti["Runtime::inspect"]
  rte["Runtime::executor_ids"]
  rtc["Runtime::complete"]
  rtx["Runtime::cancel"]
  other --> client
  client --> httpStart --> rts
  client --> httpGet --> rti
  client --> httpExec --> rte
  client --> httpPost --> rtc
  client --> httpApprove --> rtc
  client --> httpReject --> rtc
  client --> httpCancel --> rtx
```

```mermaid
classDiagram
  class KeelClient {
    +new(base_url, CompleteSecret)
    +without_secret(base_url)
    +hang_bound(Duration)
    +start(StartBody) ExecutionId
    +executors() ExecutorsView
    +inspect(execution_id) InspectView
    +complete(token, Resume)
    +approve(token, Bytes)
    +reject(token)
    +cancel(execution_id)
  }
  class ExecutorsView {
    executors
  }
  class OutputBody {
    token ResumeToken
    output Bytes
  }
  class TokenBody {
    token ResumeToken
  }
  class StartBody {
    id
    on_failure
    nodes
    edges
  }
  class StartNode {
    id
    executor_id
    join
  }
  class StartEdge {
    from
    to
  }
  class StartView {
    execution_id
  }
  class InspectView {
    execution_id
    state
    nodes
    +resume_token(NodeId)
  }
  class InspectNode {
    id
    state InspectNodeState
  }
  class InspectNodeState {
    Pending Ready
    Running attempt
    Waiting token attempt
    Succeeded output
    Failed Cancelled TimedOut
  }
  class Decision {
    Complete Bytes
    Fail
    Reinvoke
  }
  class CompleteBody {
    token ResumeToken
    resume Resume
  }
  class Resume {
    Complete NodeOutcome
    Reinvoke
  }
  StartBody --> StartNode
  StartBody --> StartEdge
  Decision --> Resume : Into
  KeelClient --> StartBody : POST /start
  KeelClient --> StartView
  KeelClient --> InspectView : GET JSON
  InspectView --> InspectNode
  InspectNode --> InspectNodeState
  KeelClient --> CompleteBody : POST JSON
  KeelClient --> ExecutorsView : GET /executors
  KeelClient --> OutputBody : POST /approve
  KeelClient --> TokenBody : POST /reject
```

`keel-rt-schedule` is two halves and a loop. `When` (a cron in a timezone, or one
instant) says the next due instant after a given one. `Alarms` holds one deadline
per key and waits for the earliest; deadlines can be set and cleared while it
waits, and one that is already past is due at once. `Schedule` is both and
`Runtime::start`: due → start → arm next. Drop `RunningSchedule` stops further
starts. The kernel does not depend on this crate.

A host that keeps schedules in its own store uses `When` and `Alarms` without
`Schedule`: it stores the next due instant, sets it again at startup, and decides
itself what a due key does.

```mermaid
classDiagram
  class When {
    +cron(expr, tz) When
    +at(Timestamp) When
    +next_after(now) Timestamp
  }
  class Alarms {
    +set(key, at)
    +clear(key) bool
    +next() key, at
  }
  class ScheduleSpec {
    when When
    definition Arc
    +next_after(now) Timestamp
  }
  class SpecError
  When --> SpecError
  class Schedule {
    +builder(Runtime) ScheduleBuilder
    +run() RunningSchedule
  }
  class ScheduleBuilder
  class RunningSchedule {
    Drop stops further starts
  }
  class Runtime {
    +start(WorkflowDefinition) Handle
  }
  Schedule --> ScheduleSpec
  Schedule --> Alarms : one wait
  ScheduleSpec --> When
  Schedule --> ScheduleBuilder
  Schedule --> RunningSchedule
  Schedule --> Runtime : start each fire
```

### (b) Public run-loop types

Ports are traits. `Scheduler` / `inject::Event` are crate-private and
stay off this diagram.

```mermaid
classDiagram
  class RuntimeBuilder {
    +register_fn(id, f) RuntimeBuilder
    +register(Executor) RuntimeBuilder
    +store(StateStore) RuntimeBuilder
    +policy(Policy) RuntimeBuilder
    +sink(EventSink) RuntimeBuilder
    +clock(Clock) RuntimeBuilder
    +concurrency(n) RuntimeBuilder
    +cancel_bound(d) RuntimeBuilder
    +build() Runtime
  }
  class Runtime {
    +start(WorkflowDefinition) Result~ExecutionHandle, StartError~
    +run(WorkflowDefinition) Result~ExecutionState, StartError~
    +resume(ExecutionId) Result~ExecutionHandle, ResumeError~
    +inspect(ExecutionId) Option~ExecutionSnapshot~
    +complete(ResumeToken, Resume) Result
  }
  class ExecutionHandle {
    <<must_use Drop cancels>>
    +execution_id() ExecutionId
    +wait() ExecutionState
    +wait_stable() ExecutionState
    +cancel()
    +resume(ResumeToken, Resume) Result
    +inspect() ExecutionSnapshot
  }
  class Execution {
    +apply(ApplyCmd, Policy, Timestamp) Result~ApplyEffect, ApplyError~
    +from_snapshot(WorkflowDefinition, ExecutionSnapshot) Result
    +snapshot() ExecutionSnapshot
    +definition() WorkflowDefinition
  }
  class WorkflowDefinition {
    +builder(id) WorkflowDefinitionBuilder
    +on_failure() OnFailure
  }
  class Executor {
    <<trait>>
    +id() ExecutorId
    +execute(ExecutionContext) NodeOutcome
  }
  class Policy {
    <<trait>>
    +decide(NodeOutcome, attempt) PolicyDecision
  }
  class StateStore {
    <<trait>>
    +put(ExecutionSnapshot)
    +get(ExecutionId)
    +persist(Execution)
    +persist_with_events(Execution, Event[])
    +workflow_definition(ExecutionId)
  }
  class EventSink {
    <<trait>>
    +emit(Event)
    +try_emit(Event) Result~SinkError~
  }
  class NodeState {
    <<enum>>
    Pending
    Ready runnable_at
    Running Waiting
    Succeeded Failed Cancelled TimedOut
  }
  class Clock {
    <<trait>>
    +now() Timestamp
    +sleep(Duration)
    +wait_until(Timestamp)
  }
  class Event {
    <<enum>>
    ExecutionStarted Succeeded Failed Completed Cancelled
    NodeStarted Succeeded Failed AttemptFailed TimedOut Cancelled Waiting
    +node_id() Option~NodeId~
    +attempt() Option~u32~
  }
  class NodeOutcome {
    <<enum>>
    Succeeded
    Failed
    Waiting
    TimedOut
  }
  class ExecutionState {
    <<enum>>
    Created Running Waiting
    Succeeded Failed Cancelled Completed
    +is_terminal() bool
    +is_successful_finish() bool
  }
  class ResumeError {
    <<enum>>
    UnknownExecution AlreadyActive ClaimedElsewhere
    DefinitionMissing Snapshot UnregisteredExecutors Store
  }
  class FunctionExecutor
  FunctionExecutor ..|> Executor
  RuntimeBuilder --> Runtime : build
  Runtime --> ExecutionHandle : start / resume
  Runtime ..> WorkflowDefinition : start/run/resume
  Runtime ..> ResumeError : resume
  Runtime --> Executor
  Runtime --> Policy
  Runtime --> StateStore
  Runtime --> EventSink
  EventSink ..> Event : emit
  Runtime --> Clock
  ExecutionHandle --> ExecutionState : wait
  ExecutionHandle --> Execution : apply loop
  Execution --> WorkflowDefinition
  Execution --> ExecutionState
  Executor ..> NodeOutcome : execute
  Policy ..> NodeOutcome : decide
```

## Absences (structure tests hold these)

- No Agent, HTTP, SQL, crawl, or HITL **types** in `src/`.
- No `rusqlite` / `postgres` / `sqlx` in the kernel crate or `src/`.
- No `utils` / `common` / `helpers` / `shared`.
- No Runtime-wide FailSubtree or AllDone switch.
- No test-only constructor that builds an illegal `WorkflowDefinition`.
- Waiting is a node state. Retry delay is `Ready { runnable_at }` (`Timestamp` T on the snapshot).
- Snapshot is execution state. Definition is data (hash on the snapshot).

File store lives in sibling `crates/keel-rt-sqlite`. It depends on `keel-rt`.
The kernel does not depend on it. Cheap to delete: remove the crate, do not
edit `scheduler.rs`.

## Where to change

| If you are changing…                         | Touch                                      | Do not touch              |
|----------------------------------------------|--------------------------------------------|---------------------------|
| AND-join / AllDone readiness                 | `definition` + `apply` remain-pred         | scheduler                 |
| Fail-fast / FailSubtree                      | `definition` (opt-in) + `apply`            | `RuntimeBuilder`          |
| Retry / reject Waiting                       | a `Policy` impl                            | readiness / Runtime drive |
| User work / sleep                            | `Executor` / `ExecutionContext`            | `apply`                   |
| Persist / dirty slots                        | `StateStore` / `MemoryStore`               | scheduler policy          |
| File-backed store                            | `crates/keel-rt-sqlite`                    | `scheduler.rs` / kernel `Cargo.toml` |
| Snapshot resume / CAS                        | `restore.rs` + `Runtime::resume`           | event replay              |
| RetryFailed recover                          | `apply` + `Runtime::resume_with`           | `handle.resume` (token)   |
| Wait / gate complete                         | `Wait` + `Runtime::complete`               | HTTP crate (secret/bind)  |
| Out-of-process start + inspect + complete + cancel | `keel-rt-http` `KeelClient` / `StartBody` / `InspectView` / `Runtime::cancel` | resume / schedule HTTP |
| Runtime inspect by id                        | `Runtime::inspect` (live or store)         | HTTP / HITL types         |
| Cancel, wait, token-resume, inspect          | `handle` + `inject::Event`                 | domain types              |
| Ready-queue / permits / spawn                | `scheduler` + `spawn`                      | `Policy`                  |
| Test graph construction                      | `WorkflowTest`                             | private scheduler fields  |
| Snapshot walk order                          | `ExecutionSnapshot::iter_nodes`            | HashMap `.node(id)`       |

## Apply vs run

- **`Execution::apply`** — synchronous, no I/O. Policy is consulted here.
- **`ApplyEffect`** — public `events` / `changed`. `newly_runnable` and
  `to_abort` are crate-private `NodeSlot` vectors (not on this diagram).
  Apply-only drivers call `newly_runnable_ids(&exec)`. The scheduler enqueues
  and aborts by slot. Public `inputs_for` stays `HashMap<NodeId, Bytes>`.
- **`Runtime::start` / `run`** — fail-fast if an executor id is missing, then
  spawn the apply loop. Drop `ExecutionHandle` cancels (`#[must_use]`).
  `start` always creates a new `ExecutionId`.
- **`Runtime::resume`** — load snapshot + definition, rebuild, re-dispatch
  Ready nodes. Running-at-crash is re-invoked (at-least-once, keyed by
  attempt). See `docs/adr/0004-resume-at-least-once.md`.
- Default `OnFailure` = `FailExecution`. Default `Join` = `AllSucceeded`.

## Bounds

- **Concurrency:** `RuntimeBuilder::concurrency` (permits). In-flight execute
  tasks ≤ that number.
- **Apply inbox:** unbounded mpsc (ADR 0001). Producers are execute tasks +
  handle ops; they must not block on apply. Persist is inline, not a queue.
- **Retry:** `RetryPolicy::max_attempts` is the only retry bound. Delay is
  **T** (`Timestamp` millis) on `Ready { runnable_at: Some(T) }`, not a wait
  state and not a sqlite timer row. Resume restores T. Apply is given `now`:
  a due park is not `StartNode`-able until `RetryDue` clears T (`is_ready_now`
  is true when `at <= now`; `StartNode` still requires `Ready { None }`).
  If `now < T` the Runtime drive waits (`Clock::wait_until`). If `now >= T`,
  `RetryDue` then dispatch. `TimedOut` is already on the snapshot when policy
  **Accepts** a timeout at `FinishNode` — the deadline does not re-decide.
  `timeout_after` / executor Delay is **Running**, not snapshot T. Tests inject
  `Clock` at the Runtime builder (`FakeClock` is harness-only). Drop of the
  handle cancels the drive waiter (RAII).
- **Cancel hang:** `cancel_bound` is **wall** time (`tokio::time::sleep` in
  the Runtime drive), not `Clock`. A paused test clock does not stretch it.
  The sleeper is an `AbortHandle` on the drive loop and is aborted when the
  drive exits (no wake into a dead execution).
  `SpawnSet` Drop aborts leftover execute tasks (JoinSet, not detach).
- **Permits:** held only while a node is `Running`. Waiting releases. Inspect
  via [`ExecutionSnapshot::running_count`] / [`waiting_count`].

## Performance gate

No Criterion crate. The gate is the in-tree harness:

```bash
cargo test --test stress -- --nocapture --test-threads=1
cargo test --test stress_100k -- --nocapture --test-threads=1
cargo test --test stress_uneven -- --nocapture --test-threads=1
```

Numbers live in `benches/BASELINE.md`. A hot-path change that regresses those
medians is a bug: fix or revert and ADR.

This crate does not pick an allocator and has no `jemalloc` feature.
See `benches/JEMALLOC.md` — jemalloc vs sys on `current_thread` was noise;
do not recommend it from those numbers. Jemalloc lives only in a separate
unpublished bench binary (`benches/jemalloc_compare`).

## Coverage gate

`just coverage` / `./scripts/coverage.sh` runs `cargo llvm-cov` on the default
suite (not `stress_100k`). CI fails unless kernel `src/` line coverage is
**100%** (`coverage/BASELINE` allowlist is empty). `src/testing/` does not
count. The sibling store crate is not kernel `src/`.
