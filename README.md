# Keel (`keel-rt`)

Keel is a small Rust library that runs workflows: a set of steps (nodes) with
"this runs after that" links between them (a DAG). You write what each step
does; Keel decides when it runs, passes outputs along, retries, times out,
waits for a person, and cancels. If the process dies, a new one resumes the
workflow from its last saved snapshot.

The kernel knows nothing about agents, HTTP or SQL. Those live in sibling
crates:

| Crate | Does |
|---|---|
| `keel-rt` | The kernel: scheduling, state, retries, waiting, cancel. |
| [`keel-rt-sqlite`](crates/keel-rt-sqlite/README.md) | Saves workflows to a SQLite file so they survive a crash. |
| [`keel-rt-http`](crates/keel-rt-http/README.md) | A local HTTP server and client to start, inspect, approve and cancel runs. |
| [`keel-rt-schedule`](crates/keel-rt-schedule/README.md) | Starts a workflow on a cron schedule. |
| [`keel-rt-wasm`](crates/keel-rt-wasm/README.md) | Runs steps written as WebAssembly components. |

The source of truth is `nessalabs/keel-rt` on Origin. GitHub is not the kernel.

## Get started

You need Rust 1.95 (`rust-toolchain.toml` pins it).

```sh
cargo test --workspace -- --test-threads=1
cargo run --example research_diamond
cargo run --example waiting
just coverage        # CI requires 100% line coverage of the kernel
```

## Use it

```rust
use bytes::Bytes;
use keel_rt::{NodeOutcome, Runtime, WorkflowDefinition};

let def = WorkflowDefinition::builder("job-1")
    .node("fetch", "fetch")
    .node("save", "save")
    .edge("fetch", "save")          // save runs after fetch succeeds
    .build()?;

let rt = Runtime::builder()
    .concurrency(4)
    .register_fn("fetch", |_ctx| async { NodeOutcome::Succeeded(Bytes::from_static(b"ok")) })
    .register_fn("save", |_ctx| async { NodeOutcome::Succeeded(Bytes::new()) })
    .build();

let state = rt.run(def).await?;     // start and wait until it finishes
assert!(state.is_successful_finish());
```

Things to know before you build on it:

- A step runs only when every step before it succeeded. If a step fails, the
  whole run fails and the rest is cancelled. Both are defaults you can change
  per workflow.
- Resume is at-least-once: a step that was running when the process died runs
  again. Make your steps safe to repeat.
- Dropping an `ExecutionHandle` cancels the run.

## Learn more

- [Guide](docs/GUIDE.md): the full reference for resume, events, timers,
  waiting, failure scope, testing and fault injection.
- [State atlas](docs/state/README.md): how each part changes state, with model
  checks.
- [Architecture](docs/ARCHITECTURE.md) and [ADRs](docs/adr/).
- [AGENTS.md](AGENTS.md): rules for changing this repository.
