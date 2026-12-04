# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Purpose

`graph_ddb` is a Rust library experimenting with a graph database built on top of DynamoDB.
The model is Datomic on DynamoDB: Datomic stores its indices in DynamoDB tables and answers Datalog over them.
Here, the indices are DynamoDB items too, but the query language is graph-oriented, Gremlin-like (traversals such as `V(ids).out(..).has(..)`), not Datalog.

Research and open questions: `reports/Graph index design on DynamoDB.md` (notes in `research_notes/`).

## Design decisions

Record decisions here as they are made. Counts, updates and deletes are still open.

- **Deployment:** the library must work from both short-lived callers (Lambda, no warm cache) and long-lived processes. Nothing may depend on a warm cache or a background process.
- **No transactor:** no single serial writer as in Datomic. Writers are independent and use DynamoDB's own conditional writes and transactions where atomicity is needed.
- **Edge identity:** no parallel edges. An edge is identified by (source, label, target); there is no separate edge id.
- **Index layout (candidate B in the report):** each edge is two base-table items, always written in one DynamoDB transaction.
  - Vertex: `pk = V#<id>`, `sk = V`, attributes `label` (string) and `props` (map).
  - Out-edge: `pk = V#<source>`, `sk = O#<label>#<target>`.
  - In-edge: `pk = V#<target>`, `sk = I#<label>#<source>`. Target-first, so `in()` works with or without a label.
  - `#` is not allowed in vertex ids or labels, and a label prefix ends with `#`, so `knows` never matches `knowsx`.
  - No GSI for the reverse edge. Counts are still open.
- **Value index:** base-table items, no GSI. For each property whose key the caller declares, `pk = P#<property key>#<S|I|B>#<value>`, `sk = V#<id>`, written in the same transaction as the vertex.
  - Equality only: the value is in the partition key, so range lookups (`age > 30`) need a second layout.
  - Declared by the caller: a `BTreeSet<PropertyKey>` passed to `add_vertex` and to `Traversal::v_has`, which refuses an undeclared key.
  - No backfill: a vertex added before a key was declared, or by a writer with a different declaration, is missing from the index, and a lookup cannot tell.
  - A delete must remove the index items in the vertex's transaction; index starts skip the existence read.
  - All vertices sharing one key and value sit in one partition, and an index start reads all of it.
- **Duplicate edge:** adding an edge that already exists is refused with `EdgeExists`; it is not an idempotent upsert.
- **Vertices:** a vertex has an id, a label and properties. `add_edge` requires both vertices to exist, checked in the same transaction as the edge pair.
- **Table management:** creating the table is not part of the library API; tests create their own.
- **Open:** `VertexId`, `Label` and indexed string values have no length limit yet, but DynamoDB caps the sort key (`O#<label>#<id>`) at 1,024 bytes and the partition key (`V#<id>`, `P#<key>#S#<value>`) at 2,048. Over-long keys fail in DynamoDB as a `Storage` error.
- **Traversal language:** an embedded Rust builder (`Traversal::v(ids).out(label).has(key, value)`) producing a list of steps; no text syntax yet.
  - A traversal starts from vertex ids (`Traversal::v`) or from the value index (`Traversal::v_has`). `V()` without either needs a scan; never scan.
  - Steps: `out`, `in_`, `both` (one label or `None`), `has_label`, `has` (equality), `dedup`, `limit`. Terminals: `ids`, `vertices`.
  - Bag semantics as in Gremlin: two paths to a vertex yield it twice; `both` yields a self-loop vertex twice. Unknown start ids are dropped.
  - Result order is unspecified, for traversals and for `logic::edges`. Tests sort results before comparing; `limit` keeps any `n`.
  - `repeat(body, times)` and `repeat_emit(body, times)`: the body is a `Body`, a builder with the plain steps only, so repeats cannot nest and there is no unbounded form. `repeat` returns the traversers after exactly `times` rounds (0 changes nothing); `repeat_emit` returns the bag of rounds 1..times, without the start (Gremlin's `repeat().emit().times()`). A round is a normal run of the body steps, so the cost rule holds per round (one query per distinct vertex and direction, each vertex read once per run). It stops early on an empty frontier.
  - Provisional (Claude's choice): the names `repeat` / `repeat_emit`, the bound as a second argument (not a `.times(n)` call, so a missing bound is a compile error), the body as a closure over `Body` (not a `Traversal`, so no runtime check is needed), and an empty body allowed (identity).
  - Not built: `path`, edge steps, range predicates, `order`, nested `repeat`, `until`.
- **Reads:** eventual consistency is acceptable, so GSIs and stream-maintained items are allowed on read paths.

## Architecture

- `domain`: `VertexId`, `Label`, `PropertyKey`, `Value` (string, integer or bool; no floats yet), `Vertex`, `Edge`, `Direction`. Ids, labels and keys are built only through `parse`.
- `keys`: the item key layout above, as pure functions (encode, prefix, decode).
- `logic`: graph operations (`add_vertex`, `get_vertex`, `add_edge`, `edges`). Storage comes in as closures over `Key`s; unit tests pass an in-memory map.
- `traversal`: the stage list (a plain step or a bounded repeat of plain steps), its builder and the interpreter. It runs one frontier at a time on top of `logic::edges` and `logic::get_vertex`: one query per distinct vertex and direction per hop, at most 16 storage calls in flight, and each vertex read once per run. Its unit tests count storage calls.
- `dynamodb`: the adapter (`put_vertex`, `get_vertex`, `put_edge`, `query_prefix`), the only module that names the AWS SDK. `put_edge` is one transaction: two puts plus an existence check per vertex (one for a self-loop). Callers wrap its functions in closures for `logic`; see `tests/emulator.rs`.

## Commands

```sh
cargo build
cargo test                      # all tests
cargo test <name_substring>     # tests whose path contains the substring
cargo test -- --nocapture       # show println! output
cargo clippy --all-targets -- -D warnings   # lint; must be clean
cargo fmt

emulator/start.sh               # AWS Emulator in Docker on 127.0.0.1:9297 (foreground, state in memory)
emulator/test.sh                # all tests incl. the emulator ones; extra args go to cargo test
emulator/test.sh --test emulator an_existing_edge   # one emulator test
```

The check for a step to count as "ready": `cargo test` and `cargo clippy --all-targets -- -D warnings` both pass, plus `emulator/test.sh` when `dynamodb` or `keys` changed.

### Emulator notes

- `tests/emulator.rs` holds the adapter tests. They are `#[ignore]`d under plain `cargo test` and refuse any endpoint other than `https://127.0.0.1:`.
- The emulator is AWS Emulator (github.com/aws/aws-emulator), built from `emulator/Dockerfile`; AWS publishes no image. `start.sh` turns its telemetry off.
- The Rust SDK ignores `AWS_CA_BUNDLE`, so the test client builds its trust store from the emulator's `ca.pem`.
- A table is `CREATING` right after `CreateTable`; wait for it (`create_table` does).
- Each test creates its own table, since all tests share one emulator.

## Tests are the spec

- Write valid tests first: each asserts the intended behaviour, not whatever the code happens to do.
- When a test fails, fix the code, never the test. Change a test only when it is plainly wrong (wrong expectation, typo, impossible setup), and say why in the commit message.
- Business rules (index contents, traversal semantics) get Given/When/Then-style tests.
- Core logic is tested without DynamoDB: inject storage operations as closures and pass in-memory ones in tests.

## Code style

Follow the `writing-rust` skill:
- Domain types are enums and newtypes, not strings or `Option`/bool soup.
- The query and index logic stays pure. DynamoDB access is passed in as `async` closure parameters; only the adapter layer depends on `aws-sdk-dynamodb`.
- Domain errors are `thiserror` enums; `anyhow` only at the outer edge.
- Run independent DynamoDB calls concurrently (`tokio::try_join!`, `try_join_all`).
