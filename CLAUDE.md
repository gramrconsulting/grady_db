# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Purpose

`graph_ddb` is a Rust library experimenting with a graph database built on top of DynamoDB.
The model is Datomic on DynamoDB: Datomic stores its indices in DynamoDB tables and answers Datalog over them.
Here, the indices are DynamoDB tables too, but the query language is graph-oriented, Gremlin-like (traversals such as `g.V().has(..).out(..)`), not Datalog.

Research and open questions: `reports/Graph index design on DynamoDB.md` (notes in `research_notes/`).

## Design decisions

Record decisions here as they are made. Index layout, key design and the query language surface are still open.

- **Deployment:** the library must work from both short-lived callers (Lambda, no warm cache) and long-lived processes. Nothing may depend on a warm cache or a background process.
- **No transactor:** no single serial writer as in Datomic. Writers are independent and use DynamoDB's own conditional writes and transactions where atomicity is needed.
- **Edge identity:** no parallel edges. An edge is identified by (source, label, target); there is no separate edge id.
- **Index layout (candidate B in the report):** each edge is two base-table items, always written in one DynamoDB transaction.
  - Out-edge: partition = source vertex, sort key = label + target.
  - In-edge: partition = target vertex, sort key = label + source. Target-first, so `in()` works with or without a label.
  - No GSI for the reverse edge. Value indexes and counts are declared, not automatic; their layout is still open.
- **Reads:** eventual consistency is acceptable, so GSIs and stream-maintained items are allowed on read paths.

## Commands

```sh
cargo build
cargo test                      # all tests
cargo test <name_substring>     # tests whose path contains the substring
cargo test -- --nocapture       # show println! output
cargo clippy -- -D warnings     # lint; must be clean
cargo fmt
```

The check for a step to count as "ready": `cargo test` and `cargo clippy -- -D warnings` both pass.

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
