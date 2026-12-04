# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Purpose

`graph_ddb` is a Rust library experimenting with a graph database built on top of DynamoDB.
The model is Datomic on DynamoDB: Datomic stores its indices in DynamoDB tables and answers Datalog over them.
Here, the indices are DynamoDB tables too, but the query language is graph-oriented, Gremlin-like (traversals such as `g.V().has(..).out(..)`), not Datalog.

Index layout, the storage key design and the query language surface are still open design decisions. Record them here once they are made.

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
