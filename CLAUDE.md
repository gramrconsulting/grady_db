# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Purpose

`grady_db` is an experimental Rust library: a property graph stored in one DynamoDB table (string keys `pk`, `sk`; properties as top-level attributes, grady's own attributes under short reserved names; three GSIs only if trees are declared), queried with a Gremlin-like traversal builder through a graph handle `g`. Indexes are plain items (Datomic on DynamoDB, but graph-shaped instead of Datalog). Writers are independent and use conditional writes and transactions; nothing depends on a warm cache.

## Commands

```sh
cargo build
cargo test                                  # unit tests and doc examples (emulator tests are ignored)
cargo test <name_substring>                 # one test or a group
cargo test --doc                            # only the examples in README, docs/guide.md, docs/gremlin.md
cargo clippy --all-targets -- -D warnings   # lint; must be clean
cargo fmt                                   # format; cargo fmt --check must pass
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps   # docs must build without warnings

emulator/start.sh                           # AWS Emulator in Docker on 127.0.0.1:9297 (foreground)
setsid emulator/start.sh >/dev/null 2>&1 &  # same, in the background; wait for ~/.aws/emulator/9297/ca.pem
emulator/test.sh                            # drops the shared emulator table, then every test incl. emulator ones
emulator/test.sh --test emulator <name>     # one emulator test
emulator/test.sh --test hierarchy           # hierarchy import test; RUST_TEST_NOCAPTURE=1 in front prints costs
emulator/test-aws.sh <profile> <region>     # adapter tests against real DynamoDB (only with the user's go-ahead)
emulator/export-hierarchy.sh <profile> <region>   # read-only Scan of the hierarchy table into data/
proofs/check.sh                             # Lean proofs of src/proved.rs (charon, aeneas, elan; first run fetches Mathlib)
proofs/check.sh --write                     # same, after changing src/proved.rs: rewrites the translation first
```

## Ready

A step is ready when all of these pass (use `set -o pipefail` when piping):

```sh
cargo fmt --check ; cargo test ; cargo clippy --all-targets -- -D warnings ; emulator/test.sh
```

If `emulator/test.sh` says no emulator is running, start it in the background (above). A step that changes `src/proved.rs` also needs `proofs/check.sh --write` to pass, with the translation it rewrites committed.

## Working rules

- Tests are the spec. Write the test with the code in the same step; expected values are worked out by hand from the fixture, not copied from output. Never weaken or change a test to make code pass; change one only when the specified behaviour changes, and say why in the commit message.
- Business rules get Given/When/Then doc comments. Result order is unspecified: tests sort before comparing (except after `order`). Unit tests about cost count storage calls in the fake.
- Small steps: one commit per step on the current branch, each green; subject without "and"; never push; stage only the step's files.
- `logic` and `traversal` are pure. Storage comes in as async closure parameters (`FnOnce` if called once, `Fn` if called many times). No storage traits, no mocks: tests pass in-memory closures.
- Only `src/dynamodb.rs` names the AWS SDK. Domain values are built through `parse`. Domain errors are variants of the `thiserror` enums.
- Comments: one or two lines saying why. A deliberate limit gets `// shortcut: <the limit>, <when to upgrade>`.
- Follow the `writing-rust` skill. Run independent DynamoDB calls concurrently.
- Never commit `data/`: the hierarchy snapshot is real customer data. No real names, e-mail addresses or ids other than the company number in code, tests, reports or docs.
- Never touch real AWS except through `emulator/test-aws.sh` and the read-only `emulator/export-hierarchy.sh`. Tests refuse any endpoint other than `https://127.0.0.1:`.
- Record new design decisions in `docs/design.md` (user decisions apart from provisional ones); keep the examples in README, docs/guide.md and docs/gremlin.md (doctests, wired in `src/lib.rs`) compiling against the real API.

## Modules

- `src/domain.rs`: ids, labels, property keys, tree names, `Value`, `Vertex`, `Edge`, `Labels`, `Trees`, `Indexes`, `Shards`, `Writes`, `Predicate`, `Order`, number comparison (`numeric_cmp`).
- `src/keys.rs`: the item key layout as pure functions, escaping, and the write descriptions handed to storage closures.
- `src/proved.rs`: the byte and integer work of the keys (escaping, shard, float order, path component), translated by Charon and Aeneas and proved in `proofs/`. Only core and alloc, no strings, closures, floats or `crate::`.
- `src/logic.rs`: graph operations (`add_vertex`, `update_vertex`, `delete_vertex` and their `_split` forms, `delete_vertex_cascade`, `reindex_vertex`, `reindex_tree`, `move_subtree`, `get_vertex`, `add_edge_indexed`, `update_edge`, `remove_edge_indexed`, `edges`, `reindex_out_edges`) and the error enums.
- `src/traversal.rs`: the traversal builder and interpreter, and the terminals.
- `src/graph.rs`: the front end over `logic` and `traversal`: `Graph` (storage, indexes, trees; writes and starts), `Query` steps and async terminals, `Sub` bodies (anonymous traversals, built from the free functions in `graph::anon`), typed-state repeats, `P` predicates, plain `Arg`s, `Storage` (a struct of boxed closures).
- `src/memory.rs`: `Memory`, an in-memory `Storage` for tests and examples.
- `src/dynamodb.rs`: the adapter; `dynamodb::storage(client, table)` for the handle, or wrap its functions in closures for the core.
- `tests/emulator.rs`: adapter tests on the shared table `grady-db-test`, namespaced per test. `tests/hierarchy.rs`: the hierarchy import test. `tests/common/mod.rs`: emulator client and table.

## More

- [README.md](README.md): what the library can and cannot do, getting started, a short overview. Keep it short; details go in the guide.
- [docs/guide.md](docs/guide.md): every operation in detail, errors, cost model, limits.
- [docs/gremlin.md](docs/gremlin.md): common Gremlin expressions in grady_db.
- [docs/design.md](docs/design.md): design decisions and provisional choices.
- [docs/storage-layout.md](docs/storage-layout.md): item kinds, keys, escaping, transaction contents.
- [docs/traversal.md](docs/traversal.md): traversal semantics, steps, terminals, costs.
- [docs/tree-index-proposal.md](docs/tree-index-proposal.md): why trees are indexed by path on three GSIs, with local measurements (`examples/scale.rs`).
- [docs/testing.md](docs/testing.md): emulator, shared table and namespaces, real DynamoDB, hierarchy test, proofs, lessons learned.
- [reports/](reports/): research report and hierarchy import findings.
