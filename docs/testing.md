# Testing

Unit tests run the pure logic and the traversal interpreter against in-memory closures and need nothing else. The adapter tests in `tests/emulator.rs` run the DynamoDB adapter against the AWS Emulator in Docker, and the same tests can run once against real DynamoDB. The hierarchy import test in `tests/hierarchy.rs` imports one company of a real snapshot into the emulator and checks traversal answers against the source system's own access patterns. The emulator and hierarchy tests are `#[ignore]`d under plain `cargo test` and run through `emulator/test.sh`.

## Commands

```sh
cargo test                                    # unit tests and doc examples; emulator tests are ignored
cargo test <name_substring>                   # one test or a group
emulator/start.sh                             # AWS Emulator on 127.0.0.1:9297 (foreground, state in memory)
emulator/test.sh                              # every test, including the emulator and hierarchy ones
emulator/test.sh --test emulator an_existing_edge   # one emulator test
emulator/test-aws.sh <profile> <region>       # the adapter tests against real DynamoDB
emulator/export-hierarchy.sh <profile> <region>     # read-only export of the hierarchy snapshot
emulator/test.sh --test hierarchy             # the hierarchy import test
RUST_TEST_NOCAPTURE=1 emulator/test.sh --test hierarchy   # also prints the cost rows
proofs/check.sh                               # the Lean proofs of src/proved.rs
proofs/check.sh --write                       # the same after changing src/proved.rs
```

`emulator/test.sh` passes its arguments to `cargo test` and adds `-- --include-ignored` itself, so `--nocapture` cannot be passed through it; use `RUST_TEST_NOCAPTURE=1`.

## Unit tests

- Storage is a closure, so unit tests pass in-memory closures over a map. No mocks, no traits.
- The fakes enforce the same conditions as the adapter (existence, revisions and creation stamps as read, degrees, tree guards and labels as read), so refusals are tested in pure code.
- Tests about cost count storage calls in the fake: queries per hop, vertices read, batch sizes. The fake refuses an empty batch, a batch over 100 keys and a duplicate key.
- Result order is unspecified, so tests sort before comparing, except after `order`.

## Proofs

`src/proved.rs` holds the byte and integer work behind the keys; `proofs/` proves it in Lean 4. `proofs/check.sh` translates the file with Charon (0.1.338, `--preset=aeneas`) and Aeneas (0a8562f) into `proofs/GradyProved.lean`, fails if that differs from the committed translation (`--write` rewrites it), fails on `sorry`, `admit`, `axiom`, `native_decide` or `bv_decide` in the proofs, then runs `lake build`. `Proofs/Axioms.lean` makes the build fail if a headline theorem rests on more than Lean's standard axioms. The first run fetches Mathlib's build cache (a few GB under `proofs/.lake`).

Proved of the Rust code as Aeneas translates it (`f x ⦃ r => P r ⦄`: returns, without panic or overflow, an `r` with `P r`):

| Function | Theorem | Key it guards |
|---|---|---|
| `shard` | `shard_spec`: with at least one shard, the result is below the count | sharded index partition |
| `float_order` | `float_order_lt_of_lt`, `float_order_le_of_lt`, `float_order_injective`: strictly monotone in the sign-and-magnitude order of the bits, and injective | range index sort key |
| `escape`, `unescape` | `escape_unescape`: escape writes no `#` and unescape gives the id back (ids under a third of `usize`); `escModel_injective` | every key holding an id |
| `component` | `component_spec` (equals the model for every u64), `component_lex` (components sort as their ordinals, with anything appended: a subtree sorts whole before its later siblings'), `component_unique` (a component followed by anything splits one way only) | tree path |

Trusted, not proved: that Charon and Aeneas translate faithfully, Aeneas's Lean models of slices, `Vec` and machine integers, and the Lean kernel. Not proved: the Rust around the kernel (`String` conversions, `format!`, the integer-to-float rounding in `keys::ordered`, which Aeneas cannot translate) and that IEEE 754 order is the sign-and-magnitude order of the bits (a property of the format, stated in `signMag`'s doc).

## The emulator

- The emulator is AWS Emulator (github.com/aws/aws-emulator), built from `emulator/Dockerfile`; AWS publishes no image. `emulator/start.sh` builds it on first use, turns telemetry off and runs the container `grady-db-emulator-9297` on `127.0.0.1:9297` with a 2 GB memory limit.
- Start it in the background with `setsid emulator/start.sh >/dev/null 2>&1 &` and wait for `~/.aws/emulator/9297/ca.pem`.
- `emulator/test.sh` unsets real credentials, points `AWS_ENDPOINT_URL` at the emulator and uses the emulator's own credentials and CA bundle.
- The test client (`tests/common/mod.rs`, `emulator_client`) refuses any endpoint other than `https://127.0.0.1:`.
- The Rust SDK ignores `AWS_CA_BUNDLE`, so the test client builds its trust store from the emulator's `ca.pem`.

## The shared test table and namespaces

- All adapter tests share one table, `grady-db-test` (`TABLE` in `tests/common/mod.rs`): string `pk` and `sk`, on demand, with the three GSIs the declared trees share (`subtree`, `labels`, `children`).
- `emulator/test.sh` deletes that table in the emulator before each run and waits until it is gone.
- Each test starts with `shared_table(name)`. It creates the table if missing (`ResourceInUseException` counts as success, since tests start in parallel), waits until the table is active (`ensure_table`) and sets the test's namespace. No test deletes the table.
- A table is `CREATING` right after `CreateTable`; `ensure_table` waits for it.
- Isolation: the namespace `<test name>-<nanoseconds>` is a thread-local (each test runs on its own thread). It prefixes every vertex id (`v`) and property key (`key`), so vertex, edge, value-index and range-index partitions differ between tests and runs. A test that spawns tasks on a multi-threaded runtime builds its ids on the test's thread before spawning.
  - Raw keys written or queried with the SDK, and expected values, must go through `v` and `key` too. A missed spot shows only as rare cross-test interference.
  - Labels need no namespace: they appear only in edge sort keys under a namespaced `V#<id>` partition and in the vertex's `lbl` attribute.
- The namespace makes ids longer. `edges_beyond_one_query_page_are_all_read` pads targets to 950 characters to stay under the 1,024-byte sort key; `a_range_beyond_one_query_page_is_all_read` is at 1,023 bytes, so a longer test name there needs shorter padding.
- `a_batch_read_over_16_mb_returns_every_vertex` exercises the BatchGetItem retry for real: the emulator implements the 16 MB response limit and returns 50 vertices of 390 KB as 43 plus 7 in `UnprocessedKeys`.
- Provisional (Claude's choice): the table name constant `TABLE`, the helper names `shared_table`, `ensure_table`, `ns`, `key`, the thread-local rather than a context value, namespacing every property key (also non-indexed and edge ones), and the `-` separator.

## Scale runs

`examples/scale.rs` loads one seeded tree (skewed tenants, a 90-deep chain, a parent holding 5% of the vertices) as a declared tree and prints requests and capacity units per load and read; every answer is checked against the tree in memory. It refuses any endpoint but a local one.

- The AWS Emulator holds at most 1,000,000 items and 1 GiB a table (2 GiB in all), with no option to raise it: the closure layout (gone since every tree is indexed by path) filled that at about 95,000 vertices.
- DynamoDB Local (`amazon/dynamodb-local`, `-inMemory`) has no such limit and its read units equal the emulator's, but it misreports the write units of transactions; the example computes table write units from the requests there. Its on-disk mode is far too slow for a load.
- A counting scan is billed per item in the emulator, not per 4 KB, so it gives no byte size.

## Real DynamoDB

- `path_tree_steps_read_the_indexes_in_dynamodb` reads GSIs right after writing; its first reads wait for the index (`assert_eventually`), the later ones do not, so on real DynamoDB it can fail on index lag.

- `emulator/test-aws.sh <profile> <region>` runs `tests/emulator.rs` against real DynamoDB. It sets `GRADY_DB_REAL_AWS=1`, the only way the tests leave the emulator, creates the on-demand table `grady-db-test` and deletes it afterwards. It costs a little money.
- Run it before relying on behaviour the emulator might not share. All adapter tests passed on real DynamoDB on 2026-12-04.
- Consistency: the emulator reads every write; real DynamoDB's eventually consistent reads may lag. The adapter tests read with `Read::Strong`; the graph handle tests, whose queries read eventually, assert with `assert_eventually`. The hierarchy test runs only on the emulator.
- Apart from this script and the read-only export below, nothing touches real AWS.

## The hierarchy import test

- `tests/hierarchy.rs` imports one company of a snapshot of the GramrEMS `hierarchy` table into the emulator and checks traversals against the answers the current single-table design gives. Findings: [Hierarchy import findings](../reports/Hierarchy%20import%20findings.md). Source layout: [hierarchy adjacency list baseline](../research_notes/Graph%20index%20design%20on%20DynamoDB/hierarchy_adjacency_list_baseline.md).
- The snapshot comes from `emulator/export-hierarchy.sh <profile> <region>`: one read-only Scan into `data/hierarchy/table.json`. The source table is never written.
- `HIERARCHY_COMPANY=<n>` picks company `HN2#<n>` (default 3, the richest formula set).
- The import runs once per test-binary run (`OnceLock`, on a thread with its own runtime, since each test's runtime ends with it). It uses only `add_vertex` and `add_edge`, under one namespace per run (`hierarchy-<nanos>`) on every vertex id and property key. Each test makes its own client.
- It declares two trees (`trees()`): `nodes` (labels with prefix `has_` except `has_formula`, parent at the source, sensors included) and `meters` (`sub_meter_of`, parent at the target). Only leaves attach, so edges go in wave by wave by their child's depth (`depths`). The import prints its storage calls, transaction operations and items written per source item, with the trees declared (membership items counted apart) and without.
- Expected answers come from the snapshot through the source design's access patterns, or brute force where it has no index. The import walks the source's edge rows instead, so the two share only id translation.
- Subjects are picked by structure at run time (`most`), never by name. A test whose subject needs data a company lacks prints a note and stops.

### Import details

- Subjects are known to exist, so queries start with `v_unchecked`. Tree questions use the tree steps: ancestors = `ancestors(nodes)`; the path to the company = `ancestors` with `level >=` the company's, `order` by level descending; a subtree = `descendants(nodes, None).not(has_label(sensor))` (node labels vary, so the sensor filter reads the vertices: 2 calls); sensors under a node = `descendants(nodes, Some(sensor))`; sub-meters = `descendants(meters, None)`; grants on the path = `union(self, ancestors)` or `ancestors`, then `in_e`/`in_` of the access labels; a sensor's node = `nearest(nodes, not(has_label(sensor)))`. Children stay the hop `out(Labels::prefix(has_).except([has_sensor, has_formula]))`; the whole-company walk is `Repeat::emit_first(50).visit_once()`.
- Mapping: node row -> vertex labelled with its `label` (or `node`), properties every attribute as it is (lists and maps whole, `metadata` a map), and `level` from the id; tree edge -> `has_<type>` with `name`; `has_sensor` with `slot`; active sensor row -> `sensor`; formula -> `formula` vertex (all its attributes, `terms` included), `has_formula` and one `references` per term; `sub_meter_of` attribute -> edge when the main meter is in the company; the ancestor chain (root and HN1 parent) -> node vertices plus the one tree edge per ancestor leading to the company, found by walking the parents' edge rows up; users with an access edge onto a company node or an ancestor -> `user` plus the access edge, since a grant on an ancestor applies to everything below it. The user tests count such inherited grants (expected answers from the node or sensor path up to the root). Layout attributes (`pk`, `sk`, `gsi1pk`, `gsi1sk`, `type`) are left out. Source ids go in unescaped. A number is an integer when its text is integral, else a float (DynamoDB keeps no type: `quantity` imports as a mix). A null map entry is left out (there is no null value; 31 in the snapshot). `imported_vertices_carry_their_source_attributes` reads every imported vertex back and compares each property with its source attribute.
- Provisional (Claude's choice): the formula vertex id is `<node>#formula#<energy>#<purpose>`; integral numbers as integers; null map entries left out; `references` edges carry no coefficient (the coefficients are in the formula's `terms`); `blocked` does not count as reaching a sensor; the env var `HIERARCHY_COMPANY` and default company 3 (richest formula set); importing only the tree edge down the company's path from each ancestor (not its siblings); "users per access kind" as one emit-first walk up and one `in_e` over every access label, split by edge label; aws-smithy-json and aws-smithy-types (already in the tree) as dev-dependencies to parse the snapshot; edge writes retried on `Conflict` with 16 writes in flight; cost rows printed per test (`cost | query | calls | items | current design`) rather than one table.
- Later queries: the count check uses `group_count_by_label`; "first 3 sensors" uses `values`; "3 nodes with the most sensors" is `group_count` over the company's sensor descendants moved to their `nearest` non-sensor, plus a sort (expected: sensors grouped by the segment before them on their path); "an inner node with its subtree" is a union of the node and its descendants; `effective_permissions_match_the_nearest_grant_rule` checks every imported user against every company node with the `nearest` form, no client-side choice (expected: `effective_access`, off the path and the reverse user-edge keys), telling users apart by `name` and skipping a user whose name another imported user shares. The cost rows count tree index queries with index starts. The queries run through a graph handle per counted query (`graph(client, &calls)`), whose read closures wrap `dynamodb::storage`'s to count calls.

### Privacy rule

- The snapshot is real customer data (names, e-mail addresses). `/data/` is git-ignored and must never be committed.
- No real names, addresses or ids other than the company number may appear in code, test names, reports or docs.
- The only real-AWS access allowed for it is the export script's read-only Scan.

## Lessons learned

- **Throttling.** Real DynamoDB throttles a new on-demand table (`TableWriteKeyRangeThroughputExceeded`): with 38 tests writing in parallel even a test's third edge write was refused. The adapter reports capacity refusals as `StoreError::Throttled` / `GraphError::Throttled` after the SDK's own retries, so the test write helpers retry them as a caller would (`unthrottled`; `retrying` also retries `Conflict`), and `write_all` resends a throttled batch and unprocessed items. The intermittent failure of `an_attach_of_100_operations_is_written` (deleted with the closure index) was `Throttled` from an attach's TransactWriteItems. A closure tree made each ancestor's closure partition write-hot: 1,200 attaches under one hub throttled on a new real table.
- **Emulator store fills up.** The emulator keeps every table in memory, at most 1 GB per table. A write failing with "in-process item store is full" was the shared table growing over runs; `emulator/test.sh` now drops it first. If it happens anyway, restart the emulator: `docker stop grady-db-emulator-9297`, then `setsid emulator/start.sh >/dev/null 2>&1 &`.
- **Unprocessed keys.** BatchGetItem may leave keys unprocessed (throttling, a response over 16 MB). The adapter requests them again, at most 5 requests with waits of 50 ms doubling; keys still left are `Throttled` (retryable): a strongly consistent read of 19.5 MB outran a new real table's read capacity that way.
- **Namespace slips.** A raw key or expected value that skips `v`/`key` passes alone and fails rarely in parallel runs. Breaking the namespace makes most tests fail, so the isolation is not incidental.
- **Debug info is off.** With it the unit test binary grew to 2.3 GB, and one change pushed its debug sections past the linker's 4 GB limit (`relocation R_X86_64_32 out of range`). `[profile.dev] debug = false` keeps it at about 230 MB; for one build with debug info: `CARGO_PROFILE_DEV_DEBUG=true cargo test`.
