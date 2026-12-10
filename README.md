# grady_db

A Rust library that stores a property graph (vertices and edges with labels and properties) in one DynamoDB table and queries it with Gremlin-style traversals. Every operation costs a known number of DynamoDB requests; nothing scans. Experimental, not yet used in production.

## What it can and cannot do

| You can | You cannot |
|---|---|
| Store vertices and edges with labels and properties (bool, integer, float, string, list, map) | Have two edges with the same source, label and target, or give an edge an id |
| Update and delete safely under concurrency: a stale write fails as `Conflict` and writes nothing | Write a vertex with more than 99 index items in one go: it is refused (`TransactionTooLarge`, DynamoDB's 100-item transaction). With `Writes::Split` it is written in several steps instead; one that stops part way returns `WriteIncomplete`, fixed by `reindex_vertex` |
| Start a traversal from ids or from a declared property index (exact value or range) | Scan all vertices (`V()`) or edges (`E()`), or look up an undeclared property or an edge property |
| Hop, filter, `union`, bounded `repeat`, `order`, `limit`, `dedup`, paths, counts, group counts ([Gremlin mapping](docs/gremlin.md)) | Write query text; repeat without a bound; sum, mean, max; `choose`, `coalesce`, `select`, side effects |
| Declare hierarchies (trees): ancestors in one read, a subtree or the children in one query, move a subtree | Move a subtree atomically (it is one write per vertex; call again if it stops), or read a tree strongly consistent |
| Spread a popular indexed value over several partitions (`Indexes::sharded`) | Change the shard count without naming the old one (`.was`) on every writer from that moment, and reindexing; or spread a big subtree or one parent's children |
| Run against DynamoDB, in memory, or your own storage closures | Have a newly declared index or tree cover existing data by itself: run `reindex_vertex` per vertex and `reindex_tree` per root ([how](docs/guide.md#backfill-after-a-declaration-change)) |
| Share one handle between tasks (`Arc<Graph>`) | Expect it to suit write-heavy graphs: a write to a vertex in a tree is stored five times |

## Getting started

```toml
[dependencies]
grady_db = { git = "https://github.com/gramrconsulting/grady_db" }
aws-config = "1"
aws-sdk-dynamodb = "1"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

Create the table yourself, with string keys `pk` and `sk`:

```sh
aws dynamodb create-table --table-name graph \
  --attribute-definitions AttributeName=pk,AttributeType=S AttributeName=sk,AttributeType=S \
  --key-schema AttributeName=pk,KeyType=HASH AttributeName=sk,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST
```

If you declare trees, create it with three GSIs instead (all keys strings, every attribute projected):

```sh
aws dynamodb create-table --table-name graph \
  --attribute-definitions AttributeName=pk,AttributeType=S AttributeName=sk,AttributeType=S \
    AttributeName=sbtr,AttributeType=S AttributeName=lblx,AttributeType=S \
    AttributeName=prnt,AttributeType=S AttributeName=chld,AttributeType=S AttributeName=tpth,AttributeType=S \
  --key-schema AttributeName=pk,KeyType=HASH AttributeName=sk,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST \
  --global-secondary-indexes '[
    {"IndexName":"subtree","KeySchema":[{"AttributeName":"sbtr","KeyType":"HASH"},{"AttributeName":"tpth","KeyType":"RANGE"}],
     "Projection":{"ProjectionType":"ALL"}},
    {"IndexName":"labels","KeySchema":[{"AttributeName":"lblx","KeyType":"HASH"},{"AttributeName":"tpth","KeyType":"RANGE"}],
     "Projection":{"ProjectionType":"ALL"}},
    {"IndexName":"children","KeySchema":[{"AttributeName":"prnt","KeyType":"HASH"},{"AttributeName":"chld","KeyType":"RANGE"}],
     "Projection":{"ProjectionType":"ALL"}}]'
```

An existing table gets them with `update-table`, one GSI per request. With CloudFormation, add one per stack update, not through a CDK hotswap deploy.

Everything goes through a graph handle `g`, which holds the storage and the declared indexes and trees:

```rust,no_run
use grady_db::domain::Value;
use grady_db::dynamodb;
use grady_db::graph::Graph;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;
    let client = aws_sdk_dynamodb::Client::new(&config);
    let g = Graph::builder().storage(dynamodb::storage(client, "graph")).build();

    g.add_vertex("alice", "person", [("name", "Alice".into())]).await?;
    g.add_vertex("bob", "person", [("name", "Bob".into())]).await?;
    g.add_edge("alice", "knows", "bob", [("since", 2019.into())]).await?;

    let names = g.v(["alice"]).out("knows").values("name").await?;
    assert_eq!(names, [Value::from("Bob")]);
    Ok(())
}
```

The same code runs in memory with `Memory::new().storage()`, for tests. To find vertices by a property, declare an index:

```rust
use grady_db::domain::{IndexKind, Indexes, PropertyKey};
use grady_db::graph::{Graph, gte};
use grady_db::memory::Memory;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (city, age) = (PropertyKey::parse("city")?, PropertyKey::parse("age")?);
    let indexes = Indexes::from([(city, IndexKind::Equality), (age, IndexKind::Range)]);
    let g = Graph::builder().storage(Memory::new().storage()).indexes(indexes).build();
    g.add_vertex("alice", "person", [("city", "Ghent".into()), ("age", 31.into())]).await?;
    g.add_vertex("bob", "person", [("city", "Ghent".into()), ("age", 12.into())]).await?;
    g.add_edge("bob", "knows", "alice", [("since", 2020.into())]).await?;

    // Gremlin: g.V().has('city', 'Ghent').has('age', gte(18)).in('knows').count()
    let n = g.v_has("city", "Ghent").has("age", gte(18)).in_("knows").count().await?;
    assert_eq!(n, 1);
    assert_eq!(g.v_has_where("age", gte(18)).count().await?, 1);
    Ok(())
}
```

## How it works, in short

- **Writes.** Each write is one conditional DynamoDB write (a transaction when it touches several items), conditioned on what it read, so a concurrent change makes it fail with `Conflict` instead of overwriting; call it again. An edge needs both vertices; a vertex with edges is deleted with `delete_vertex_cascade` (one write per edge, not atomic).
- **Value indexes.** Declare `Equality`, `Range` or `Both` per property key; writes keep the index items in step. A key declared later covers old vertices only after `reindex_vertex`, and a tree declared later only after `reindex_tree`. A popular value can be spread over n partitions with `Indexes::sharded`; every lookup then makes n queries.
- **Trees.** Declare which edges form a hierarchy. Each vertex knows its ancestors, and three GSIs index the tree by path, so subtrees and children are one query. Build top-down; `move_subtree` moves a branch.
- **Traversals.** Start from ids or an index, take steps, end with an async terminal. Results are unordered unless you `order`. See the [Gremlin mapping](docs/gremlin.md).
- **Reads** through queries are eventually consistent; the read a write is based on is strongly consistent.

## Errors

Every call returns `Result<_, GraphError>`.

- Retry: `Conflict` (another writer was first) and `Throttled` (DynamoDB capacity, back off).
- Finish: `MoveIncomplete` (call `move_subtree` again), `WriteIncomplete` (run `reindex_vertex`, then repeat the write), `ReindexIncomplete` (run `reindex_out_edges` on the vertex it names).
- Everything else is final for the same input: an invalid argument, a graph rule (`VertexMissing`, `EdgeExists`, `VertexHasEdges`, ...), or `Storage`.

## Documentation

- [docs/gremlin.md](docs/gremlin.md): common Gremlin expressions in grady_db, with explanations.
- [docs/guide.md](docs/guide.md): every operation in detail, with examples, errors, the cost model and all limits.
- [docs/traversal.md](docs/traversal.md): the traversal language reference.
- [docs/storage-layout.md](docs/storage-layout.md): item kinds, keys and what each write contains.
- [docs/design.md](docs/design.md): design decisions and their reasons.
- [docs/testing.md](docs/testing.md): emulator, test table, real DynamoDB runs, Lean proofs of the key encodings.

## Development

```sh
cargo test                                   # unit tests and the doc examples
emulator/start.sh                            # AWS Emulator in Docker on 127.0.0.1:9297
emulator/test.sh                             # every test, including the adapter tests against the emulator
emulator/test-aws.sh <profile> <region>      # the adapter tests against real DynamoDB
proofs/check.sh                              # Lean proofs of the key encodings (Charon, Aeneas, Lean)
```
