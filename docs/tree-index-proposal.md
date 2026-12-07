# Tree index by path: why, and what was measured

Status: built, then extended: every declared tree is indexed by path and closure trees are gone (2026-12-06). The decision is recorded in `docs/design.md`, the layout in `docs/storage-layout.md`. The harness is `examples/scale.rs`; the measurements below are of the library, except the 1,000,000-vertex run, which is of the earlier two-index prototype.

## Summary

- Today a declared tree is indexed by closure items: one key-only item per (ancestor, descendant) pair.
- The path index puts an ordinal path on the vertex item, exposed through three GSIs that also project the label and the properties.
- On a 100,000-vertex tree, loading costs half the write units (12.0 against 23.9 a vertex) and stores 600,000 entries against 1,045,617 (table items plus index entries).
- Reading a subtree with its properties costs 4 to 35 times fewer read units. That gain comes from the properties arriving with the query, not from the path: it is about 4 KB divided by the size of a projected vertex (35 times at 100 bytes, 4 times at 1 KB), and closure items carrying copies of the properties would get it too. What the path itself buys is the write units and the item count.
- A property write costs more: 5 write units against 2, as it rewrites the three index entries.
- Latency, throttling, hot partitions and index lag cannot be measured locally and are open.

## The two layouts

| | Closure (built) | Ordinal path (proposed) |
|---|---|---|
| Index entries | one item per ancestor of each vertex, in `T#<tree>#<ancestor>` | none in the table; three GSI entries per vertex |
| Descendants | closure query (keys), then `BatchGetItem` of the vertices, 100 a call | one range query on the subtree GSI; label and properties come with it |
| Children | edge query, then `BatchGetItem` | one query on the children GSI |
| Ancestors | `up#<tree>` on the vertex | the same |
| Consistency of tree reads | strong possible | eventual only |

### Ordinal path

- Each parent keeps a counter `nxt`, the ordinal of its next child, never reused. It moves in the attach transaction under the condition that it is as read. (Since 2026-12-06 a component is the parent's count, taken by an atomic `ADD nxt#<tree> 1` before the attach with no condition on it; ULID components came in between. The measurements below predate both. See [design.md](design.md).)
- A path is one component per level: the child's ordinal in base 36, led by its digit count (`0` is `10`, `36` is `210`). No component is a prefix of another, so every descendant's path starts with its ancestor's and nothing else does.
- A component is 2 to 5 bytes for up to 1.6 million children, so the deepest tree the library allows (96 levels) stays under 500 bytes of the 1,024-byte sort key, whatever the ids are.

### The GSIs

| GSI | Partition key | Sort key | Projection |
|---|---|---|---|
| subtree | `S#<id of the ancestor at the partition depth>`, or the vertex's own id at or above that depth | the path | `label`, `props` |
| children | `K#<parent id>` | `<label>#<id>` | `label`, `props`, the path |
| labels (added when built) | the subtree partition plus the label | the path | `label`, `props` |

- The partition depth is declared with the tree (2 in the harness: one partition per grandchild of the root).
- A query from at or below that depth is one range query. From above it, the children GSI is walked down to that depth and each partition is then read whole, in parallel.
- `degree`, `kids` and `nxt` are not projected, so an edge write that only moves counters writes to no index. (Since properties became top-level attributes, the GSIs project `ALL` and such writes do reach the index; the measurements below predate that. See [storage-layout.md](storage-layout.md).)

## Measurements

### Method

- One seeded tree for both layouts: tenants of skewed size under a root, one chain 90 deep, one parent holding 5% of all vertices, three labels by depth, three small properties.
- Both layouts run through the library. (The first runs used a raw-SDK prototype of the path layout with two indexes; only the 1,000,000-vertex run below is still of that prototype.)
- Every answer is compared with the set computed from the tree in memory; all agree in both layouts.
- Units come from `ReturnConsumedCapacity`. Two local stores were used and checked against hand-computed cases:

| Store | Limit | Read units | Write units |
|---|---|---|---|
| AWS Emulator | 1,000,000 items and 1 GiB a table | as DynamoDB documents | as DynamoDB documents |
| DynamoDB Local (in memory) | none met | equal to the AWS Emulator on the 10,000-vertex run | wrong for transactions, so table units are computed from the requests (1 per item, 2 in a transaction); that reproduces the AWS Emulator's closure total to 0.01% |

- The stores disagree on index writes from a transaction: the AWS Emulator bills 1 unit per index entry, DynamoDB Local 2. The figures below are the AWS Emulator's; real DynamoDB has to settle it.
- Wall-clock times are the local store's and are left out.

### Load, 100,000 vertices

| | Closure | Path-indexed |
|---|---|---|
| Requests | 299,998 | 299,998 |
| Write units | 2,391,230 (23.9 a vertex) | 1,200,093 (12.0 a vertex) |
| Read units | 199,998 | 199,998 |
| Table items | 1,045,617 (counted) | 299,998 (three a vertex, as counted at 10,000) |
| Index entries | 0 | 299,997 (three a vertex, as counted at 10,000) |
| Conflicts retried | 0 | 0 |

- The closure cost follows the depth: 1 unit for the vertex and 2 for each of 4 + depth operations of the attach. The path cost does not depend on depth: 1 for the vertex, 8 for the attach, 3 for the index entries.
- No conflicts because the harness attaches the children of one parent one after another; both layouts update the parent on every attach.
- The closure figures are from DynamoDB Local (the AWS Emulator cannot hold that table), the path figures from the AWS Emulator.

### Reads, 100,000 vertices (read units, requests)

| Read | Items | Closure | Path-indexed |
|---|---|---|---|
| Descendants of the root | 99,999 | 50,453 units, 1,004 requests | 1,443 units, 121 requests |
| Descendants of the root, one label | 31,242 | 15,763 units, 315 requests | 501 units, 120 requests |
| Descendants of the largest tenant | 30,037 | 15,155 units, 303 requests | 431 units, 17 requests |
| The same, one label | 9,702 | 4,895 units, 99 requests | 149 units, 16 requests |
| Descendants of a vertex at depth 4 | 737 | 372 units, 9 requests | 11 units, 2 requests |
| The same, one label | 224 | 114 units, 4 requests | 4 units, 2 requests |
| Descendants of the parent with 5,000 children | 5,000 | 2,523 units, 51 requests | 66 units, 2 requests |
| The same, a label none of them has | 0 | 0 units, 1 request | 1 unit, 2 requests |
| Children of that parent | 5,000 | 2,525 units, 51 requests | 74 units, 1 request |
| Children of the root | 10 | 5.5 units, 2 requests | 0.5 units, 1 request |
| Descendants of the top of the 90-deep chain | 89 | 45 units, 2 requests | 3 units, 2 requests |
| Rename a vertex (write) | 1 | 2 write units | 5 write units |

- The closure layout pays 0.5 read units per vertex, because a batch read bills each item rounded up to 4 KB. The path layout pays for the bytes read.
- A label read goes through the label index, so it pays for the matches only. One of the 2 requests of a path read is the start vertex's own read, for its path.
- From above the partition depth the path layout needs one request per partition: 121 for the root here.
- `props` is projected whole into the three indexes, so every property write costs 3 more write units. (Now every attribute is projected, so an edge write moving a counter on an attached vertex costs 3 more too.)

### The same at about 1 KB of properties per vertex (10,000 vertices, AWS Emulator)

| | Closure | Path-indexed |
|---|---|---|
| Load: write units | 277,000 (27.7 a vertex) | 166,889 (16.7 a vertex) |
| Descendants of the root (9,999) | 5,045 units, 101 requests | 1,253 units, 42 requests |
| Descendants of the largest tenant (5,514) | 2,782 units, 57 requests | 690 units, 20 requests |
| Descendants of a vertex at depth 4 (623) | 315 units, 8 requests | 78 units, 2 requests |
| Children of the parent with 500 children | 253 units, 6 requests | 63 units, 1 request |
| Rename a vertex | 4 write units | 8 write units |

- The read ratio is 4, against 35 with the 100-byte vertices of the other runs.

### The two-index prototype at 1,000,000 vertices

Only the path layout was loaded at this size: the closure layout would be about 10.5 million items, beyond the AWS Emulator's limit and a multi-hour load in DynamoDB Local. Its figures in the last column are extrapolated from the 10,000 and 100,000 runs, where its units per vertex are constant (23.7 and 23.9 write units, 0.5 read units per vertex read).

| | Ordinal path, measured | Closure, extrapolated |
|---|---|---|
| Load: requests | 2,999,998 | 3,000,000 |
| Load: write units | 13.0 million as DynamoDB Local bills the index writes; 11.0 million derived with the AWS Emulator's rule | about 24 million |
| Table items | 2,999,998 | about 10.5 million |
| Descendants of the root (999,999) | 12,807 read units, 1,198 requests | about 505,000 read units, about 10,040 requests |
| Descendants of the largest tenant (94,446) | 1,190 units, 38 requests | about 47,700 units, about 950 requests |
| Descendants of the parent with 50,000 children | 575 units, 10 requests | about 25,200 units, about 505 requests |
| The same, a label none of them has | 574 units, 2 requests | 0 units, 1 request |
| Children of that parent (50,000) | 728 units, 9 requests | about 25,200 units, about 505 requests |
| Descendants of a vertex at depth 4 (5,112) | 66 units, 3 requests | about 2,580 units, about 53 requests |
| Children of the root (100) | 1.5 units, 1 request | 51 units, 2 requests |

- All answers equal the sets computed from the tree. No conflicts in the load.
- A subtree of 50,000 vertices is 9 pages of 1 MB, read one after another; the root's 1,198 requests are its partitions read in parallel.

### Membership items, 10,000 vertices (2026-12-06, AWS Emulator)

The same seeded tree with its chain cut to 30 levels, as a ULID path holds about 37 levels (the 90-deep chain no longer loads: `PathTooLong`). All three layouts run through the library at their commits.

| | Closure | Path on the vertex items | Membership items (built) |
|---|---|---|---|
| Load: write units a vertex | 23.1 | 15.0 | 14.0 |
| Descendants of the root (9,999) | 5,045 units, 101 requests | 561 units, 40 requests | 421 units, 40 requests |
| Descendants of the largest tenant (5,488) | 2,769 units, 56 requests | 320.5 units, 19 requests | 240 units, 19 requests |
| Children of the parent with 500 children | 252 units, 6 requests | 18 units, 1 request | 14 units, 1 request |
| Rename a vertex at depth 9 | 1 write unit | 4 write units | 7 write units |

- Reads cost less than with the path on the vertex items, as a membership item holds no counters or bookkeeping; a property write costs more, as it is a transaction of the vertex and its membership item plus three index entries.

## What the local runs cannot show

- Latency: a local store answers in microseconds whatever the layout. Fewer requests and fewer bytes should mean lower latency, but that is reasoned, not measured.
- Throttling and hot partitions: a parent's item takes a write for every child in both layouts; the closure layout also writes into every ancestor's partition, the root's included.
- The partition depth: how large a subtree partition may get before it throttles, and whether DynamoDB splits it, is not observable locally.
- Index lag: GSIs are eventually consistent; the local stores update them at once.
- What a transaction's index writes cost (2 or 4 units per attach).

## Trade-offs

- Tree reads through a GSI cannot be strongly consistent. Writes keep reading the table strongly, so their guards are unchanged.
- A vertex needs one pair of key attributes per declared tree, so one GSI pair per tree (20 GSIs a table by default). (Solved since 2026-12-06: one membership item per vertex and tree, on three shared GSIs whose key values name the tree.)
- The caller's table must have the GSIs; without a path tree the library needs only `pk` and `sk`.
- Moving a subtree stays out: every descendant's path changes. It is one write per descendant, where the closure needs one per (ancestor, descendant) pair.
- By-label reads go through a third index, which costs one more index write per attach and per property write.
- Concurrent attaches under one parent: the `nxt = <read>` condition fails every concurrent sibling attach, where the closure layout has no such condition on the parent. The harness attaches siblings one after another, so neither layout shows a conflict. The fix is to take the ordinal first with an atomic counter update (one more request; gaps in the ordinals are harmless). (Built 2026-12-06: `nxt#<tree>`, see [design.md](design.md).)

## Alternatives considered

| Alternative | Verdict | Why |
|---|---|---|
| Closure items carrying copies of declared properties | Viable, not measured | The same read gain with strong consistency and no GSI; a change to a covered property rewrites one closure item per ancestor in its transaction, and the write units and item count of the closure stay. |
| Full ids in the path instead of ordinals | Rejected | Depth times id length can pass the 1,024-byte sort key, since ids are any text. |
| One partition per root for the subtree GSI | Rejected | Every tenant in one partition. DynamoDB can split one partition key's items by sort key when the table has no LSI (developer guide, "Burst and adaptive capacity"; AWS Database Blog, "Scaling DynamoDB: how partitions, hot keys, and split for heat impact performance"), but when and how is an implementation detail, so the design does not rely on it. |
| LSI | Rejected | It caps one partition key's items at 10 GB, stops DynamoDB splitting them, must exist at table creation, and cannot return vertex properties from a closure or edge partition. |
| Separate tables per index, as Datomic's sort orders | No gain | DynamoDB places items by the hash of the partition key, so key prefixes in one table behave like separate tables; the item families already are those sort orders. |
| Datomic-style packed, immutable segments | Rejected for the core | Cheap reads, but they need a single writer or a background indexer and a warm cache, which the settled decisions rule out. |
| Reachability labels for general graphs (2-hop, GRAIL) | Later, opt-in | Constant-time reachability, costly to maintain under writes; fits a mostly static graph rebuilt in batch. |
| Vector index | Only as a start step | Nearest-neighbour search is approximate and billed per GB searched; tree and reachability questions need exact answers. |

## Open questions

Decided on 2026-12-05: every read through the indexes is eventually consistent; label reads get a third index; the partition depth is declared with the index. Still open:

1. What to do when a tree's shape outgrows its partition depth: changing it rewrites every vertex's keys.
2. One measured run on real DynamoDB for latency, the transaction index cost, index lag and a hot parent, sized from a small sample first.
3. Resolved 2026-12-06: closure trees were removed (every tree is indexed by path, see design.md); the real-DynamoDB run is still open.
