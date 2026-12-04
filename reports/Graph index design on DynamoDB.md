# Two edge copies beat six permutations

The literature gives a clear answer: no surveyed graph store, and neither Houlihan's pattern nor the existing hierarchy service, writes one sort-key combination per query shape; they all keep a small fixed set of sort orders and compute multi-hop answers at read time. This report's synthesis of what those systems keep is four pieces, and no single system keeps exactly this set: a vertex-led order for properties and out-edges (Neptune, JanusGraph, TAO, NebulaGraph, Datomic, Asami), a second copy or order that serves in-edges (JanusGraph, NebulaGraph and Datomic's ref-only VAET; opt-in in TAO and Dgraph; label-required in Neptune by default), a value index that is opt-in in JanusGraph and Datomic Pro, and separate counts (TAO, Dgraph, RDF-3X). Theory supports this split: sort orders are bounded by a small constant (three cover all eight triple patterns, two per binary edge relation are enough for worst-case-optimal joins, the latter being a derivation in the notes), while materialised paths grow exponentially (a measured 14x to 62x more entries from path length 1 to 2). Houlihan's "materialized graph" turns out to be one slide in the 2017 DAT403 deck plus an AWS docs section whose diagram filenames decode to December 2017 (an inference); it is absent from the 2018 DAT401 slides and no 2018 paper was found. Datomic Pro does not store datoms as DynamoDB items at all (Datomic Cloud keeps only the log there and its indexes in S3): it stores immutable compressed segments of 1,000 to 20,000 datoms behind a single conditionally written root, which buys cheap scans and serialisable transactions at the price of one serial writer, a background indexer, garbage collection and long-lived caching readers. For a Rust library, the strongest candidate is therefore a per-item adjacency design with both edge directions and declared value indexes, with Datomic-style or Dgraph-style packed chunks as an optional tier for read-mostly or very large adjacency lists. Everything quantitative about DynamoDB cost in this report is arithmetic from documented unit sizes; nothing was measured in any source.

Reading conventions: **Sourced** lines state what a cited source says. **Inference** lines are reasoning by the research notes or by this report and are not literature findings. Baseline citations are `path:lines` relative to `/home/sla/projects/GramrEMS` (M = `crates/model/src`, H = `crates/services/hierarchy`, K = `knowledge`).

## The hierarchy baseline avoids item explosion only because it is a tree

### What the baseline stores

- **Sourced:** One table (`pk`, `sk`), one overloaded GSI `gsi1` with projection ALL, one vector index (`H/cdk/app.go:218-247`, `H/cdk/app.go:548-582`).
- **Sourced:** A vertex is a row with `pk = sk = id`; an out-edge is a row in the source partition with `sk = <verb>#<target id>`, so "all out-edges" and "out-edges of one label" are both `begins_with` queries (`M/repository/dynamodb/codec.rs:597-601,884-890`, `node.rs:863-891`).
- **Sourced:** Only user-side edges get an inverted index: GSI partition = target, GSI sort key = reverse verb + source (`codec.rs:894-897`).
- **Sourced:** Tree edges are not inverted. The GSI is partitioned by level (`HN<d>`) and sorted by the materialised path from the root, and the parent is read from the path (`codec.rs:722-727,903-925`, `M/domain/path.rs:1-8`).
- **Sourced:** Adding a node is one `TransactWriteItems` with a counter update, the node row, the parent edge row and a parent `child_count` increment; a search row follows asynchronously from the stream (`node.rs:117-201`, `K/systems/hierarchy-search.md:113-143`).

### What it can and cannot answer

- **Sourced:** One-hop reads are a single Query or GetItem; ancestors cost no read because the path is on the node (`M/logic/access.rs:12-23`).
- **Sourced:** A subtree is one GSI Query per level, `HN2..HN9` issued concurrently (`H/src/repo_fns.rs:391-414`).
- **Sourced:** "Which formulas reference this node" has no index; delete loads the whole company and computes in memory (`M/logic/hierarchy.rs:404-413`).
- **Sourced:** No operation changes a node's path; a move "must rewrite every descendant node row and every descendant sensor's `active#` row" (`K/systems/hierarchy-search.md:238-243`).
- **Sourced:** Known strains: GSI lag worked around by re-reading by id (`H/src/repo_fns.rs:331-333`), `begins_with` over-matching `HN3#9` against `HN3#90` (`node.rs:563-564`), non-transactional subtree delete that can leave `child_count` one too high (`node.rs:813-815`), orphaned user edges and search rows (`K/domain/users-and-access.md:45-47`, `K/systems/hierarchy-search.md:232-236`).
- **Inference:** Storage per node is three base items (node, parent edge, search) and three GSI copies. There is no per-query item multiplication in the baseline.
- **Inference:** A general k-hop traversal has no support. The multi-hop answers rest on domain facts: strict tree, at most ten levels, tenant always at path segment 2. In a general graph the same design needs one query round per hop frontier.
- **Inference:** Missing for a property graph: reverse traversal for every edge type, a generic property-value index, and any multi-hop read that is not "path prefix" or "load the tenant".

### The worry, stated precisely

- **Inference:** The feared explosion is hypothetical: it would arise only if each query shape got its own key order or its own precomputed result items. Neither the baseline nor Houlihan's pattern does that.
- **Sourced:** The theory splits it into two different growth laws. Orderings: 3! = 6 for triples, with update cost on all six as the stated weakness ([Hexastore, VLDB 2008](https://www.vldb.org/pvldb/vol1/1453965.pdf)). Path materialisation: a k-path index stores one entry per (label path, source, target) for every label path up to length k ([Fletcher et al., EDBT 2016](https://openproceedings.org/2016/conf/edbt/paper-275.pdf)), and going from k=1 to k=2 grew LUBM from 1,272,936 to 17,503,776 entries and Advogato from 112,922 to 6,959,386 ([Mak, Telepath thesis](https://gfletche.win.tue.nl/Mak_thesis.pdf)).
- **Inference:** With L labels in both directions there are up to (2L)^k label sequences of length k (10, 110, 1,110 key prefixes for L=5 and k=1, 2, 3). Orderings are a constant to choose; path materialisation is the thing to ration.

## Houlihan described one slide and a docs section, not a paper

### What exists

- **Sourced:** The 2017 DAT403 deck has one graph slide, slide 60, "Adjacency lists and materialized graphs": partition the table on node ID, add edges as an adjacency list, define a default edge per node type to describe the node itself, use partitioned GSIs for large nodes (dates, places), and "Use Dynamo DB Streams/Lambda/EMR for graph query projections" listing neighbour entity state, subtree aggregations, breadth first search and node ranking ([DAT403 2017 deck](http://web.archive.org/web/20240418204715/https://www.slideshare.net/AmazonWebServices/advanced-design-patterns-for-amazon-dynamodb-dat403-reinvent-2017)).
- **Sourced:** The 2018 DAT401 abstract still promises "scalable graph processing with materialized queries", but no slide text in the 66-slide deck mentions graph, node, edge or adjacency list ([DAT401 2018 deck](http://web.archive.org/web/20220622160821/https://www.slideshare.net/AmazonWebServices/amazon-dynamodb-deep-dive-advanced-design-patterns-for-dynamodb-dat401-aws-reinvent-2018pdf)), and two independent attendee note sets have no graph section ([chrishic DAT401 notes](https://github.com/chrishic/AWS-reinvent-2018/blob/master/11_27-tues/DAT401-Amazon_DynamoDB_Deep_Dive.md)) ([scHarvey DAT401 notes](https://github.com/scHarvey/re-invent2018/blob/master/tue/dat401.md)).
- **Sourced:** The AWS developer guide page on many-to-many relationships holds an "Adjacency list design pattern" section and a "Materialized graph pattern" section ([AWS docs, current](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-adjacency-graphs.html)).
- **Sourced:** Docs diagram layout: table PK = NodeId, SK = TypeTarget (for example `PERSON|5|FRIEND`, `DATE|2|BIRTH`, `SKILL|6`), an overloaded `Data` attribute, a "GSI PK" and a "Graph Projections" attribute shown only as "..." ([docs table image](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/images/1513869910203-418.png)). GSI 1 is keyed "0-N" + `Data` ([docs GSI 1 image](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/images/1513852802235-256.png)); GSI 2 is keyed "0-N" + TypeTarget ([docs GSI 2 image](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/images/1513852905360-671.png)).
- **Sourced:** Reverse lookup comes from an index, not a second item: "create a global secondary index on the table's sort key" ([AWS docs, current](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-adjacency-graphs.html)). Houlihan's stated reason is that GSI replication is guaranteed, whereas two documents raise "What happens if I update one-half of the relationship and not the other?" ([Serverless Chats #34](https://www.serverlesschats.com/34/)).
- **Sourced:** The docs example nevertheless stores the friendship twice: `PERSON|5|FRIEND` in partition 1 and `PERSON|1|FRIEND` in partition 5 ([docs table image](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/images/1513869910203-418.png)).
- **Sourced:** The docs send real-time multi-hop work elsewhere: for "real-time multiple node aggregations of second- and third-level relationships, or complex edge traversals" they recommend Amazon Neptune ([AWS docs, original prose](https://github.com/awsdocs/amazon-dynamodb-developer-guide/blob/master/doc_source/bp-adjacency-graphs.md)).
- **Sourced:** Reference code: AWS publishes a lab for the plain adjacency list (table `PK`/`SK` plus one GSI on `SK`) ([amazon-dynamodb-labs](https://github.com/aws-samples/amazon-dynamodb-labs/tree/master/content/design-patterns/ex7adjlists)). A community library credited to the 2017 talk uses table `Node`+`Type` with GSIs `ByType` and `ByData` bucketed by a `GSIK` shard number ([guzmonne/dynamodb-graph](https://github.com/guzmonne/dynamodb-graph)).

### What "materialized" means, and what is missing

- **Inference:** "Materialized" refers to precomputed aggregates and query results stored as attribute payloads on existing node and edge items, maintained by Streams + Lambda or scheduled EMR. It does not mean extra sort-key combinations. Item count stays at nodes + edges; the price is staleness and a fixed set of materialised queries.
- **Inference:** The docs sort key is type | target | edge label, so `begins_with` selects "edges to PERSON nodes" or "edges to PERSON 5" but not "all FRIEND edges". Edge properties exist only as a string suffix of the copied `Data` value.
- **Inference:** With both GSIs projecting every item, each write costs roughly three writes (table + two GSIs); "0-N" means every GSI read repeats per shard.
- **Not found in any source:** code, item format or algorithm for the projections; what `Hash(Person.Data)` means; how N is chosen; treatment of node deletion, supernodes in the base table, variable-length paths or edge-property predicates; any quantitative statement on scale or write amplification for the graph pattern.

### The "2018 paper"

- **Not found:** any paper or whitepaper by Houlihan from 2017 to 2019.
- **Sourced:** An attendee's DAT401 notes end with "recently updated best practices for DynamoDB white paper" ([scHarvey DAT401 notes](https://github.com/scHarvey/re-invent2018/blob/master/tue/dat401.md)).
- **Inference:** "The 2018 paper" most plausibly means the developer guide best-practices section as it stood in 2018. Its four diagram filenames are epoch-millisecond values that decode to 2017-12-21, about three weeks after re:Invent 2017. Houlihan's authorship is likely but stated nowhere.

## Production graph stores keep two to four sort orders, never one per query

### The six-permutation school and why it does not transfer

- **Sourced:** Hexastore keeps spo, sop, pso, pos, osp, ops so that "All pairwise joins are fast merge-joins"; worst-case space is five-fold a triples table because terminal lists are shared; storage is "the prime drawback" and updates "affect all six indices, hence can be slow"; the prototype was in-memory Python ([Hexastore, VLDB 2008](https://www.vldb.org/pvldb/vol1/1453965.pdf)).
- **Sourced:** RDF-3X keeps all six plus nine aggregated count indexes and affords it through compression: "the total storage space for all indexes together is less than the size of the primary data", with delta compression applied within leaf pages only ([RDF-3X, VLDB 2008](https://www.vldb.org/pvldb/vol1/1453927.pdf)).
- **Sourced:** Three permutations, for example SPO, POS and OSP, cover all eight triple patterns when the index permits prefix lookups ([Ali et al. survey](https://arxiv.org/abs/2102.13027)).
- **Inference:** What the other three add is alternative sort orders of the unbound positions (merge joins, leapfrog joins), not lookup coverage. A traversal engine that starts from a bound vertex and range-scans its edges rarely needs them.
- **Inference:** RDF-3X's space result does not transfer to one DynamoDB item per triple: every permutation would be a full-price item with repeated keys and no page compression.

### What production systems actually keep

| System | Orders kept | Reverse edge | Supernode or size device | Source |
|---|---|---|---|---|
| Neptune | SPOG, POGS, GPSO by default; OSGP optional | labelled `in()` via POGS; unlabelled `in()` is a union scan over all predicates | none stated | ([Neptune indexing](https://docs.aws.amazon.com/neptune/latest/userguide/feature-overview-storage-indexing.html)) |
| JanusGraph | one row per vertex; cell column = label + direction, sort key, neighbour id, edge id | "each edge has to be stored twice" | vertex-centric indexes; vertex cuts "not production-ready" | ([JanusGraph data model](https://docs.janusgraph.org/advanced-topics/data-model/)) ([JanusGraph partitioning](https://docs.janusgraph.org/advanced-topics/partitioning/)) |
| TAO | (id1, atype, id2), newest first; separate count table | inverse only when the type declares one | per-type query limit, typically 6,000; counts | ([TAO, USENIX ATC 2013](https://www.usenix.org/system/files/conference/atc13/atc13-bronson.pdf)) |
| NebulaGraph | vertex, signed edge type, rank, other vertex | out-key and in-key, doubling edge storage | dense above roughly 10,000 edges; truncation advised | ([NebulaGraph storage](https://docs.nebula-graph.io/3.8.0/1.introduction/3.nebula-graph-architecture/4.storage-service/)) ([NebulaGraph super vertex](https://docs.nebula-graph.io/3.8.0/8.service-tuning/super-node/)) |
| Dgraph | (predicate, subject) -> posting list; index, reverse and count keys | opt-in reverse key | uid blocks of 256, lists split past a size threshold | ([Dgraph paper](https://github.com/dgraph-io/dgraph/blob/main/paper/dgraph.tex)) |
| Virtuoso | PSOG, POGS full; SP, OP, GS partial | via POGS | partial indexes store no duplicates | ([Virtuoso docs](https://docs.openlinksw.com/virtuoso/rdfperfrdfscheme/)) |
| Cayley (KV) | SP and OPS postings over a quad log | OPS | varint id lists | ([Cayley kv/indexing.go](https://github.com/cayleygraph/cayley/blob/master/graph/kv/indexing.go)) |
| Cosmos DB Gremlin | edge stored once, with its source vertex | `in()` "always results in a cross-partition query"; advice is to add edges in both directions | repeat limit 32, 30 s timeout | ([Cosmos partitioning](https://learn.microsoft.com/en-us/azure/cosmos-db/gremlin/partitioning)) ([Cosmos modeling](https://learn.microsoft.com/en-us/azure/cosmos-db/gremlin/modeling)) ([Cosmos limits](https://learn.microsoft.com/en-us/azure/cosmos-db/gremlin/limits)) |

- **Sourced:** Neptune's missing fourth index is priced: OSGP slows inserts "by up to 23%" and adds "up to 20%" storage ([Neptune indexing](https://docs.aws.amazon.com/neptune/latest/userguide/feature-overview-storage-indexing.html)).
- **Sourced:** JanusGraph vertex-centric indexes are per edge label, with a direction, sort order and property keys; they have prefix semantics and "cannot speed up unconstrained traversals" ([JanusGraph index performance](https://docs.janusgraph.org/schema/index-management/index-performance/)).
- **Sourced:** TAO writes forward and inverse edges on two shards without atomicity; "hanging associations are scheduled for repair by an asynchronous job" ([TAO, USENIX ATC 2013](https://www.usenix.org/system/files/conference/atc13/atc13-bronson.pdf)).
- **Sourced:** Edge properties and multi-edges take three forms: an edge id that properties hang off (Neptune puts the edge id in the G position and uses it as the subject of property statements) ([Neptune Gremlin statements](https://docs.aws.amazon.com/neptune/latest/userguide/gremlin-explain-background-statements.html)); a discriminator inside the adjacency key with properties in the value (JanusGraph edge id, Nebula's 8-byte rank) ([JanusGraph data model](https://docs.janusgraph.org/advanced-topics/data-model/)) ([NebulaGraph storage](https://docs.nebula-graph.io/3.8.0/1.introduction/3.nebula-graph-architecture/4.storage-service/)); or at most one edge per (id1, type, id2) with a payload (TAO) ([TAO, USENIX ATC 2013](https://www.usenix.org/system/files/conference/atc13/atc13-bronson.pdf)). Dgraph facets "cannot be indexed" ([Dgraph schema docs](https://docs.dgraph.io/dql/dql-schema/)).

### The JanusGraph DynamoDB backend

- **Sourced:** Two models. Single-item: one item per row, columns as attributes, "beware of the 400kb limit". Multiple-item: row key = hash key, column = range key, read by Query; "less efficient than the single-item during initial graph loads". "It is HIGHLY recommended to use MULTI for edgestore and graphindex unless your graph has very low max degree" ([awslabs/dynamodb-janusgraph-storage-backend](https://github.com/awslabs/dynamodb-janusgraph-storage-backend)).
- **Sourced:** The repository was archived on Oct 5, 2021 and lists JanusGraph 0.2.0 / TinkerPop 3.2.6 compatibility ([awslabs/dynamodb-janusgraph-storage-backend](https://github.com/awslabs/dynamodb-janusgraph-storage-backend)); JanusGraph's current storage-backend docs do not mention DynamoDB ([JanusGraph storage backends](https://docs.janusgraph.org/storage-backend/)).
- **Inference:** The multi-item model is partition key = vertex id, sort key = serialised relation column: the same shape as AWS's adjacency-list pattern, with the reverse edge as a second base item instead of a GSI.
- **Unverified:** Performance criticism of this backend is anecdotal (issue titles only). An AWS Big Data Blog post on tuning Titan on DynamoDB surfaced in search and was not read.

### What a Gremlin-like language needs from storage

- **Sourced:** The provider surface is small: `Graph.vertices(ids)`, `Graph.edges(ids)`, `Vertex.edges(direction, labels)`, `Vertex.vertices(direction, labels)`, `properties(keys)`, plus strategies to push filters down ([TinkerPop provider docs](https://tinkerpop.apache.org/docs/current/dev/provider/)).
- **Sourced:** `V()` "will iterate over all vertices" unless a strategy folds `has` conditions into an index lookup ([TinkerPop the-traversal.asciidoc](https://raw.githubusercontent.com/apache/tinkerpop/3.8-dev/docs/src/reference/the-traversal.asciidoc)). JanusGraph's `force-index` option prohibits graph scans ([JanusGraph index performance](https://docs.janusgraph.org/schema/index-management/index-performance/)).
- **Sourced:** Round trips are avoided by bulking identical traversers and by batching: JanusGraph collects up to 2,500 vertices per step and issues one batched backend query, which it likens to breadth-first search ([JanusGraph batch processing](https://docs.janusgraph.org/operations/batch-processing/)). Path tracking defeats bulking ([TinkerPop the-traversal.asciidoc](https://raw.githubusercontent.com/apache/tinkerpop/3.8-dev/docs/src/reference/the-traversal.asciidoc)).
- **Inference:** The steps reduce to about thirteen access patterns served by four index families: element by id, out-adjacency by label, in-adjacency by label, and a label/property value index. A per-label sort property refines the adjacency sort key and is not a new index. `repeat()` needs no index of its own; it reuses adjacency reads level by level.

## Theory bounds orderings at a constant and bounds path indexes at nothing

### Orderings

- **Sourced:** Choosing the minimum set of lexicographic indexes that covers a given set of searches is solvable in polynomial time through a chain cover of the search partial order ([Jordan et al.](https://arxiv.org/pdf/1709.03685)).
- **Sourced:** For the triangle query the output is at most N^(3/2), while pairwise join plans can be forced to Ω(N^2) ([Ngo, Ré, Rudra](https://arxiv.org/pdf/1310.3314)). Leapfrog Triejoin closes the gap on sorted tries, provided each relation's attribute order is a subsequence of one global variable order; a term U(c, a) under order [a, b, c] needs a materialised U'(a, c) ([Veldhuizen, Leapfrog Triejoin](https://arxiv.org/pdf/1210.0481)).
- **Inference:** For a binary edge relation this means exactly two orderings, (src, dst) and (dst, src), suffice for worst-case-optimal evaluation of cyclic patterns when the label is a constant. All six orders are needed only when the label itself is a join variable. No opened source states this in these words.
- **Inference:** Leapfrogging value by value is too chatty over a remote store (one round trip per seek). The practical form is to fetch candidate adjacency lists in parallel and intersect client-side, choosing the smaller side from stored degree counts.

### Reachability and path indexes

- **Sourced:** Near-linear reachability indexes are partial filters that fall back to traversal: GRAIL stores d interval labels per node with O(d(n+m)) build ([GRAIL, VLDB 2010](https://cs.rpi.edu/~zaki/PaperDir/VLDB10.pdf)) and has no false negatives ([Zhang, Bonifati, Özsu survey](https://arxiv.org/pdf/2311.03542)). BFL on 3M vertices and 16M edges builds in 1.3 s at 132 MB ([Zhang, Bonifati, Özsu survey](https://arxiv.org/pdf/2311.03542)).
- **Sourced:** Dynamics are the weak point: "Designing partial indexes without false negatives for dynamic graphs remains an open challenge", and "there is currently no reachability index that supports general path constraints" ([Zhang, Bonifati, Özsu survey](https://arxiv.org/pdf/2311.03542)).
- **Sourced:** Lower bounds: k-reachability admits S * T^(2/(k-1)) = O(n^2), conjectured tight; for non-constant k the trade-off disappears and about n^2 space or a traversal is needed ([Goldstein et al.](https://arxiv.org/pdf/1706.05847)). Combinatorial algorithms "either essentially need to compute the transitive closure matrix of the graph during the preprocessing time or essentially need to traverse the graph at each query" ([Henzinger et al.](https://arxiv.org/pdf/1703.01638)).
- **Sourced:** The k-path index works in practice for small k: queries are cut into pieces of length at most k answered by prefix scans and joined, with a per-label-path histogram for planning, and reported speed-ups "from 2 times to 8,000 times faster compared with Neo4j" ([Fletcher et al., EDBT 2016](https://openproceedings.org/2016/conf/edbt/paper-275.pdf)).
- **Sourced:** Path semantics matter: Gremlin "uses the arbitrary path semantics" and "returns bags and not sets"; simple-path evaluation is intractable ([Angles et al.](https://arxiv.org/pdf/1610.06264)).
- **Sourced:** Tree-shaped edges have cheap encodings: ORDPATH labels allow inserts "without relabeling any old nodes" ([ORDPATHs, SIGMOD 2004](https://www.cs.umb.edu/~poneil/ordpath.pdf)).
- **Sourced:** Incremental maintenance of recursive views exists (DBSP: work "proportional to the size of change") ([DBSP](https://arxiv.org/pdf/2203.16684)); counting handles only non-recursive rules and DRed evaluates rules backwards ([Motik et al.](https://arxiv.org/abs/1711.03987)).
- **Inference:** Maintaining a k=2 path entry on edge insert (u, l, v) costs deg_in(u) + deg_out(v) item writes, unbounded at supernodes; deletes need a derivation count per entry. A stored count would also be needed to reproduce Gremlin's bag semantics.
- **Inference:** Do not promise unbounded-hop reachability from an index. The honest menu is: bounded-k path indexes on selected label pairs, filter-style labels to refute cheaply, tree encodings for edge labels declared to be forests, and traversal otherwise.

### Traversal cost in round trips

- **Sourced:** In low-diameter scale-free graphs the middle BFS levels dominate, and direction-optimising BFS gains 1.5 to 6.7x by examining fewer edges ([Beamer thesis](https://www2.eecs.berkeley.edu/Pubs/TechRpts/2016/Archive/EECS-2016-153.pdf)). "one percent of the vertices in the Twitter web-graph are adjacent to nearly half of the edges" ([PowerGraph, OSDI 2012](https://www.usenix.org/system/files/conference/osdi12/osdi12-final-167.pdf)). Bidirectional BFS has provable sublinear running time on real-world-like networks ([Bläsius and Wilhelm](https://arxiv.org/abs/2209.15300)).
- **Sourced:** BatchGetItem takes up to 100 items and 16 MB per call, by primary key only ([BatchGetItem API reference](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_BatchGetItem.html)).
- **Inference:** No source analyses traversal in a round-trip model over a remote key-value store. The notes' derivation: level-synchronous BFS with one parallel batch per level makes round trips proportional to hops, not frontier size; adjacency reads need one Query per vertex and can be parallelised but not merged.

## Datomic stores 50 KB segments, not datoms

### What is in DynamoDB

- **Sourced (Pro):** Storage holds blocks in two trees, the log (updated every transaction) and the index (updated in the background) ([Datomic ACID](https://docs.datomic.com/transactions/acid.html)). Segments "range up to about 50kb each" and hold "anywhere from 1,000 to 20,000 datoms/segment" ([Datomic capacity planning](https://docs.datomic.com/operation/capacity.html)). Trees are three levels: root, directories, leaf segments ([Tonsky, unofficial guide](https://tonsky.me/blog/unofficial-guide-to-datomic-internals/)).
- **Sourced (Pro):** The DynamoDB table has a single string `id` hash key and no indexing enabled ([Datomic storage services](https://docs.datomic.com/operation/storage.html)).
- **Sourced (Pro):** Tree nodes are immutable; only root pointers are updated, by conditional put. "Every successful transaction performs a storage CAS ensuring that its basis is the previous transaction" ([Datomic ACID](https://docs.datomic.com/transactions/acid.html)).
- **Sourced (Cloud):** "Datomic stores the database log in DynamoDB"; "Datomic stores indexes in S3" ([Datomic FAQ](https://www.datomic.com/faq.html)).
- **Inference:** DynamoDB supplies none of the ordering. All sort order lives inside the blobs and the tree; DynamoDB is a consistent key-value store with compare-and-swap.

### Which indexes, and for what

- **Sourced:** EAVT and AEVT hold every datom. VAET holds only datoms whose attribute is a ref and "allows efficient navigation of relationships in reverse". AVET holds only unique or indexed attributes in Pro and all attributes in Cloud ([Datomic index model](https://docs.datomic.com/indexes/index-model.html)).
- **Sourced:** Each datom is stored at least three times (log, EAVT, AEVT), with VAET for refs and AVET for indexed attributes on top ([Datomic capacity planning](https://docs.datomic.com/operation/capacity.html)).
- **Sourced:** Related systems keep two to four orders, never six. Asami keeps SPO, POS, OSP because "they permit any combination of subject, predicate and object to be looked up" ([Asami wiki, Code Layout](https://github.com/threatgrid/asami/wiki/Dev:-1.-Code-Layout)) and packs triples into write-once blocks of up to 256 ([Asami Storage Whitepaper](https://github.com/threatgrid/asami/wiki/Dev:-4.-Storage-Whitepaper)). Datalevin keeps EAV and AVE and serves reverse refs from AVE ([Datalevin query doc](https://raw.githubusercontent.com/juji-io/datalevin/master/doc/query.md)).
- **Sourced:** konserve-dynamodb is the one blobs-on-DynamoDB implementation found: oversized values become immutable 300 KiB fragments plus a versioned manifest, with conditional writes on a metadata token ([konserve-dynamodb](https://github.com/replikativ/konserve-dynamodb)).
- **Inference:** Mapped to a property graph, a ref datom is a labelled edge: EAVT serves vertex properties and out-edges by label, VAET serves in-edges, AVET serves property lookup and ranges. The lesson is that the reverse index is needed for edges only and the value index is opt-in.
- **Inference:** Datoms carry no payload, so an edge property needs a reified entity and doubles the hop count.

### Consistency, reads and limits

- **Sourced:** Writes are fully serialised; the transactor saves new immutable nodes and then swaps the root, and "Datomic atop DynamoDB is only as safe as DynamoDB's compare-and-set operation" ([Jepsen: Datomic Pro](https://jepsen.io/analyses/datomic-pro-1.0.7075)). Datomic "is not a good fit for applications that need unlimited write scalability" ([Datomic FAQ](https://www.datomic.com/faq.html)).
- **Sourced:** Readers fetch segments directly from storage, cache them indefinitely because they are immutable, and merge them with an in-memory index of recent changes; a cache miss costs "1-2 segment fetches" ([Datomic index model](https://docs.datomic.com/indexes/index-model.html)) ([Datomic caching](https://docs.datomic.com/operation/caching.html)).
- **Sourced:** Superseded tree nodes become garbage that must be collected, and on DynamoDB those deletes count against write provisioning ([Datomic capacity planning](https://docs.datomic.com/operation/capacity.html)) ([Hickey, Deconstructing the Database](https://gist.github.com/HerbCaudill/acf2294dac8e87e24f550715b6991035)).
- **Sourced:** No cost-based optimiser is described; authors are told to put the most selective clauses first ([Datomic executing queries](https://docs.datomic.com/query/query-executing.html)).
- **Inference:** A full 50 KB segment costs about 50 WCU to write and 13 RCU to read strongly consistent. Per entry scanned, blobs are one to two orders of magnitude cheaper than items; for a single cold point lookup they are far more expensive (root, directory and leaf fetches).
- **Inference:** The design assumes long-lived readers with warm caches. A library called from short-lived processes such as Lambda would pay the tree walk and a log-tail replay on most requests.
- **Not found:** the item attributes beyond `id`, how ids are derived, the exact root CAS expression, any official throughput figure, any cost per datom on DynamoDB.

## Four candidate designs under DynamoDB's limits

### The constraints that decide

- **Sourced:** Item size 400 KB; transactions at most 100 items and 4 MB; a transactional write costs two write units per 1 KB ([DynamoDB constraints](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Constraints.html)).
- **Sourced:** Query pages are 1 MB, applied before a filter expression ([DynamoDB query pagination](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Query.Pagination.html)).
- **Sourced:** A partition delivers at most 3,000 read units and 1,000 write units per second ([DynamoDB partition key best practices](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-partition-key-design.html)).
- **Sourced:** GSIs are updated asynchronously and support only eventually consistent reads; an under-provisioned GSI throttles table writes ([DynamoDB GSI docs](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/GSI.html)). "Transactions cannot be performed using indexes" ([DynamoDB transactions](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis.html)).
- **Sourced:** One write unit per 1 KB, one read unit per 4 KB strongly consistent, half that eventually consistent; Query is billed on summed item size ([DynamoDB read and write operations](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/read-write-operations.html)).

### Comparison (all cells are inference from the sources above)

| Candidate | Items per edge | Write cost per edge | Reverse traversal | Multi-hop | Main risk |
|---|---|---|---|---|---|
| A. Naive adjacency list + inverted GSI (baseline, AWS pattern) | 1 base + 1 GSI copy | 1 write + 1 GSI write | eventually consistent, outside transactions | one round per hop | GSI lag; no value index; label not leading in the reverse key |
| B. Adjacency list with out + in base items, declared value index, counts (JanusGraph multi-item, TAO, Nebula shape) | 2, plus 1 per declared index entry | 2 WCU, 4 WCU transactional, under 1 KB | strongly consistent, transactional | one parallel batch per hop | supernode = one partition key; hot low-cardinality value keys need bucketing |
| C1. Hexastore-inspired, three cyclic orders SPO, POS, OSP (Asami) | 3 per statement; properties are statements too | 3 writes per statement | target-led OSP order, label not required | as B | predicate-first partitions are hot; more items for the same hops |
| C2. Neptune-style SPOG, POGS, GPSO | 3 per statement; properties are statements too | 3 writes per statement | predicate-first order, label required; unlabelled needs a per-predicate union or a fourth order | as B | as C1, plus slow unlabelled `in()` |
| D. Datomic-inspired segments (blob tree, root CAS) | far below 1 (thousands of entries per item) | about one log item per transaction, then whole-segment rewrites in the background | via a target-led sort order inside blobs | cheap when cached, 1-2 fetches of about 50 KB per miss | single serial writer, indexer, garbage collection, warm cache: a server, not a library |

- **Inference:** Full six-permutation hexastore is the one design the notes rule out: six billed writes per triple for sort orders that vertex-anchored traversals rarely use. Its transferable idea is the count aggregate.
- **Inference:** C1 and C2 add over B mainly a uniform statement model and edge-id addressability; B keeps edge properties in the adjacency item, which makes `outE().has(...)` a single range read.
- **Inference:** A hybrid of B and D is possible: per-item entries where write concurrency and cheap hops matter, packed chunk items (Dgraph split lists, Asami 256-triple blocks) only for read-mostly or very large adjacency lists. Every append to a chunk rewrites the chunk and contends on one item.
- **Inference:** Houlihan-style projections and k-path indexes are an orthogonal, optional layer on any of these: stream-maintained, eventually consistent, and worth it only for declared label pairs with bounded fan-out.
- **Not found:** any measured comparison of GSI versus second item for the reverse edge, or of per-item versus blob indexes, on DynamoDB. No production system was found that chunks adjacency lists into DynamoDB items, and no Datomic-family system that writes one DynamoDB item per index entry.

## Source conflicts and unverified items carried over from the notes

| Topic | Conflict or caveat | Sources |
|---|---|---|
| AWS docs prose vs diagrams | Current prose uses `Person-1`, `Friend-Person-2` and says GSI 2 "uses `TypeTarget` as its partition key"; the diagrams on the same page show `PERSON\|5\|FRIEND`-style keys with TypeTarget as the GSI sort key under a "0-N" shard key. The notes advise citing the original prose plus the images | ([AWS docs, current](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-adjacency-graphs.html)) ([docs GSI 2 image](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/images/1513852905360-671.png)) |
| Docs change date | Document history records the materialized-graph section as added on August 3, 2026, yet the section exists in the archived docs repository with different wording | ([AWS document history](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DocumentHistory.html)) ([AWS docs, original prose](https://github.com/awsdocs/amazon-dynamodb-developer-guide/blob/master/doc_source/bp-adjacency-graphs.md)) |
| Docs images | GSI 1 image assigns the birthplace edges to the opposite nodes compared with the table image | ([docs GSI 1 image](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/images/1513852802235-256.png)) ([docs table image](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/images/1513869910203-418.png)) |
| 2017 slide vs docs | Slide sort key is `Type` alone with `Target` as an attribute; docs use the composite TypeTarget. The slide was read as flattened text, so cell boundaries are a reading | ([DAT403 2017 deck](http://web.archive.org/web/20240418204715/https://www.slideshare.net/AmazonWebServices/advanced-design-patterns-for-amazon-dynamodb-dat403-reinvent-2017)) ([AWS docs, original prose](https://github.com/awsdocs/amazon-dynamodb-developer-guide/blob/master/doc_source/bp-adjacency-graphs.md)) |
| Houlihan's talks | No spoken transcript of any re:Invent talk was retrieved; whether graph was covered orally in DAT401 2018 is unverified. 2019 DAT334 has a slide titled "Adjacency lists" only | ([DAT334 2019 PDF](https://d1.awsstatic.com/events/reinvent/2019/REPEAT1_Advanced_design_patterns_for_Amazon_DynamoDB_DAT334-R1.pdf)) |
| Neptune indexes | The survey says SPOG, POGS, GSPO covering 9 of 16 patterns; AWS docs say GPSO and assign 12 of 16. Notes treat AWS as authoritative | ([Ali et al. survey](https://arxiv.org/abs/2102.13027)) ([Neptune indexing](https://docs.aws.amazon.com/neptune/latest/userguide/feature-overview-storage-indexing.html)) |
| Datomic "single writer" | Hickey: "it's a single writer system". Jepsen: a standby can promote while the old transactor runs, and safety rests on the storage CAS | ([Hickey, Deconstructing the Database](https://gist.github.com/HerbCaudill/acf2294dac8e87e24f550715b6991035)) ([Jepsen: Datomic Pro](https://jepsen.io/analyses/datomic-pro-1.0.7075)) |
| Datomic Cloud sort orders | Cloud page says every datom is indexed in four sort orders; the index model says VAET is ref-only. Treated as loose wording | ([Datomic architecture (Cloud)](https://docs.datomic.com/operation/architecture.html)) ([Datomic index model](https://docs.datomic.com/indexes/index-model.html)) |
| Datomic quotes | Read through a summarising fetch tool; wording should be checked before quoting | ([Datomic index model](https://docs.datomic.com/indexes/index-model.html)) |
| DataScript AVET | Internals post says all three indexes hold all datoms; current API docs (search snippet) say AVET is restricted | ([Tonsky, DataScript internals](https://tonsky.me/blog/datascript-internals/)) |
| JanusGraph repeat batching default | Batch page says `closest_repeat_parent`, config reference reported `all_repeat_parents`. Unresolved | ([JanusGraph batch processing](https://docs.janusgraph.org/operations/batch-processing/)) ([JanusGraph config reference](https://docs.janusgraph.org/configs/configuration-reference/)) |
| `repeat()` execution order | TinkerPop describes OLTP as depth-first; the breadth-first claim for `repeat` comes from JanusGraph's docs | ([JanusGraph batch processing](https://docs.janusgraph.org/operations/batch-processing/)) |
| Lower-bound quote | The Henzinger et al. statement was read from a mid-paragraph excerpt; the exact problem variant should be checked before quoting | ([Henzinger et al.](https://arxiv.org/pdf/1703.01638)) |
| Three-permutation coverage | The survey sentence was reassembled around a formula that did not extract as text | ([Ali et al. survey](https://arxiv.org/abs/2102.13027)) |
| Reachability survey table | Complexity cells came through automated extraction and are unchecked; they are not reproduced here | ([Zhang, Bonifati, Özsu survey](https://arxiv.org/pdf/2311.03542)) |
| Baseline docs | `docs/hierarchy-and-sensors.md:408-415` is partly stale against the codec; `K/domain/users-and-access.md:65` lists a name update the handler does not perform. Code was taken as authoritative. The baseline note had no second-pass review, and tests were not read | baseline note |

Stated in the notes as unverified recall and therefore left out of the findings above: the general minimum-orderings closed form for r attributes, matrix-power and walk-count arguments, closure-table costs, and a 64 KB DynamoDB item limit in 2012.

## Conclusion

The user's worry dissolves once the two growth laws are separated. Sort orders are a design constant: this report's synthesis of the surveyed systems is two copies of each edge plus an opt-in value index (no single source prescribes that set), and every system that tried more (Hexastore, RDF-3X) relied on in-memory structures or page compression that DynamoDB items do not offer. Precomputed paths are the real explosion, and both Houlihan and the path-index literature keep them outside the key space or restricted to short, selected label paths. The smarter index is therefore not a cleverer key per query but a declared schema of what gets a sort order: which edge labels get a sort property, which properties get a value index, which labels are forests, which label pairs deserve a maintained 2-path.

Candidate B is the default direction and D is the idea to borrow from selectively, not to adopt. The decision that separates them is not storage cost but deployment shape: Datomic's economics need a serial writer and warm readers, which contradicts a library used from short-lived processes. The questions to decide next, in rough dependency order:

1. **Deployment shape.** Short-lived callers (Lambda) or a long-lived process with a cache? This decides whether any blob or segment tier is viable.
2. **Reverse edge.** Second base item (strongly consistent, transactional, 4 WCU per edge in a transaction) or GSI (one write, eventually consistent, the baseline's known GSI-lag workarounds)? TAO's non-atomic write plus repair is the third option.
3. **Unlabelled `in()` and `both()`.** Support them with a target-led order, or require a label as Neptune effectively does?
4. **Edge identity.** Are parallel edges and `E(id)` required? This chooses between an edge id in the key (JanusGraph, Neptune), a rank discriminator (Nebula), or one edge per (source, label, target) (TAO), and whether edge properties live in the adjacency item or under the edge id.
5. **Per-label sort property.** Allow one declared sort key per edge label for range and top-k reads, accepting that edge-existence checks then become a filter unless the target is part of the key?
6. **Value index.** Opt-in per property as in Datomic Pro and JanusGraph, or automatic? Base items or sparse GSI? How are low-cardinality labels and values bucketed, and is a start step without an index rejected (JanusGraph `force-index`) rather than scanned?
7. **Supernodes.** What degree makes a vertex a supernode, and is the answer bucketed partition keys, packed chunks, caps on expansion as in TAO, or planner avoidance through counts?
8. **Counts and statistics.** Which counters are maintained transactionally (degree per vertex, label, direction) and which are approximate planner statistics?
9. **Consistency of traversals.** Is reading without a snapshot acceptable for multi-hop traversals, and is history or as-of a requirement? Only the segment design gives snapshots for free.
10. **Vertex deletion.** Atomic deletion is impossible beyond 100 items; is tombstone plus asynchronous cleanup acceptable, given the baseline's orphan problems?
11. **Derived indexes.** Which, if any, of tree encodings, 2-path entries or Houlihan-style projections are offered, declared by whom, and maintained by a stream consumer at what staleness?
12. **Measurement.** No source measured any of this on DynamoDB. A small benchmark of B with GSI versus second item, and of per-item versus chunked adjacency at several degrees, would replace the arithmetic in this report with data.
