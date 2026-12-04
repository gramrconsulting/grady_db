# Datomic's model on DynamoDB, and comparable Datomic-inspired systems

Reading notes:
- Source access was through a summarising fetch tool. Text in "double quotes" was returned as a quotation by the tool; everything else is paraphrase. Check wording against the page before quoting it in a report.
- "Pro" = Datomic Pro / On-Prem (transactor + peers, pluggable storage). "Cloud" = Datomic Cloud (AWS-only, fixed storage stack). They differ on exactly the points this research is about; each finding says which one it concerns.
- [docs.datomic.com/operation/architecture.html](https://docs.datomic.com/operation/architecture.html) returned the Cloud architecture page, so findings cited to it describe Cloud.

## 1. Exactly what does Datomic store in DynamoDB: item shapes, segment sizes, items per datom, what is conditional-written?

### Takeaway
Datomic never stores a datom as a DynamoDB item. It stores immutable, compressed blobs ("segments") of roughly 1,000-20,000 sorted datoms each (up to ~50 KB), keyed by an opaque id in a hash-key-only table with no secondary indexes; the only mutable, conditionally written items are the root pointers of the log tree and the index trees. In Cloud, only the log (and the CAS) is in DynamoDB; index segments are in S3.

### Cited Findings

Data model
- A datom has five fields: E (entity), A (attribute), V (value), Tx (transaction), Op (assert/retract). Retractions are new datoms, not deletions. — [Datomic index model](https://docs.datomic.com/indexes/index-model.html)
- Sort rule: "E, A, and V are always sorted in ascending order, while T is always in descending order." — [Datomic index model](https://docs.datomic.com/indexes/index-model.html)
- There is no separate datom store; indexes are covering: "the index actually contains the datoms, rather than just a pointer to them." — [Datomic index APIs](https://docs.datomic.com/indexes/index-apis.html)
- Tonsky: a datom in 3 indexes is stored 3 times. (Author states this is compiled from public talks/docs/forum answers, not source access.) — [Tonsky, Unofficial guide to Datomic internals](https://tonsky.me/blog/unofficial-guide-to-datomic-internals/)

What goes in storage (Pro)
- Storage holds blocks, not datoms, in two trees: the index (updated periodically in the background) and the log ("The _log_ is updated as part of every transaction"). — [Datomic ACID](https://docs.datomic.com/transactions/acid.html)
- "Both log and indices are stored as persistent, immutable trees in a data store like Cassandra or DynamoDB." — [Jepsen: Datomic Pro 1.0.7075](https://jepsen.io/analyses/datomic-pro-1.0.7075)
- Storage is used "much in the same way a file system might be used by a traditional database"; segments are never updated in place. — [Hickey, The Architecture of Datomic (InfoQ)](https://www.infoq.com/articles/Architecture-Datomic/)
- Hickey: "we're treating storage with a simple interface — it's just a key-value interface"; "All that's in these leaf segments are sorted datoms." — [Hickey, Deconstructing the Database (community transcript)](https://gist.github.com/HerbCaudill/acf2294dac8e87e24f550715b6991035)
- Segments are keyed by UUIDs; Datomic needs only key-value access plus CAS for root records. Segments are Fressian-serialised datom arrays, then zip-compressed. — [Tonsky](https://tonsky.me/blog/unofficial-guide-to-datomic-internals/)
- Memcached keys: "Datomic uses only UUIDs for Memcached keys" (the derivation of the UUIDs is not explained). — [Datomic caching](https://docs.datomic.com/operation/caching.html)

Tree shape and segment size
- "Stores indexes as shallow trees of segments, where each segment typically contains thousands of datoms." — [Datomic architecture (Cloud)](https://docs.datomic.com/operation/architecture.html)
- "These segments range up to about 50kb each." "In practice, for non-large values, we see anywhere from 1,000 to 20,000 datoms/segment." — [Datomic capacity planning](https://docs.datomic.com/operation/capacity.html)
- "Index trees are shallow, no more than three level deep: root node, directories and segments as leafs." Branching factor 1,000+. — [Tonsky](https://tonsky.me/blog/unofficial-guide-to-datomic-internals/)
- Hickey: "It is a very very high branching factor tree, and it is very shallow. So it is only three levels, no matter what." "There is a root, which is a bunch of pointers to directories, which are a bunch of pointers to segments." "So a whole big block, like 64K, of sorted datoms go in at a time, into storage." "Each segment is a bunch of sorted, compressed datoms." — [Hickey, Writing Datomic in Clojure (transcript)](https://github.com/matthiasn/talk-transcripts/blob/master/Hickey_Rich/WritingDatomicInClojure.md)
- "The capabilities required of storage are minimal - primarily storage of small (< 64k) blobs." — [Hickey, InfoQ](https://www.infoq.com/articles/Architecture-Datomic/)

Copies per datom (Pro)
- Each datom is stored at least three times: transaction log, EAVT, AEVT. Ref attributes add VAET. Indexed or unique attributes add AVET. — [Datomic capacity planning](https://docs.datomic.com/operation/capacity.html)

DynamoDB table (Pro)
- "The DynamoDB table schema requires an "id" attribute of type string as the primary key with 'Keytype' "HASH":". "No indexing should be enabled." — [Datomic storage services](https://docs.datomic.com/operation/storage.html)
- Not compatible with DynamoDB Global Tables. — [Datomic storage services](https://docs.datomic.com/operation/storage.html)
- IAM: transactor needs dynamodb:* on the table; peers need only GetItem, BatchGetItem, Scan, Query. — [Datomic storage services](https://docs.datomic.com/operation/storage.html)

What is conditionally written
- Tree nodes are immutable, and most writes are tree-node writes that tolerate eventually consistent storage. Root pointers are the exception and are updated only by conditional put (DynamoDB conditional put, Cassandra lightweight transactions, or SQL transactions). — [Datomic ACID](https://docs.datomic.com/transactions/acid.html)
- Log root conditional put: "guarantees consistency at the transaction level." Index root conditional put: "guarantees atomic adoption of a new index." — [Datomic ACID](https://docs.datomic.com/transactions/acid.html)
- "Every successful transaction performs a storage CAS ensuring that its basis is the previous transaction." — [Datomic ACID](https://docs.datomic.com/transactions/acid.html)
- Writes per transaction: Datomic "Optimizes log writes using additional data structures tuned to allow O(1) storage writes per transaction" ([index model](https://docs.datomic.com/indexes/index-model.html)); under load, batching keeps the average at about one storage write per transaction or less ([ACID](https://docs.datomic.com/transactions/acid.html)).
- Hickey calls the root value box "the _only mutable thing in the system_". — [Deconstructing the Database](https://gist.github.com/HerbCaudill/acf2294dac8e87e24f550715b6991035)

Cloud split
- "Datomic stores the database log in DynamoDB"; "Datomic stores indexes in S3". — [Datomic FAQ](https://www.datomic.com/faq.html)
- "Datomic writes are _always_ ACID transactions, recorded with compare-and-swap operations against DynamoDB." DynamoDB's role is "Low-latency CAS"; S3 is the storage of record for indexes; "The EFS cache contains the entirety of all indexes for all databases." — [Datomic architecture (Cloud)](https://docs.datomic.com/operation/architecture.html)
- The log is in a DynamoDB table named "[system]", "configured with provisioned throughput and a broad range of autoscaling for both read and write"; a "[system]-catalog" table has "modest provisioned throughput". — [Datomic Cloud planning](https://docs.datomic.com/cloud/operation/planning.html)

### Inferences
- Items per datom is far below 1: with 1,000-20,000 datoms per segment and 3-5 copies per datom, a database of N datoms is on the order of (3..5)·N/1,000 down to (3..5)·N/20,000 leaf items, plus roughly 0.1% directory nodes (branching factor 1,000+), plus garbage from superseded trees. Derived from the capacity-page figures above; no source states an item count.
- Compressed size per datom per index is roughly 2.5-50 bytes (50 KB / 20,000 .. 50 KB / 1,000). Derived, not stated.
- The "< 64k" / "like 64K" blob size from 2012 and "up to about 50kb" in current docs suggest segment size was chosen to fit the smallest per-value limit among supported stores. I recall the DynamoDB item limit being 64 KB in 2012, but the only thing I could source is that it was raised to 400 KB on 2014-10-08 ([AWS announcement](https://aws.amazon.com/about-aws/whats-new/2014/10/08/amazon-dynamodb-now-supports-json-document-data-structure-and-large-items/)); the 64 KB link is unverified.
- Because the table is hash-key-only with no sort key and no GSI, DynamoDB provides none of the ordering. All sort order lives inside the blobs and the tree. DynamoDB is used purely as a consistent KV store with CAS.

### Gaps
- The DynamoDB item attributes beyond the "id" key (name and type of the value attribute, whether there is a revision attribute) are not documented on any page I could fetch. Likely discoverable only by scanning a real table or reading the distribution's scripts.
- How the "id" is derived (random UUID vs content hash) is not stated; root record key naming is not stated.
- Whether peers use strongly consistent or eventually consistent reads for segments versus roots is not stated explicitly for DynamoDB. (ACID page says node writes tolerate eventual consistency; Hickey says "every now and then we're going to ask for consistent read".)
- Exact structure of the log tree and of the "log tail" is not documented.

## 2. What does each index serve, and which index gives reverse edge traversal (VAET): is it only kept for ref attributes?

### Takeaway
EAVT (everything about an entity) and AEVT (column of one attribute) hold every datom; VAET is the reverse-edge index and holds only datoms whose attribute is of type ref; AVET (value lookup/range) holds only indexed or unique attributes in Pro but all attributes in Cloud. So Datomic covers graph navigation with two full and two partial sort orders plus a time-ordered log, not six permutations.

### Cited Findings
- EAVT: all datoms. "The EAVT index provides efficient access to everything about a given entity." — [Datomic index model](https://docs.datomic.com/indexes/index-model.html)
- AEVT: all datoms; "provides efficient access to all values for a given attribute", comparable to column access. — [Datomic index model](https://docs.datomic.com/indexes/index-model.html)
- AVET: Pro: only attributes with :db/unique or :db/index; "it is the only index that is not enabled by default for Pro." Cloud: "All attributes are maintained in the AVET index for Cloud." — [Datomic index model](https://docs.datomic.com/indexes/index-model.html)
- VAET: "contains only datoms whose attribute has a" :db/valueType of :db.type/ref; the reverse index, which "allows efficient navigation of relationships in reverse." — [Datomic index model](https://docs.datomic.com/indexes/index-model.html)
- Cloud: "every datom is automatically indexed in four different sort orders." — [Datomic architecture (Cloud)](https://docs.datomic.com/operation/architecture.html). This sits oddly with VAET being ref-only; see Gaps.
- Log: all datoms in transaction order; efficient for a transaction range between two points, not for general queries. — [Tonsky](https://tonsky.me/blog/unofficial-guide-to-datomic-internals/); the log "contains the entire history of the database, in time order" and is queryable through the log API — [Datomic architecture (Cloud)](https://docs.datomic.com/operation/architecture.html)
- Range predicates in queries "take direct advantage of Datomic's AVET index." — [Datomic query reference](https://docs.datomic.com/query/query-data-reference.html)
- "AVET is the most problematic index in practice"; Tonsky recommends monotonic values or sparing use. — [Tonsky](https://tonsky.me/blog/unofficial-guide-to-datomic-internals/)
- Queries not covered by an index (filter by tx only, or by value of a non-indexed attribute) cause full scans. — [Tonsky](https://tonsky.me/blog/unofficial-guide-to-datomic-internals/)
- Each index has parts: "current" (latest assertions, durable), "history" (retracted/superseded datoms, durable), and in-memory (ephemeral, on transactor and peers). The log is not split. — [Tonsky](https://tonsky.me/blog/unofficial-guide-to-datomic-internals/)
- :db/noHistory: "The purpose of `:db/noHistory` is to conserve storage, not to make semantic guarantees about removing information." — [Datomic schema reference](https://docs.datomic.com/schema/schema-reference.html)
- Entity ids embed a partition; namespaced attributes improve AEVT/AVET locality. — [Tonsky](https://tonsky.me/blog/unofficial-guide-to-datomic-internals/)

### Inferences
- Mapping to a property graph (my mapping, not from a source): a ref datom [e a v] is a directed labelled edge e -a-> v. EAVT serves "properties of vertex e" and "out-edges of e by label a" in one range read. VAET serves "in-edges of v by label a". AEVT serves "all edges/values with label a". AVET serves "vertices where property a = x / in range".
- Datomic has no index led by V for non-ref values other than AVET (A first), and no E-V-A order. "Are e and v connected by any attribute" is answered by scanning e's EAVT range. Omitting orderings is a deliberate cost choice: each extra order is another full copy.
- VAET being ref-only is the main lesson for a graph store: the reverse index is needed only for edges, never for scalar properties. Scalar reverse lookup is an opt-in (AVET in Pro) because of its write cost.
- Datoms have no payload beyond (e a v tx op), so an edge cannot carry properties. Edge properties need a reified entity (two ref datoms plus property datoms), which doubles the hop count. Inferred from the data model; no fetched source discusses it.

### Gaps
- Whether Cloud's "four different sort orders" means VAET also holds non-ref datoms in Cloud. The index-model page says VAET is ref-only without a Cloud exception; I treat the "four" as loose wording.
- Exact per-index storage overhead ratios are not published.

## 3. How does Datomic achieve consistency and transactions on top of DynamoDB? What are the write throughput limits?

### Takeaway
Transactions are fully serialised through one active transactor; each commit writes new immutable log nodes and then does one conditional put on the log root whose condition is "basis is still the previous transaction". Safety comes from that CAS, not from there being only one process. Write throughput is bounded by one serial transaction stream; no official number exists.

### Cited Findings
- "Writes are _strong_ serializable because they are fully serialized." "Datomic guarantees serializability: all operations, across all nodes, appear to execute in a total order." — [Datomic ACID](https://docs.datomic.com/transactions/acid.html)
- "A Datomic transaction is written to durable storage in a single atomic write"; "it always awaits acknowledgment from storage before reporting that a transaction is complete." — [Datomic ACID](https://docs.datomic.com/transactions/acid.html)
- Commit path: the transactor saves new immutable tree nodes, then performs a CaS on the root pointer, which "must execute under Sequential consistency". "Because tree nodes are immutable, their backing storage only needs to guarantee eventual consistency." — [Jepsen](https://jepsen.io/analyses/datomic-pro-1.0.7075)
- "Datomic atop DynamoDB is only as safe as DynamoDB's compare-and-set operation." — [Jepsen](https://jepsen.io/analyses/datomic-pro-1.0.7075)
- Storage must support "consistent write/read, and, at present, conditional or versioned put." — [Hickey, InfoQ](https://www.infoq.com/articles/Architecture-Datomic/); "they offer consistent read, so we can implement atoms, and conditional put, or CAS" — [Hickey, Writing Datomic in Clojure](https://github.com/matthiasn/talk-transcripts/blob/master/Hickey_Rich/WritingDatomicInClojure.md)
- Transactor: "serializes them, commits log segments to storage, and broadcasts novelty to all connected peers"; it has no storage of its own and serves no reads; HA by "running a second transactor as a standby." — [Hickey, InfoQ](https://www.infoq.com/articles/Architecture-Datomic/)
- Conflict between sources on "single writer": Hickey: "it's a single writer system" ([Deconstructing the Database](https://gist.github.com/HerbCaudill/acf2294dac8e87e24f550715b6991035)). Jepsen: "Datomic tries to have a single active transactor at all times", but failure detection is imperfect, a standby can promote while the old one still runs, and "Any number of concurrent transactors ought to be safe" because safety relies on the storage CaS ([Jepsen](https://jepsen.io/analyses/datomic-pro-1.0.7075)).
- Jepsen results: every history Serializable; Strong Session Serializable when bound to one peer; Strict Serializable for writes and for reads using d/sync. Inside one transaction, operations "are executed as if they were concurrent with one another" and transaction functions see the database state at transaction start. — [Jepsen](https://jepsen.io/analyses/datomic-pro-1.0.7075)
- Peers: "Peers always see all transactions up to their time basis, in order, with no gaps." "Reads across multiple peers are merely serializable"; use sync to order across peers. — [Datomic ACID](https://docs.datomic.com/transactions/acid.html)
- Throughput: "limits Datomic's write throughput to the speed of a single transactor." — [Jepsen](https://jepsen.io/analyses/datomic-pro-1.0.7075)
- "Writes to a single database are limited by the serial nature of Datomic transactions." "Datomic trades off arbitrary write scalability to retain arbitrary transactions and joins." "Datomic is not a good fit for applications that need unlimited write scalability". — [Datomic FAQ](https://www.datomic.com/faq.html)
- Forum (jaret, marshall; apparently Datomic staff, affiliation not shown on page): "writing to the transactional log is serialized and occurs on a single thread"; "Transactions are always processed in a single thread, fully isolated and serial." — [Datomic forum](https://forum.datomic.com/t/the-single-transactor-and-write-performance/275)
- Indexing must keep up: background indexing "needs to be fast enough to keep up with transaction load" ([index model](https://docs.datomic.com/indexes/index-model.html)); under sustained heavy writes "the transactor will radically slow the rate at which it processes transactions" (back pressure when the memory index approaches memory-index-max) ([capacity](https://docs.datomic.com/operation/capacity.html)).
- Import guidance: "Pipelining 20 transactions at a time with 100 datoms per transaction is a good starting point for efficient imports." — [Datomic capacity planning](https://docs.datomic.com/operation/capacity.html)
- Only quantitative figures found, both weak: (a) a Hacker News commenter relaying "10k writes/sec with appropriate hardware" from Cognitect training, seen only in a search snippet ([HN](https://news.ycombinator.com/item?id=16170955)); (b) Nubank's fleet: "an average of 2.3 billion user transactions per day" for Nubank's deployment as a whole ([Jepsen](https://jepsen.io/analyses/datomic-pro-1.0.7075)).

### Inferences
- The Nubank figure of 2.3 billion transactions per day is a fleet total; I assume it spans many databases and transactors, so it says nothing about one transactor's rate.
- One conditional put on a single root item per commit means every writer contends on one DynamoDB item. This is what buys serialisable multi-entity transactions without DynamoDB transactions, and it is also the hard ceiling: commits per second cannot exceed sequential round-trips to DynamoDB (single-digit ms each) unless transactions are batched into one log write, which the ACID page says Datomic does.
- The design long predates DynamoDB TransactWriteItems. A system designed today could use multi-item transactions instead of a single root CAS, trading the global total order for per-item/per-partition concurrency.

### Gaps
- No official transactions-per-second or datoms-per-second figure for a transactor on DynamoDB.
- The exact conditional expression and item used for the root CAS on DynamoDB are not documented.

## 4. How do peers/clients read: segment cache, d/datoms, index-range, seek? How are Datalog and graph-like navigation answered?

### Takeaway
Peers read storage directly (the transactor serves no reads), walk the shallow tree with 1-2 segment fetches per cache miss, cache immutable segments forever, and merge the persisted tree with an in-memory "live index" of novelty pushed by the transactor. Queries, pull and entity navigation are all executed in the peer as range scans over the four sort orders; reverse navigation uses VAET. Recursion is evaluated client-side, one range read per hop (the per-hop cost is my inference).

### Cited Findings

Read path and caches
- Each peer has "direct (read-only) access to storage"; peer library includes the query engine, memory index and cache; the cache holds segments "fully expanded into JVM objects." — [Hickey, InfoQ](https://www.infoq.com/articles/Architecture-Datomic/)
- "This guy's no closer to storage than these guys." — [Deconstructing the Database](https://gist.github.com/HerbCaudill/acf2294dac8e87e24f550715b6991035)
- Lookups need "at most 1-2 reads from storage"; a peer cache miss costs "1-2 segment fetches"; memcached fetches are "on the order of 1 millisecond", storage "from 1 up to 10 or more milliseconds." — [Datomic index model](https://docs.datomic.com/indexes/index-model.html)
- "Datomic caches only immutable data, so all caches are valid forever." Lookup order: object cache (in-process LRU), then memcached / valcache, then storage. — [Datomic caching](https://docs.datomic.com/operation/caching.html)
- Cloud cache hierarchy: object cache, valcache (SSD), EFS, S3. — [Datomic architecture (Cloud)](https://docs.datomic.com/operation/architecture.html)
- Segment-level caching means reading one attribute loads its 1,000-20,000 neighbouring datoms, which avoids N+1 patterns. — [Tonsky](https://tonsky.me/blog/unofficial-guide-to-datomic-internals/)
- Live index: Datomic "Merges index trees with an in-memory representation of recent changes so that peers see up-to-date indexes." — [Datomic index model](https://docs.datomic.com/indexes/index-model.html)
- The transactor pushes novelty to all peers; a new or reconnected peer starts with an empty memory index and reads the log from the point of the last index build. `db` does not contact the transactor. — [Tonsky](https://tonsky.me/blog/unofficial-guide-to-datomic-internals/)
- Each peer may hold up to memory-index-max per connected database. — [Datomic capacity planning](https://docs.datomic.com/operation/capacity.html)

Indexing (memory index to storage)
- Defaults memory-index-threshold=32m, memory-index-max=512m; an indexing job starts when the threshold accumulates; the transactor keeps accepting transactions until memory-index-max. — [Datomic capacity planning](https://docs.datomic.com/operation/capacity.html)
- New trees are created "only occasionally, via background indexing jobs", with "an adaptive indexing algorithm that has a sub-linear relationship with total database size." — [Datomic architecture (Cloud)](https://docs.datomic.com/operation/architecture.html)
- Each run builds a new tree that shares structure with the previous one. — [Hickey, InfoQ](https://www.infoq.com/articles/Architecture-Datomic/)
- BigTable comparison: BigTable flushes memory to a flat file that "shares nothing with the older flat file"; Datomic uses trees of small segments so unchanged nodes are shared and "you get these nice small chunks which are good for caching." — [Deconstructing the Database](https://gist.github.com/HerbCaudill/acf2294dac8e87e24f550715b6991035)
- Garbage: "The root and a bunch of nodes of the old index are junk in storage. So we have to clean that up." — [Deconstructing the Database](https://gist.github.com/HerbCaudill/acf2294dac8e87e24f550715b6991035); gc-storage is run periodically (for example daily), with older-than at least a month; on DynamoDB, gc deletes count against write provisioning. — [Datomic capacity planning](https://docs.datomic.com/operation/capacity.html)

Raw index APIs
- datoms: "Raw access to the index data, by index. The index must be supplied, and, optionally, one or more leading components of the index can be supplied to narrow the result." Index is one of :eavt, :aevt, :avet, :vaet (this list is search-snippet level; the fetch returned only the docstring). — [Datomic Clojure API](https://docs.datomic.com/clojure/)
- seek-datoms: same, but the components are an initial search position: "unlike the datoms function, there need not be an exact match on the supplied components." — [Datomic Clojure API](https://docs.datomic.com/clojure/)
- index-range: "Returns an Iterable range of datoms in index named by attrid, starting at start ... and ending before end". — [Datomic Clojure API](https://docs.datomic.com/clojure/)
- tx-range: "Returns a range of transactions in log, starting at start ... and ending before end". — [Datomic Clojure API](https://docs.datomic.com/clojure/)
- datoms and seek-datoms are lazy; query results are not lazy and must fit in memory. — [Tonsky](https://tonsky.me/blog/unofficial-guide-to-datomic-internals/)

Queries and navigation
- Data patterns are tuples over "E, A, V, Tx, and Op"; "`where` clauses implicitly join" by unification of shared variables. — [Datomic query reference](https://docs.datomic.com/query/query-data-reference.html)
- No cost-based optimiser is described: authors are told to "put the most selective or narrowing `:where` clauses first"; a reordered example ran 50 times faster. — [Datomic executing queries](https://docs.datomic.com/query/query-executing.html)
- The transactor does not take part in queries. — [Tonsky](https://tonsky.me/blog/unofficial-guide-to-datomic-internals/)
- Rules: "Datomic datalog allows you to package up sets of `:where` clauses into named _rules_." "Rules with multiple definitions will evaluate them as different logical paths to the same conclusion (i.e. logical OR)." Rule bodies may contain "other rule invocations". — [Datomic query reference](https://docs.datomic.com/query/query-data-reference.html)
- Pull reverse navigation: "An underscore prefix (`_`) on the name part of an attribute ident causes the attribute to be navigated in reverse." Works only on ref attributes. — [Datomic pull](https://docs.datomic.com/query/query-pull.html)
- Pull recursion: a number bounds depth ({:person/friends 6}); "..." is unbounded; cycle rule: "If a recursive subselect encounters an entity that it has already seen, it will not apply the pattern, instead returning only the `:db/id` of the entity." — [Datomic pull](https://docs.datomic.com/query/query-pull.html)
- Pull returns "the first 1000 values for a cardinality-many attribute" by default. — [Datomic pull](https://docs.datomic.com/query/query-pull.html)
- EAVT and VAET together let Datomic navigate entity relationships in both directions without a second inverse attribute (paraphrase from a search snippet of this page, not re-fetched). — [Datomic index model](https://docs.datomic.com/indexes/index-model.html)
- as-of: "Returns the value of the database as of some point t, inclusive." history: "Returns a special database containing all assertions and retractions across time." — [Datomic Clojure API](https://docs.datomic.com/clojure/)

### Inferences
- A traversal step out(label) is one EAVT prefix read [e a]; in(label) is one VAET prefix read [v a]; both(any label) is [e] plus [v]. Multi-hop traversal is N sequential range reads per frontier vertex, made cheap only because the segments are already in the peer's memory. On a cold cache each hop is 1-2 blob fetches of ~50 KB.
- Recursion (rules, pull "...") is evaluated in the peer by repeated index lookups; there is no server-side transitive closure and no reachability index. The fetched query reference does not show a recursive rule example, but rule bodies may invoke rules, and recursive rules are standard Datalog.
- The design assumes long-lived readers with large warm caches (the docs' example is a 2 GB object cache per 4 GB process). A library used from short-lived processes (for example Lambda) would pay the root, directory and leaf fetches on almost every request and would also have to replay the log tail since the last index build to construct a live index.

### Gaps
- Entity API reverse navigation (:ns/_attr on an entity) is not described on any page fetched; only pull's reverse lookup is sourced.
- How the query engine picks an index for a data pattern is not documented (only that range predicates use AVET).
- No fetched Datomic page shows a recursive rule; recursion support is stated only indirectly.

## 5. How do XTDB, Datahike, Datalevin, Asami (and DataScript) differ in index choice and storage?

### Takeaway
The triple-based systems (all except XTDB 2.x, which is columnar) keep 2-4 sort orders of the same triples; none keeps all six. They split into (a) Datomic-style immutable trees of blobs over a KV store (Datahike, Asami durable), (b) mutable local ordered KV with one key per index entry (XTDB 1.x on RocksDB/LMDB, Datalevin on LMDB), and (c) columnar LSM files on object storage (XTDB 2.x). Asami, the explicitly graph-oriented one, uses three cyclic rotations (SPO, POS, OSP), which is enough for any combination of bound positions.

### Cited Findings

Asami (graph-oriented)
- "A graph database, for Clojure and ClojureScript." Schemaless; "follows an _Open World Assumption_ model, in the same way that RDF does." — [Asami README](https://github.com/quoll/asami)
- In-memory: "It is implemented as 3 maps. Each map is a 3 level nested map, with the bottom level being a set." Shapes {S {P #{O}}}, {P {O #{S}}}, {O {S #{P}}}. "The reason for these 3 indexes is that they permit any combination of subject, predicate and object to be looked up." — [Asami wiki, Code Layout](https://github.com/threatgrid/asami/wiki/Dev:-1.-Code-Layout)
- "It is possible to skip the _OSP_ index, and instead calculate its values from the _SPO_ index" (predicate lists are usually short); kept because "this scheme is easy to maintain and very fast." — [Asami wiki, Code Layout](https://github.com/threatgrid/asami/wiki/Dev:-1.-Code-Layout)
- With a transaction element T, full coverage would need SPOT, POST, OSPT, TSPO, TPOS, TOSP; "6 indexes is a lot, but fortunately, there is no real need for all of these, so the last 2 can be dropped." — [Asami wiki, Code Layout](https://github.com/threatgrid/asami/wiki/Dev:-1.-Code-Layout)
- Durable store (source code): index tuples [s p o stmt-id], [p o s stmt-id], [o s p stmt-id] in files named "eavt", "avet", "veat", plus a flat transaction file "teav" with [tx-id s p o]; roots per index (:r-spot :r-post :r-ospt :r-pool) kept in the transaction record. — [asami/durable/graph.cljc](https://raw.githubusercontent.com/quoll/asami/main/src/asami/durable/graph.cljc)
- Durable design: values interned in a data pool and referenced by 64-bit ids, so "all triples will be stored as a set of 3 numbers" plus a 64-bit metadata word (40-bit triple id, 24-bit transaction number); each triple is 32 bytes; each AVL tree node references a block of up to 256 triples (about 8 kB). — [Asami Storage Whitepaper](https://github.com/threatgrid/asami/wiki/Dev:-4.-Storage-Whitepaper)
- Blocks are write-once; modifying a node copies it and its ancestors up to a new root; "Adopting the new root as the latest committed transaction is an atomic operation." Planned block backends include S3 and RDBMS; implemented: memory-mapped files. — [Asami Storage Whitepaper](https://github.com/threatgrid/asami/wiki/Dev:-4.-Storage-Whitepaper)
- Graph features: "A property (or attribute) is treated as transitive if it is followed by a `+` or a `*` character." "Supports fast graph traversal operations, such as transitive closures, and can identify subgraphs." — [Asami README](https://github.com/quoll/asami)
- Transitive patterns are resolved by a dedicated path (get-transitive-from-index) in the graph implementation, with worst-case count estimates. — [asami/durable/graph.cljc](https://raw.githubusercontent.com/quoll/asami/main/src/asami/durable/graph.cljc)

XTDB 1.x (formerly Crux)
- "Unbundled": Kafka (or JDBC) holds the transaction log and document store; each node builds local indexes in RocksDB or LMDB. "The main transaction log contains only hashes and is immutable." — [XTDB 1.x, What is XTDB](https://v1-docs.xtdb.com/concepts/what-is-xtdb/)
- Key layouts in the KV index store (from encode functions): AV [attr, value]; AVE [attr, value, entity]; AE [attr, entity]; ECAV [entity, content-hash, attr, value]; bitemporal [entity, valid-time, tx-id, tx-time] to content-hash, plus a z-order (Morton) variant; per-attribute stats with HyperLogLog. — [xtdb 1.x index_store.clj](https://raw.githubusercontent.com/xtdb/xtdb/1.x/core/src/xtdb/kv/index_store.clj)
- "every node kept a local copy of the indices it needed to serve queries, using an on-disk K/V store" — [XTDB dev diary Feb 2024](https://xtdb.com/blog/dev-diary-feb-24)
- XTDB "only indexes top-level attributes in a document". Versus Datomic: Datomic keeps a global index that peers fetch lazily from shared storage; each XTDB node holds the full database locally. Queries are not distributed and data is not sharded. — [XTDB 1.x FAQ](https://v1-docs.xtdb.com/resources/faq/), [What is XTDB](https://v1-docs.xtdb.com/concepts/what-is-xtdb/)

XTDB 2.x
- Columnar engine "built on Apache Arrow" over "commodity object storage (e.g. S3)"; "separates storage and compute"; a single leader per database processes transactions serially. — [XTDB 2.x, What is XTDB](https://docs.xtdb.com/intro/what-is-xtdb.html)
- Primary index is an LSM tree: transactions "are written as quickly as possible to the lowest 'level' of the tree", then compacted into sorted Arrow files at deeper levels; "In XT, we don't ever throw data away". — [XTDB dev diary Feb 2024](https://xtdb.com/blog/dev-diary-feb-24)
- Remote storage "Maintains an local-disk cache and in-memory cache of the working set." — [XTDB storage config](https://docs.xtdb.com/ops/config/storage.html)

Datahike
- "a durable Datalog database with Datomic-compatible APIs and git-like semantics"; "Read scaling without database connections—readers access persistent indices directly." — [Datahike README](https://github.com/replikativ/datahike)
- Index built on persistent-sorted-set, "a functionally persistent sorted set optimized for database indices"; chosen over the hitchhiker tree because "we prefer optimal read performance". "You create new nodes that share structure with the old ones". — [Why we built Datahike](https://datahike.io/notes/why-we-built-datahike/)
- Index names :eavt, :aevt, :avet (plus temporal variants when history is kept): search-snippet level, from [Datahike API docs](https://cljdoc.org/d/io.replikativ/datahike/0.6.1584/api/datahike.api), not fetched.
- Backends via konserve: File, LMDB, RocksDB, Memory, JDBC, Redis, S3, GCS, Azure Blob, DynamoDB, IndexedDB. For files: "Each immutable index fragment stored as an individual file." — [Datahike storage backends](https://raw.githubusercontent.com/replikativ/datahike/main/doc/storage-backends.md)
- Writer model: "a connection owns its branch head and serializes commits through it"; with shared ownership, fenced head writes protect the branch on backends with conditional writes. — [Datahike storage backends](https://raw.githubusercontent.com/replikativ/datahike/main/doc/storage-backends.md)
- konserve-dynamodb is the one concrete blobs-on-DynamoDB implementation found: small values are single items; "Enabled oversized blobs are stored as immutable 300 KiB fragments plus a versioned manifest at their logical key." "Conditional writes compare the prior physical metadata token". Fragment staging uses "`BatchWriteItem` requests of at most 25 items"; multi-key atomic operations use TransactWriteItems, limited to 100 logical keys; consistent read is configurable and defaults to eventual; batched reads "do not provide an atomic snapshot." — [konserve-dynamodb](https://github.com/replikativ/konserve-dynamodb)

Datalevin
- Built on a fork of LMDB; mutable, no history: "when data are deleted, they are gone." — [Datalevin README](https://github.com/juji-io/datalevin)
- Two triple indexes, :eav and :ave. Attributes are in AVE by default; ":db/noindex true" omits one. — [Datalevin query doc](https://raw.githubusercontent.com/juji-io/datalevin/master/doc/query.md)
- Nested storage: "we store the head elements only once, by treating them as keys"; "essentially it is a two level nested B+ trees of B+ trees"; "This nested triple storage results in about 20% space reduction." — [Datalevin query doc](https://raw.githubusercontent.com/juji-io/datalevin/master/doc/query.md)
- Reverse refs use AVE, not a VAE index: a reverse reference "looks up `(:a/ref, ?f)` in the AVE index to find each entity `?e` that points to it." — [Datalevin query doc](https://raw.githubusercontent.com/juji-io/datalevin/master/doc/query.md)
- Counts for the cost-based planner come from the index itself: "The B+tree maintains subtree counts during writes, so range counts take O(log n) time."; "Counting the postings for one attribute and one bound value gives the exact fanout for that key." — [Datalevin query doc](https://raw.githubusercontent.com/juji-io/datalevin/master/doc/query.md)
- Merge scan "uses one EAV cursor to obtain all requested values for each entity." "Our planner generates left-deep join trees." — [Datalevin query doc](https://raw.githubusercontent.com/juji-io/datalevin/master/doc/query.md)

DataScript (in-memory)
- Three sorted sets EAVT, AEVT, AVET: "Every index contains all datoms of current DB, meaning all three indexes are the same set sorted differently." No history. Each is an immutable persistent B+ tree (BTSet). "Entity is just a convenient interface to `EAVT` index." — [Tonsky, DataScript internals](https://tonsky.me/blog/datascript-internals/)
- Conflict: current API docs say AVET covers only refs, :db/unique and :db/index attributes (search snippet of [datascript.core 1.4.0](https://cljdoc.org/d/datascript/datascript/1.4.0/api/datascript.core), not fetched), versus the older internals post saying all three hold all datoms.
- No VAET in DataScript; a community workaround scans AVET per candidate ref attribute (search-snippet level, not fetched). — [gist by refset](https://gist.github.com/refset/93d1580cf534d1439b8634dabaa6172a)

### Inferences
- On the DataScript AVET conflict: the internals post is old, so the API docs are probably the current behaviour (my judgement).
- Three cyclic rotations (SPO, POS, OSP) make every subset of bound positions a key prefix of one index: S, SP, SPO from SPO; P, PO from POS; O, OS from OSP. The other three permutations of a hexastore only add alternative sort orders of the unbound remainder (useful for merge joins), not new lookup capability. This follows from Asami's stated rationale; the hexastore comparison is mine.
- Datomic's set is the same idea with a different cut: EAVT (= SPO), AVET (= POS, opt-in in Pro), VAET (= OPS, refs only), plus AEVT (= PSO) as the column order. Datalevin and DataScript show that a reverse-edge index led by the target can be dropped when the edge label is always known, because POS with (label, target) bound already yields the sources. A target-led index is needed only for "all in-edges regardless of label".
- Systems with one key per index entry (XTDB 1.x, Datalevin) all sit on a local ordered KV store where a key write costs microseconds and has no per-item price. None of the surveyed systems writes one remote, individually billed item per index entry. On DynamoDB that pattern is a different cost regime (see section 7).
- Datalevin's nested layout (head stored once, tails as sorted duplicates) is structurally the same as a DynamoDB item collection: partition key = head (e.g. vertex id), sort key = tail. Analogy is mine.

### Gaps
- No Datomic-inspired system was found that stores one DynamoDB item per datom/index entry, so there is no prior art here for the per-item design from this family.
- The konserve-dynamodb key schema and item attribute layout are not described on its README.
- XTDB 2.x on-disk layout: a search snippet (source page not identified) calls the primary index a hash-oriented, distributed "LSM trie" of Arrow files per table; the fetched dev diary says LSM tree. Not confirmed from a fetched primary page.
- Asami's durable resolver logic (which index for which pattern) was not read.

## 6. What are the documented costs/limits (DynamoDB capacity guidance for Datomic, item size 400 KB vs segment size)?

### Takeaway
Datomic's guidance is coarse: spend at least as much on DynamoDB throughput as on the transactor instance, starting at a few hundred to ~1,500 RCU and 125-750 WCU, with 1,000+ WCU for imports. Segments (~50 KB) sit far below the 400 KB item limit. Stated scale limits are soft: performance degrades beyond about 10 billion datoms.

### Cited Findings

Datomic guidance (Pro on DynamoDB)
- "As a first rule of thumb, spend at least as much money on read+write capacity as you do on the transactor instance." Split the budget evenly between read and write. — [capacity](https://docs.datomic.com/operation/capacity.html), [storage](https://docs.datomic.com/operation/storage.html)
- Starter settings (read / write / write concurrency): m3.medium 250 / 125 / 2; m3.large 500 / 250 / 2; m3.xlarge 1200 / 600 / 3; c3.xlarge 1500 / 750 / 4. — [Datomic capacity planning](https://docs.datomic.com/operation/capacity.html)
- "For the fastest imports, you will want DDB writes set to 1000 or more." — [Datomic capacity planning](https://docs.datomic.com/operation/capacity.html)
- If StoragePutMsec max exceeds one second, the storage library may eventually fail a write and kill the transactor; if reads are throttled, expand memcached; alarm on ThrottledRequests. — [Datomic capacity planning](https://docs.datomic.com/operation/capacity.html)
- datomic.ddbRequestTimeout defaults to "1000 milliseconds." — [Datomic storage services](https://docs.datomic.com/operation/storage.html)
- index-parallelism defaults to 1, up to 8 with a scalable storage service; only part of the job parallelises. — [Datomic capacity planning](https://docs.datomic.com/operation/capacity.html)
- Pro: "While there is no explicit limit, database performance will degrade beyond approximately 10 billion total datoms." Cloud: "There is no hard limit on the size of an individual Datomic database." — [Datomic FAQ](https://www.datomic.com/faq.html)
- "Strings are limited to 4096 characters in Cloud and Datomic Local." Schema elements must be fewer than 2^20 (page text rendered "220", superscript lost). — [Datomic schema reference](https://docs.datomic.com/schema/schema-reference.html)
- Datomic Local limits a transaction to 10^5 datoms (search-snippet level, page not fetched). — [Datomic Local docs](https://docs.datomic.com/datomic-local.html)
- Large unstructured data (BLOBs, media) is a poor fit. — [Datomic FAQ](https://www.datomic.com/faq.html)

DynamoDB numbers the comparison rests on
- "We have also increased the maximum item size to 400KB." (2014-10-08) — [AWS announcement](https://aws.amazon.com/about-aws/whats-new/2014/10/08/amazon-dynamodb-now-supports-json-document-data-structure-and-large-items/)
- Reads: one read unit = one strongly consistent read of an item up to 4 KB; eventually consistent = one-half; transactional = two. Sizes round up to the next 4 KB per item for GetItem/BatchGetItem; for Query the total size of all items returned is summed, then rounded up. — [DynamoDB read and write operations](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/read-write-operations.html)
- Writes: one write unit per 1 KB, rounded up per item; transactional writes cost two write units per 1 KB. A failed conditional write still consumes write units. — [DynamoDB read and write operations](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/read-write-operations.html)
- BatchGetItem up to 100 items; BatchWriteItem up to 25 items (no updates). — [DynamoDB read and write operations](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/read-write-operations.html)
- Default table quota: 40,000 read and 40,000 write units per table (adjustable); 20 GSIs per table. — [DynamoDB quotas](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ServiceQuotas.html)

### Inferences
- A full 50 KB segment costs about 50 WCU to write and 13 RCU to read strongly consistent (6.5 eventually consistent). Arithmetic from the figures above.
- The 125-750 WCU starter range therefore corresponds to only about 2.5-15 full-segment writes per second. This is consistent with a design where the foreground path writes roughly one small log item per transaction and segment writes come in background bursts.
- Datomic does not use the extra headroom up to 400 KB. Smaller segments mean less rewrite per changed datom and finer cache granularity; the docs never tie segment size to the DynamoDB limit.

### Gaps
- The 400 KB limit and the TransactWriteItems limits (100 items / 4 MB) were not on the quotas page fetched; 400 KB is sourced from the 2014 announcement, and the 100-item figure only indirectly via konserve-dynamodb.
- No Datomic guidance for on-demand capacity mode was found; starter figures use long-obsolete instance types.
- No published cost per datom or per transaction on DynamoDB.

## 7. Implications for a property-graph DB on DynamoDB: per-item index entries versus segment/blob indices

### Takeaway
No source addresses this directly; this section is my analysis from the facts above. Datomic's blob design minimises item count and scan cost but requires a single serial writer, a background indexer, garbage collection and long-lived caching readers. A per-item design gets DynamoDB's native per-item concurrency and cheap point reads and writes, at the price of one billed write per index entry per sort order, which is exactly why the number of sort orders must be kept small.

### Cited Findings
- Inputs used below (all cited in sections 1, 3, 4 and 6): segments up to ~50 KB with 1,000-20,000 datoms; at least 3 copies per datom, up to 5; tree three levels deep; roots updated by conditional put; about one storage write per transaction on the foreground path; memory index 32 MB threshold / 512 MB max; cache miss costs 1-2 segment fetches; DynamoDB units of 4 KB per read unit and 1 KB per write unit, transactional writes at double cost; Query billed on summed size. — [capacity](https://docs.datomic.com/operation/capacity.html), [ACID](https://docs.datomic.com/transactions/acid.html), [index model](https://docs.datomic.com/indexes/index-model.html), [DynamoDB read and write operations](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/read-write-operations.html)
- VAET holds only ref datoms; AVET is opt-in in Pro. — [index model](https://docs.datomic.com/indexes/index-model.html)
- Three rotations (SPO, POS, OSP) cover any combination of bound S/P/O; with a transaction element T added, four of the six orders are kept (SPOT, POST, OSPT, TSPO) and TPOS, TOSP are dropped. — [Asami wiki](https://github.com/threatgrid/asami/wiki/Dev:-1.-Code-Layout)
- Reverse edges can be served from (label, target) to source when the label is known. — [Datalevin query doc](https://raw.githubusercontent.com/juji-io/datalevin/master/doc/query.md)
- Blobs over 400 KB on DynamoDB need fragmenting plus a manifest and offline fragment collection. — [konserve-dynamodb](https://github.com/replikativ/konserve-dynamodb)

### Inferences

Writes
- Segment design: the foreground cost is about one log item per transaction regardless of how many indices exist; index maintenance is deferred and amortised. But re-indexing rewrites every touched leaf whole (up to ~50 WCU each) plus its directory path and root, so scattered updates have high write amplification, and superseded nodes must later be deleted (also billed).
- Per-item design: each index entry is one write, about 1 WCU if under 1 KB, 2 WCU if written inside TransactWriteItems. An edge kept in out-order and in-order is 2 items, so 2 WCU, or 4 WCU transactional. Every additional sort order or GSI adds one write per edge. A hexastore (6 orders) would cost 6 writes per edge; Datomic's own choice is 2 full orders plus 2 partial ones.
- Write cost per-item is proportional to (entries x sort orders) and is paid synchronously. This is the "item explosion" to avoid, and Datomic's answer is to restrict which facts enter which order (VAET for refs only, AVET opt-in), not to add orders per query shape.

Reads
- Range scans: a segment yields 1,000-20,000 compressed datoms for 6.5-13 RCU. Per-item, a Query returns 4 KB per RCU (8 KB eventually consistent), so around 40-80 items of 100 bytes per RCU. Blobs are roughly one to two orders of magnitude cheaper per entry scanned, because of compression and no per-item overhead.
- Point lookups and low-degree hops: per-item costs 0.5-1 RCU and one round-trip. A cold blob read costs up to three fetches (root, directory, leaf) and 6.5-13 RCU for the leaf alone to obtain one edge. Blobs win only with a warm cache.
- Supernodes: per-item supports paging and sort-key range conditions natively within an item collection. A blob design must fetch whole leaves but handles very large adjacency ranges efficiently.

Item count
- Per-item: items = entries x sort orders (billions of items for billions of edges; DynamoDB tables have no item-count limit, cost is in storage and writes). Blob: roughly 3-4 orders of magnitude fewer items, plus garbage awaiting GC.

Consistency and concurrency
- Blob design: serialisable transactions and consistent point-in-time snapshots for free (immutable root), but one global writer per database and a CAS hot spot on the root item. Needs a transactor-like process, indexer and GC: operationally a database server, not a library.
- Per-item design: writers are independent; atomicity across the 2-4 items of one edge needs TransactWriteItems (double write cost, bounded transaction size) or an idempotent repair scheme; multi-hop traversals read without a snapshot, so they can observe concurrent changes mid-traversal. No history or as-of unless designed in.

Design pointers that follow from the survey
- Minimum index set for Gremlin-style steps, by analogy with EAVT/VAET/AEVT/AVET: (1) vertex-led order: vertex, then label/direction, then neighbour, for properties and out-edges; (2) target-led order for in-edges, edges only; (3) optional label-led order for label scans, which could be a sparse GSI; (4) optional property-value order, opt-in per property key as Datomic Pro does with :db/index.
- A hybrid is possible: per-item entries for edges (write concurrency, cheap hops), blob/chunk items only where scans dominate (for example packed adjacency chunks for supernodes), with the 400 KB limit as the chunk bound. Asami's 256-triple blocks and Datomic's 50 KB segments are two existing chunk-size choices.
- Datalevin-style counts (fan-out per (label, vertex)) are what a traversal planner needs to order steps; Datomic has no optimiser and relies on clause order. On DynamoDB, counts would be separate counter items or attributes, at extra write cost.

### Gaps
- No measured comparison of per-item versus blob index designs on DynamoDB was found; all numbers above are arithmetic from documented unit sizes.
- Real compressed bytes per datom/edge, and therefore the true scan-cost ratio, depend on value sizes and are not published.
- Hexastore and Houlihan's materialised-graph pattern are outside this note's scope (other researchers); comparisons to them here are inference only.
