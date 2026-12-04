# Rick Houlihan's DynamoDB graph modelling: adjacency list and "materialized graph" pattern

Source legend used below:
- DOCS-NOW = current AWS developer guide page (prose changed on 2026-08-03 per the document history; "rewritten" is my conclusion from comparing it with DOCS-OLD): https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-adjacency-graphs.html
- DOCS-OLD = original prose, awsdocs GitHub snapshot: https://github.com/awsdocs/amazon-dynamodb-developer-guide/blob/master/doc_source/bp-adjacency-graphs.md
- DOCS-IMG = the page's table diagrams (unchanged originals; I read the PNGs directly)
- S17 = re:Invent 2017 DAT403 deck, slide transcript via Wayback: http://web.archive.org/web/20240418204715/https://www.slideshare.net/AmazonWebServices/advanced-design-patterns-for-amazon-dynamodb-dat403-reinvent-2017
- S18 = re:Invent 2018 DAT401 deck, slide transcript via Wayback: http://web.archive.org/web/20220622160821/https://www.slideshare.net/AmazonWebServices/amazon-dynamodb-deep-dive-advanced-design-patterns-for-dynamodb-dat401-aws-reinvent-2018pdf

Verification level: docs prose, docs images, both slide transcripts, the Serverless Chats transcript, the labs source and READMEs were read directly. No spoken transcript of any re:Invent talk could be retrieved (see Gaps), so nothing below is a quote from the talks' audio.

## 1. What exactly is the "materialized graph pattern" (table layout, PK/SK/GSI, example items)?

### Takeaway
It is one table partitioned on node ID, with one "self" item per node plus one item per outgoing edge, an overloaded `Data` attribute, two write-sharded GSIs (by `Data` and by type/target) and a reserved "projection" attribute for precomputed graph results. It appears as a single slide (slide 60) in the 2017 DAT403 deck and as a docs section whose diagrams date from Dec 2017; it is not in the 2018 DAT401 slides.

### Cited Findings

Where it appears
- 2017 DAT403 deck, slide 60, titled "Adjacency lists and materialized graphs". It is the only graph slide in the 66-slide deck; it sits after the hierarchical-data slides (57-59) and before the Audible case study (61). — [S17](http://web.archive.org/web/20240418204715/https://www.slideshare.net/AmazonWebServices/advanced-design-patterns-for-amazon-dynamodb-dat403-reinvent-2017)
- Slide 60 bullets, verbatim: "Partition table on node ID, add edges to define adjacency list • Define a default edge for every node type to describe the node itself • Use partitioned GSIs to query large nodes (dates, places, etc.) • Use Dynamo DB Streams/Lambda/EMR for graph query projections • Neighbor entity state • Subtree aggregations • Breadth first search • Node ranking". — [S17](http://web.archive.org/web/20240418204715/https://www.slideshare.net/AmazonWebServices/advanced-design-patterns-for-amazon-dynamodb-dat403-reinvent-2017)
- 2018 DAT401 abstract still promises "scalable graph processing with materialized queries", but no slide text in the 66-slide deck mentions graph, node, edge or adjacency list. Slides 38-46 are: version history, transactions API, "DynamoDB Table Schema", "Reverse Lookup GSI", hierarchical data; then the GetMeThat delivery-service model and the Audible example. — [S18](http://web.archive.org/web/20220622160821/https://www.slideshare.net/AmazonWebServices/amazon-dynamodb-deep-dive-advanced-design-patterns-for-dynamodb-dat401-aws-reinvent-2018pdf)
- DAT401's image-only slide "DynamoDB Table Schema" (Configuration Management Service example) is an adjacency-list layout without the name: table "CM Data" with a "Reverse" index tab; `contact_N` partitions hold one item per `resolver_N` ("De-normalized Contacts"); `resolver_N` partitions hold one item per configuration-item UUID plus a `metadata` item. The entity diagram before it shows Resolver Group "Notifies" Contact and "Owns" Configuration Item, both many-to-many. — [slide image](http://web.archive.org/web/20220622160821im_/https://image.slidesharecdn.com/amazon-dynamodb-deep-dive-adva-6198eeb3-f4e5-455b-b7de-b6bf6bd2bf38-1013877029-181128214501/95/amazon-dynamodb-deep-dive-advanced-design-patterns-for-dynamodb-dat401-aws-reinvent-2018pdf-44-1024.jpg?cb=1543441533); [attendee photo list](https://github.com/scHarvey/re-invent2018/blob/master/tue/dat401.md)
- Two independent attendee note sets of DAT401 contain no graph section either (only the abstract mentions graph). — [chrishic notes](https://github.com/chrishic/AWS-reinvent-2018/blob/master/11_27-tues/DAT401-Amazon_DynamoDB_Deep_Dive.md); [scHarvey notes](https://github.com/scHarvey/re-invent2018/blob/master/tue/dat401.md)
- The 2019 deck DAT334 (Houlihan, Shriver, Yoder) has a slide titled "Adjacency lists" (title is the only extractable text); the word "graph" does not occur in the PDF text. — [DAT334 PDF](https://d1.awsstatic.com/events/reinvent/2019/REPEAT1_Advanced_design_patterns_for_Amazon_DynamoDB_DAT334-R1.pdf)
- A 2019 DAT403 write-up (slides used with Houlihan's permission) covers no adjacency-list or graph material. — [Jeremy Daly](https://jeremydaly.com/takeaways-from-dynamodb-deep-dive-advanced-design-patterns-dat403/)
- The developer guide section "Materialized graph pattern" sits on the page "Best practices for managing many-to-many relationships", after "Adjacency list design pattern". — [DOCS-NOW](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-adjacency-graphs.html)

2017 slide layout (S17, slide 60; flattened slide text, so cell boundaries are my reading)
- Table: primary key `Node` + `Type`; attributes `Target`, `Data`, `GSIkey`, `Projection`. — [S17](http://web.archive.org/web/20240418204715/https://www.slideshare.net/AmazonWebServices/advanced-design-patterns-for-amazon-dynamodb-dat403-reinvent-2017)
- Example rows: node 1 = (`Person`, target 1, "Jason Bourne", GSIkey `HASH(Person.Data)`, projection "Edge/spanning tree rollups"), (`Birthdate`, target 2, "20170418"), (`Birthplace`, target 3, "Finland"); node 2 = (`Date`, 2, "20170418", GSIkey `HASH(Data)`, projection "(Summary Stats)"); node 3 = (`Place`, 3, "Finland"); node 4 = (`Person`, 4, "John Doe") with the same Birthdate/Birthplace edges. — [S17](http://web.archive.org/web/20240418204715/https://www.slideshare.net/AmazonWebServices/advanced-design-patterns-for-amazon-dynamodb-dat403-reinvent-2017)
- Two GSIs, both with `GSIkey` = "0-N": one lists `Data, Target, Type, Node, Projection`, the other `Type, Target, Data, Node, Projection`. — [S17](http://web.archive.org/web/20240418204715/https://www.slideshare.net/AmazonWebServices/advanced-design-patterns-for-amazon-dynamodb-dat403-reinvent-2017)

Docs layout (DOCS-IMG, transcribed literally)
- Table header: "PK (NodeId)", "SK (TypeTarget, GSI 2 SK)"; attributes "Data" (labelled "Data (GSI1 SK)" on one row), "GSI PK", "Graph Projections" (content shown only as "..."). — [table image](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/images/1513869910203-418.png)
- Items, as (PK | SK | Data | GSI PK):
  - 1 | `DATE|2|BIRTH` | 1980-12-19 | Hash(Person.Data)
  - 1 | `PERSON|1` | John Doe | Hash(Person.Data)
  - 1 | `PERSON|5|FRIEND` | Jane Smith | Hash(Person.Data)
  - 1 | `PLACE|4|BIRTH` | USA|Texas|Austin | Hash(Person.Data)
  - 1 | `SKILL|6` | Java Developer|Senior | Hash(Person.Data)
  - 2 | `DATE|2` | 1980-12-19 | 0
  - 3 | `PLACE|3` | UK|England|London | 0
  - 4 | `PLACE|4` | USA|Texas|Austin | 0
  - 5 | `DATE|2|BIRTH` | 1980-12-19 | Hash(Person.Data)
  - 5 | `PERSON|5` | Jane Smith | Hash(Person.Data)
  - 5 | `PERSON|1|FRIEND` | John Doe | Hash(Person.Data)
  - 5 | `PLACE|3|BIRTH` | UK|England|London | Hash(Person.Data)
  - 5 | `SKILL|7` | Guitar|Advanced | Hash(Person.Data)
  - 6 | `SKILL|6` | Java Developer | 0
  - 7 | `SKILL|7` | Guitar | 0
  — [table image](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/images/1513869910203-418.png)
- GSI 1: partition key "GSI PK" = "0-N", sort key "GSI 1 SK (Data)"; projected NodeID, TypeTarget, Graph Projections. Example: Data "1980-12-19" returns node 2 (`DATE|2`) and nodes 1 and 5 (`DATE|2|BIRTH`); "Jane Smith" returns node 5 (`Person|5`) and node 1 (`Person|5|FRIEND`). — [GSI 1 image](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/images/1513852802235-256.png)
- GSI 2: partition key "GSI PK" = "0-N", sort key "GSI 2 SK (TypeTarget)"; projected NodeID, Data. Example: `PERSON|1|FRIEND` returns node 5; `SKILL|6` returns node 6 ("Java Developer") and node 1 ("Java Developer|Senior"). — [GSI 2 image](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/images/1513852905360-671.png)
- Original prose: "a graph data structure that is defined by a set of data partitions containing the items that define the edges and nodes of the graph. Edge items contain a `Target` and a `Type` attribute. These attributes are used as part of a composite key name \"TypeTarget\" to identify the item in a partition in the primary table or in a second global secondary index." — [DOCS-OLD](https://github.com/awsdocs/amazon-dynamodb-developer-guide/blob/master/doc_source/bp-adjacency-graphs.md)
- Original prose: the first GSI "is built on the `Data` attribute", which "uses global secondary index-overloading ... to index several different attribute types, namely `Dates`, `Names`, `Places`, and `Skills`. Here, one global secondary index is effectively indexing four different attributes." — [DOCS-OLD](https://github.com/awsdocs/amazon-dynamodb-developer-guide/blob/master/doc_source/bp-adjacency-graphs.md)

Conflicts between sources (do not merge)
- DOCS-NOW prose gives keys as `Person-1`, `Friend-Person-2`, `Skill-DynamoDB` and says "The second global secondary index uses `TypeTarget` as its partition key". The images on the same page show `PERSON|5|FRIEND`-style keys and `TypeTarget` as the GSI *sort* key under a sharded "0-N" partition key. — [DOCS-NOW](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-adjacency-graphs.html); contradicted by [GSI 2 image](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/images/1513852905360-671.png)
- The rewrite is recorded as "Materialized graph pattern for DynamoDB ... Added information about the materialized graph pattern ... including a social networking example", dated August 3, 2026. — [Document history](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DocumentHistory.html)
- The GSI 1 image disagrees with the table image on birthplaces: GSI 1 attributes `PLACE|3|BIRTH` to node 1 and `PLACE|4|BIRTH` to node 5; the table and GSI 2 say node 5 and node 1 respectively. — [GSI 1 image](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/images/1513852802235-256.png); contradicted by [table image](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/images/1513869910203-418.png)
- 2017 slide: sort key is `Type` alone with `Target` as an attribute; docs: sort key is the composite TypeTarget. — [S17](http://web.archive.org/web/20240418204715/https://www.slideshare.net/AmazonWebServices/advanced-design-patterns-for-amazon-dynamodb-dat403-reinvent-2017); [DOCS-OLD](https://github.com/awsdocs/amazon-dynamodb-developer-guide/blob/master/doc_source/bp-adjacency-graphs.md)

Adjacency list pattern (the base pattern)
- "all top-level entities (synonymous to nodes in the graph model) are represented using the partition key. Any relationships with other entities (edges in a graph) are represented as an item within the partition by setting the value of the sort key to the target entity ID (target node)." Stated advantages: "minimal data duplication and simplified query patterns". — [DOCS-NOW](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-adjacency-graphs.html)
- Example: PK = `Invoice-92551`; SK ("Sort Key (and GSI PK)") = `Invoice-92551` for the invoice's own item and `Bill-4224663`, `Bill-4224687` for "Attributes of this bill in this invoice"; bill partitions hold one self item (PK = SK = `Bill-…`). — [table image](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/images/AdjacencyLists_01.png)
- Reverse direction: "create a global secondary index on the table's sort key"; the GSI partition `Bill-4224687` then contains the bill item plus one item per invoice. — [DOCS-NOW](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-adjacency-graphs.html); [GSI image](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/images/AdjacencyLists_02.png)
- Houlihan, 2020 podcast: "Adjacency list is really a graph"; the first item in a partition has "partition key is customer ID, the sort key is the customer ID"; an edge is "an item inside of that customer's partition that's sorted on the sales rep ID"; "these edges have properties to describe those relationships". — [Serverless Chats #34](https://www.serverlesschats.com/34/)

### Inferences
- The docs diagrams are the 2017 slide design reworked within weeks: the four materialized-graph image filenames are epoch-millisecond values that decode to 2017-12-21 (10:40 to 15:25 UTC), about three weeks after re:Invent 2017.
- The docs sort key order is entity-type | target-id | edge-label (`PERSON|5|FRIEND`), so `begins_with` on the sort key can select "all edges to PERSON nodes" or "all edges to PERSON 5", but not "all FRIEND edges" without a filter. The edge label is the least significant component.
- The 2017 slide's `Type`-only sort key allows one edge per type per node (two friends would collide). The docs' composite TypeTarget fixes that; this is my reading, not a stated rationale.
- Edge items copy the target node's `Data` (name, date, place) and optionally append an edge property (`Java Developer|Senior`, `Guitar|Advanced`). So an edge property is encoded as a suffix of the denormalised target value, not as a separate indexed attribute.
- `SKILL` edges carry no edge label, so a skill node item and edges pointing to it share the same TypeTarget value (`SKILL|6`) and differ only by partition key.
- "0-N" is a write-shard number: a GSI query must be repeated for each of the N+1 shards and merged. The docs do not say this on this page.

### Gaps
- What Houlihan said aloud over slide 60 in 2017 (video https://www.youtube.com/watch?v=jzeKPKpucS0): YouTube caption fetch returned empty and transcript sites refused. A community README places it "close to the end" of the talk. — [guzmonne/dynamodb-graph](https://github.com/guzmonne/dynamodb-graph)
- Whether graph was mentioned orally in DAT401 2018 (video https://www.youtube.com/watch?v=HaEPXoXVf2k): not verified; slides and two note sets say no.
- Never explained in any source found: what `Hash(Person.Data)` means exactly, why non-person nodes get GSI PK `0`, how N is chosen, and what goes in "Graph Projections" / "Projection" beyond the labels "Edge/spanning tree rollups" and "(Summary Stats)".
- The primary-key split of the two GSIs on the 2017 slide (GSIkey+Data and GSIkey+Type is the likely reading) cannot be confirmed from flattened text. The slide-60 image URL (derived from the deck's slide-1 image URL) returned 404 both directly and through Wayback.
- DAT401's "Reverse Lookup GSI" slide image was not viewed.

## 2. How are edges, reverse edges and multi-hop/aggregated relationships materialized, and what maintains them?

### Takeaway
Edges are plain items written by the application; reverse lookup comes from a GSI, not from a second item (though the docs example also stores FRIEND in both partitions). "Materialized" refers to precomputed aggregates and query results stored back on node/edge items by Streams + Lambda and/or scheduled EMR. No source shows the code, the item format or the algorithm for those projections.

### Cited Findings
- Reverse edge via index: "To look up all invoices that contain a part of a bill, create a global secondary index on the table's sort key." — [DOCS-NOW](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-adjacency-graphs.html)
- Houlihan: without the GSI "it's a directed graph"; "if I want to create an undirected graph where both sides know what they're connected to, then I'll create a GSI and in the GSI ... I'll take the sort key and the partition key and I'll just flip them around." — [Serverless Chats #34](https://www.serverlesschats.com/34/)
- Houlihan on why the GSI rather than double writes: "there's a 100% SLA guarantee in DynamoDB that that GSI replication will absolutely occur. You can count on the fact that both of those relationships are going to get updated"; the alternative of two documents raises "What happens if I update one-half of the relationship and not the other?" — [Serverless Chats #34](https://www.serverlesschats.com/34/)
- In the docs example the friendship is stored twice anyway: `PERSON|5|FRIEND` in partition 1 and `PERSON|1|FRIEND` in partition 5. — [table image](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/images/1513869910203-418.png)
- Maintenance, 2017 slide: "Use Dynamo DB Streams/Lambda/EMR for graph query projections", listing "Neighbor entity state • Subtree aggregations • Breadth first search • Node ranking". — [S17](http://web.archive.org/web/20240418204715/https://www.slideshare.net/AmazonWebServices/advanced-design-patterns-for-amazon-dynamodb-dat403-reinvent-2017)
- Maintenance, docs (hedged wording): "you can use a scheduled Amazon EMR process to populate edges with relevant graph summary aggregations"; "To maintain some level of consistency, the design could include Amazon DynamoDB Streams and AWS Lambda to process edge updates. It could also use an Amazon EMR job to validate results on a regular interval." — [DOCS-NOW](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-adjacency-graphs.html)
- The docs workflow diagram shows: Amazon S3 → Amazon EMR → Amazon DynamoDB → DynamoDB Streams → Lambda → back to DynamoDB. — [workflow image](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/images/1513856345673-336.png)
- Target use: "commonly used in social networking applications, where the cost of a real-time query is high and the need to immediately know individual user updates is low." — [DOCS-NOW](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-adjacency-graphs.html)
- Generic Streams guidance from DAT401 2018 (attendee notes): common use case is aggregations to "offload CPU by pre-computing"; "If your load is high enough, don't use Lambda; instead, stand up a dedicated service to read the stream". — [chrishic notes](https://github.com/chrishic/AWS-reinvent-2018/blob/master/11_27-tues/DAT401-Amazon_DynamoDB_Deep_Dive.md)
- 2019: "DynamoDB streams guarantee \"at-least-once\" delivery, which means your Lambda could receive the same event twice." — [Jeremy Daly](https://jeremydaly.com/takeaways-from-dynamodb-deep-dive-advanced-design-patterns-dat403/)

### Inferences
- Multi-hop results are not stored as extra sort-key combinations. They are stored as attribute payloads ("projections") on existing items. That bounds item count at nodes + edges, at the cost of staleness and of fixing the set of materialized queries in advance.
- The Lambda must be idempotent (at-least-once delivery) and the projections are eventually consistent twice over: once for the stream consumer, once for GSI replication.
- "Neighbor entity state" is already partly materialized by the base layout: each edge item holds a copy of the neighbour's `Data`. Nothing says how those copies are refreshed when the target node changes; a stream consumer would have to find them through GSI 2.

### Gaps
- No reference code, item schema or update algorithm for the projections was found in any Houlihan or AWS source.
- No statement on deleting a node (cleaning up inbound edges) or on updating denormalised `Data` copies.

## 3. Which query types does it support, and which not?

### Takeaway
Supported at query time: one-hop outbound neighbours, inbound/reverse lookup, lookup by attribute value, and reads of precomputed aggregates. Real-time multi-hop traversal and multi-level aggregation are explicitly sent to Amazon Neptune by the docs. Variable-length paths and edge-property filtering are not addressed at all.

### Cited Findings
- Claimed uses: "high-performance neighbor entity state and edge aggregation queries for recommendation engines, social-networking applications, node rankings, subtree aggregations, and other common graph use cases." — [DOCS-NOW](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-adjacency-graphs.html)
- Attribute lookup: "You can use this single global secondary index to query for all people born on a specific date, all people in a location, or all people with a specific skill." — [DOCS-NOW](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-adjacency-graphs.html)
- Reverse lookup: "find all people who list `Person-2` as a friend by querying for `TypeTarget=Friend-Person-2`." — [DOCS-NOW](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-adjacency-graphs.html)
- Explicit limit: applications needing "real-time multiple node aggregations of second- and third-level relationships, or complex edge traversals" — "we recommend that you consider using Amazon Neptune". — [DOCS-OLD](https://github.com/awsdocs/amazon-dynamodb-developer-guide/blob/master/doc_source/bp-adjacency-graphs.md)
- Added note: "If you need to query highly connected datasets or traverse multiple nodes (multi-hop queries) with millisecond latency, consider using Amazon Neptune." — [DOCS-NOW](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-adjacency-graphs.html)
- "Breadth first search" appears only as a "graph query projection" computed by Streams/Lambda/EMR, not as a query-time operation. — [S17](http://web.archive.org/web/20240418204715/https://www.slideshare.net/AmazonWebServices/advanced-design-patterns-for-amazon-dynamodb-dat403-reinvent-2017)

### Inferences
- Access-path map for a Gremlin-like engine: `out()` = Query on table PK (optionally `begins_with` type prefix); `in()` = Query on GSI 2 by TypeTarget across shards; `has(value)` = Query on GSI 1 by `Data` across shards; each further hop = one more round of Queries from the client. This mapping is mine.
- Not supported without client work or extra indices: variable-length paths, shortest path, filtering by edge label independent of target type, filtering or range scans on edge properties (only a string suffix of `Data`), and lookups on more than one property per node (one overloaded `Data` value per item).

### Gaps
- No Houlihan statement was found on variable-length paths or edge-property predicates.
- No later Houlihan remark (2019-2024 talks, podcasts, X, MongoDB period) elaborating or retracting the graph pattern was found; two searches returned only single-table-design material. The 2020 Software Engineering Daily transcript and Serverless Chats #35 (part 2, https://www.serverlesschats.com/35/) contain no mention of graph, adjacency or Neptune.
- Search snippets say the 2019 DAT403-R and 2020 DAT402 session abstracts still list "scalable graph processing"; not verified against those sessions' slides or video. Starting points: https://aws.amazon.com/blogs/database/amazon-dynamodb-related-videos-and-slide-decks-from-aws-reinvent-2019/ and https://aws.amazon.com/blogs/database/amazon-dynamodb-session-videos-from-aws-reinvent-2020/. — [SED979](https://softwareengineeringdaily.com/wp-content/uploads/2020/01/SED979-NoSQL-Rick-Houlihan.pdf)

## 4. What did he state about scale, write amplification and item counts?

### Takeaway
Nothing quantitative for the graph pattern. The only scale device stated is GSI write-sharding for high-cardinality-fan-in nodes (dates, places, skills); cost of maintaining projections is not discussed.

### Cited Findings
- "Use partitioned GSIs to query large nodes (dates, places, etc.)". — [S17](http://web.archive.org/web/20240418204715/https://www.slideshare.net/AmazonWebServices/advanced-design-patterns-for-amazon-dynamodb-dat403-reinvent-2017)
- "use an intelligent sharding strategy to distribute item sets with large aggregations (birthdate, skill) across as many logical partitions on the global secondary indexes as are needed to avoid hot read/write problems." — [DOCS-NOW](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-adjacency-graphs.html)
- Adjacency list is credited with "minimal data duplication". — [DOCS-NOW](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-adjacency-graphs.html)
- GSI back-pressure, DAT401 slide 14: "If GSIs don't have enough write capacity, table writes will be throttled!" — [S18](http://web.archive.org/web/20220622160821/https://www.slideshare.net/AmazonWebServices/amazon-dynamodb-deep-dive-advanced-design-patterns-for-dynamodb-dat401-aws-reinvent-2018pdf)
- Neptune is described as "optimized for storing billions of relationships", with no corresponding figure for the DynamoDB pattern. — [DOCS-NOW](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-adjacency-graphs.html)

### Inferences
- Item count: one item per node plus one per directed edge (two for a symmetric edge as drawn). No per-query item explosion.
- Write amplification: with both GSIs projecting every item, each item write costs roughly three writes (table + 2 GSIs), plus any stream-driven projection updates, which fan out with the number of affected neighbours. This is arithmetic from the layout, not a sourced figure.
- The hot-partition problem moves rather than disappears: a popular target (a date, a city) concentrates in GSI sort-key ranges; sharding spreads writes but multiplies read queries by the shard count.

### Gaps
- No stated numbers for graph size, edge fan-out limits, shard count N, Lambda throughput or cost.
- No stated treatment of supernodes in the base table (a node partition with millions of edge items).

## 5. Identify the "2018 paper"

### Takeaway
No paper or whitepaper authored by Houlihan in 2017-2019 was found. The closest artifacts are the DynamoDB developer guide "Best practices" section (where the materialized graph pattern lives, diagrams dated Dec 2017) and the DAT401 2018 slide deck/video.

### Cited Findings
- An attendee's DAT401 notes end with "recently updated best practices for DynamoDB white paper", i.e. the best-practices documentation was referred to as a white paper at the 2018 talk. — [scHarvey notes](https://github.com/scHarvey/re-invent2018/blob/master/tue/dat401.md)
- The best-practices page on many-to-many relationships contains the adjacency list and materialized graph sections; no author is named. — [DOCS-NOW](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/bp-adjacency-graphs.html)
- The podcast host points to the same material: "there's a whole bunch of stuff on the Amazon website that kind of explains some of this" and "DynamoDB best practices on the AWS site". — [Serverless Chats #34](https://www.serverlesschats.com/34/)
- The DAT401 deck is a 66-slide PDF by "Rick Houlihan, Principal Technologist, NoSQL", posted Nov 28, 2018. — [S18](http://web.archive.org/web/20220622160821/https://www.slideshare.net/AmazonWebServices/amazon-dynamodb-deep-dive-advanced-design-patterns-for-dynamodb-dat401-aws-reinvent-2018pdf)
- The current materialized-graph prose is not the original. The document history records "Added information about the materialized graph pattern ..." on August 3, 2026, yet the section already existed in the archived docs repository with different wording. — [Document history](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/DocumentHistory.html); [DOCS-OLD](https://github.com/awsdocs/amazon-dynamodb-developer-guide/blob/master/doc_source/bp-adjacency-graphs.md)

### Inferences
- "The 2018 paper" most plausibly means the developer guide best-practices section as it stood in 2018. The match between its diagrams and 2017 slide 60 (same node/edge/Data/GSIkey/projection design, image timestamps three weeks after the talk) makes Houlihan's authorship or direct influence likely, but no source states it.
- For citation, use DOCS-OLD plus the images; the current prose contradicts the diagrams.

### Gaps
- Docs authorship is unattributed; I found no 2017-2019 document-history entry for the best-practices section (one summarising fetch plus a text grep of the page, both empty), so its publication date is inferred from image filenames only. Earliest Wayback capture of the page is 2019-07-09.
- A LinkedIn article by Houlihan ("Why 'Born in the Cloud' NoSQL Services will win") surfaced in search but was not read; its date and relevance are unverified.

## 6. Which AWS reference implementations exist for graph on DynamoDB?

### Takeaway
AWS publishes a hands-on lab for the adjacency list pattern and an (older) JanusGraph/Titan storage backend that runs Gremlin over DynamoDB. No AWS reference implementation of the materialized graph pattern itself (projections via Streams/Lambda) was found.

### Cited Findings
- amazon-dynamodb-labs, "Exercise 7: Adjacency Lists": table `InvoiceAndBills`, keys `PK` (HASH) and `SK` (RANGE), IDs prefixed `I#`, `B#`, `C#`; one GSI `GSI_1` with `SK` as its only key ("Allows for reverse lookup to the related entity"), projection ALL. Queries: by invoice on the table; by customer or bill on `GSI_1`. — [amazon-dynamodb-labs source](https://github.com/aws-samples/amazon-dynamodb-labs/tree/master/content/design-patterns/ex7adjlists)
- The same exercise is in the re:Invent 2018 workshop DAT404-R1 (slides 70-75: "Easily model many-to-many relationships • Without excessive data duplication"; table keys `ID` and `Item (GSI-PK)`). — [DAT404-R1 deck](http://web.archive.org/web/20240205115935/https://www.slideshare.net/AmazonWebServices/advanced-design-patterns-for-amazon-dynamodb-workshop-dat404r1-aws-reinvent-2018)
- awslabs "Amazon DynamoDB Storage Backend for JanusGraph" (successor of the 2015 Titan backend): "Full graph traversals with rate limited table scans", "Flexible data model allows configuration between single-item and multiple-item model based on graph size and utilization", "JanusGraph 0.2.0 and TinkerPop 3.2.6 compatibility". It is a generic key-column-value store under JanusGraph, not Houlihan's pattern. — [awslabs repo](https://github.com/awslabs/dynamodb-janusgraph-storage-backend)
- Community implementation credited to the 2017 talk: guzmonne/dynamodb-graph. Table `Node` (HASH) + `Type` (RANGE); GSIs `ByType` (`GSIK`, `Type`) and `ByData` (`GSIK`, `Data`); adds a tenant prefix and a `maxGSIK` shard count derived from node IDs; node data must be strings. — [guzmonne/dynamodb-graph](https://github.com/guzmonne/dynamodb-graph)
- Alex DeBrie, The DynamoDB Book: section 12.3 "Materialized graph" (pp. 201-204) follows 12.2 "Adjacency list". A reviewer calls the section "a bit brief" and reports that DeBrie describes it as niche. — [Book TOC](https://s3.amazonaws.com/dynamodb-book/table-of-contents.pdf); [review](https://bennotes.com/posts/20201205_ddb_book/)

### Inferences
- guzmonne's key schema matches the likely reading of the 2017 slide (table Node+Type; GSIs GSIkey+Type and GSIkey+Data), which supports that reading.
- The JanusGraph backend is the only AWS-published artifact that actually runs Gremlin on DynamoDB; its edge storage (JanusGraph's adjacency rows) is a separate design lineage worth comparing with the hexastore/Datomic options.

### Gaps
- No AWS Database Blog post implementing graph traversal or materialized graph projections on DynamoDB turned up in three searches. An AWS GameTech post and the "bp-gsi-aggregation" docs page surfaced in search snippets only and were not read.
- The DynamoDB Book's section 12.3 content was not accessible; only its TOC entry and a review were read.
- The labs site (amazon-dynamodb-labs.workshop.aws) no longer resolves; content was read from the GitHub source.
