# Graph theory and path indexing: mathematical tools for a graph index on DynamoDB

Conventions used below:
- n = |V|, m = |E|, L = number of edge labels, d = average degree, k = path length.
- "Cited Findings" = stated by a source opened in this session. "Inferences" = my own derivation or unverified recall, marked as such.
- "KV fit" verdicts (suitability for a remote key-value store with range scans and millisecond round trips) are always mine, so they sit under Inferences.

## 1. Combinatorially, how many sort-key orderings/materializations does a naive "every query pre-computed" approach need, and how does it grow with path length k and number of edge labels?

### Takeaway
Two separate explosions: orderings grow factorially with tuple arity (3! = 6 for triples, the hexastore), while materialised paths grow exponentially with k in both the number of label sequences (up to (2L)^k) and the number of stored entries (measured 14x to 62x from k=1 to k=2). Orderings can be bounded by a small constant; path materialisation cannot, so it must stay bounded (k <= 2 or 3) or selective.

### Cited Findings

#### Orderings (hexastore)
- Hexastore stores each triple under all 3! = 6 prioritisations of (s, p, o): "a set of six indices (i.e., 3!) covers all possible accessing schemes an RDF query may require"; the paper notes that such multiple indexing "would result into a combinatorial explosion for an ordinary relational table" but is feasible for triples. — [Weiss, Karras, Bernstein, Hexastore (VLDB 2008)](https://www.vldb.org/pvldb/vol1/1453965.pdf)
- Space: worst case is five-fold, not six-fold, the size of a plain triples table, because terminal lists are shared between index pairs (e.g. pos and ops point to the same subject lists). — [Hexastore](https://www.vldb.org/pvldb/vol1/1453965.pdf)
- Update cost is the stated weakness: updates and insertions "affect all six indices, hence can be slow". — [Hexastore](https://www.vldb.org/pvldb/vol1/1453965.pdf)
- Sorted vectors make every pairwise first-step join a merge join; without the right ordering, "subject-object joins involved in a path expression query are not merge-joins, thus they are expensive". — [Hexastore](https://www.vldb.org/pvldb/vol1/1453965.pdf)
- There are 2^3 = 8 abstract triple patterns; "A total of 3! = 6 permutations are possible and suffice to cover all eight abstract triple patterns if the index structure permits prefix lookups". — [Ali et al., "A Survey of RDF Stores & SPARQL Engines" (arXiv 2102.13027)](https://arxiv.org/pdf/2102.13027)
- Fewer permutations can suffice: with a cyclic compact suffix array (RDFCSA, Ring) one SPO permutation covers SPO, POS and OSP, "such that one permutation suffices to efficiently support all triple patterns". — [Ali et al.](https://arxiv.org/pdf/2102.13027)
- General theory: finding the minimum set of lexicographic-order indexes that covers a given set of searches (Minimum Order Selection Problem) is solvable in polynomial time by mapping searches to a partial order and applying a constructive version of Dilworth's theorem (minimum chain cover = maximum antichain). Brute-force search space is O(2^m) in the number of attributes m. — [Jordan, Scholz, Subotić, "Optimal On The Fly Index Selection in Polynomial Time" (arXiv 1709.03685)](https://arxiv.org/pdf/1709.03685)

#### Path materialisation (k-path index)
- The k-path index I(G,k) has search key <label path, sourceID, targetID>: "for each label path p of length at most k, and for each pair of nodes (a, b) in p(G), we insert (p, a, b)"; label paths are over the alphabet {l, l^- | l in L}, i.e. forward and inverse edges; lookups are by key prefix on an ordered dictionary (B+tree). — [Fletcher, Peters, Poulovassilis (EDBT 2016)](https://openproceedings.org/2016/conf/edbt/paper-275.pdf)
- Measured growth from k=1 to k=2 (Telepath, disk-based k-path index): LUBM 1,272,936 entries / 0.14 GB to 17,503,776 entries / 2.32 GB; Advogato 112,922 entries / 0.01 GB to 6,959,386 entries / 0.94 GB. — [Mak, "Telepath: A path-index based graph database engine" (MSc thesis, TU Eindhoven)](https://gfletche.win.tue.nl/Mak_thesis.pdf)
- The naive index for label-constrained reachability, the generalised transitive closure (GTC), is more expensive than plain transitive closure because "paths from s to t have to be distinguished in GTCs as they can satisfy different path constraints". — [Zhang, Bonifati, Özsu, "Indexing Techniques for Graph Reachability Queries" (ACM CSUR 2025, arXiv 2311.03542)](https://arxiv.org/pdf/2311.03542)

#### Linear-algebra view
- GraphBLAS: adjacency-matrix/vector multiplication is one BFS step ("Matrix-vector multiplication of the adjacency matrix of a graph performs the equivalent operation" to a breadth-first step); the same multiply works over different semirings such as standard arithmetic (+.x) and max-plus (max.+); transposing A reverses edge direction. — [Kepner et al., "Mathematical Foundations of the GraphBLAS" (arXiv 1606.05790)](https://arxiv.org/pdf/1606.05790)

### Inferences
- Label-sequence count (my arithmetic): with L labels traversable in both directions, the number of distinct label paths of length exactly i is (2L)^i, so a k-path index has up to S(L,k) = sum_{i=1..k} (2L)^i = ((2L)^(k+1) - 2L)/(2L - 1) key prefixes. Examples: L=5: k=1 -> 10, k=2 -> 110, k=3 -> 1,110, k=4 -> 11,110. L=20: k=2 -> 1,640, k=3 -> 65,640.
- Entry count (my arithmetic): the number of walks of length i is about n*d^i (d = average total degree), and the number of distinct (p, a, b) entries per label path is capped at n^2. So entries are O(min(n*d^k, (2L)^k * n^2)): exponential in k regardless of L; L only splits them across key prefixes. The Telepath numbers match this: the k=2/k=1 ratio is 17,503,776/1,272,936 = 13.8x on LUBM and 6,959,386/112,922 = 61.6x on Advogato, i.e. roughly the effective branching factor.
- Skew makes it worse (unverified recall, standard result): the number of 2-walks is sum_v deg_in(v)*deg_out(v), which is dominated by supernodes in power-law graphs; one vertex of degree D contributes D^2 2-paths.
- In matrix terms (unverified recall, textbook): entry (i,j) of A^k counts walks of length k from i to j; over the Boolean semiring it is k-hop reachability. Materialising "all k-hop queries" is storing A, A^2, ..., A^k, whose non-zeros densify towards n^2 (the transitive closure) although A is sparse. This is the algebraic statement of item explosion.
- Orderings needed for pure lookup coverage (unverified recall of Sperner/Dilworth on the subset lattice, consistent with the Jordan et al. framework): the minimum number of sort orders so that every subset of r attributes is a prefix of some order is C(r, floor(r/2)): 3 for triples (e.g. SPO, POS, OSP, matching the cyclic-CSA remark above), 6 of 24 for quads, 10 of 120 for 5 attributes. All r! orders are only needed when every sort order of the remaining attributes matters (merge joins or leapfrog under any variable order, see question 4).
- If queries are pre-computed per "pattern with bound/unbound positions", a path of k edges has 2k+1 positions (k+1 vertices, k labels), giving up to 2^(2k+1) binding patterns, each of which would need its own key order in a naive design (my arithmetic).
- KV fit: orderings are cheap in DynamoDB terms (one extra item or GSI projection per edge per ordering, write cost linear in the number of orderings). Path materialisation is the thing to ration: k=2 already costs 14x to 62x the edge count in the cited measurements.

### Gaps
- No source found that states the C(r, floor(r/2)) minimum-orderings bound for triple/quad stores explicitly; the Jordan et al. paper gives the algorithm, not this closed form.
- No measurements of k-path index size for k >= 3 were found in the sources opened; the journal version of the Fletcher et al. work (reference [12] of the EDBT paper) was not retrieved.
- The EDBT 2016 paper is a short demonstration paper; index-size formulas are not stated there.

## 2. Which reachability/path index schemes have near-linear size and support dynamic updates? Which are static only?

### Takeaway
Near-linear size comes from partial (filter-style) indexes: GRAIL, FERRARI, BFL, IP store O(k*n) and fall back to traversal; of these only DAGGER and IP are fully dynamic, and DBL is insert-only. Complete indexes (transitive closure, 2-hop/PLL, chain cover) are larger and mostly static; TOL and path-tree are the dynamic exceptions but depend on maintaining SCCs. No existing index supports general path constraints.

### Cited Findings

#### Taxonomy and the survey's Table 1
- Classes for plain reachability: tree cover, 2-hop, approximate transitive closure, chain cover. For path-constrained reachability: alternation-based and concatenation-based constraints, built on tree cover, 2-hop or generalised transitive closure. — [Zhang, Bonifati, Özsu, "Indexing Techniques for Graph Reachability Queries" (ACM CSUR 2025, arXiv 2311.03542)](https://arxiv.org/pdf/2311.03542)
- A complete index answers from lookups only; a partial index "might need to traverse the input graph". Partial indexes split into "no false positives" and "no false negatives". — [Zhang, Bonifati, Özsu, "Indexing Techniques for Graph Reachability Queries" (ACM CSUR 2025, arXiv 2311.03542)](https://arxiv.org/pdf/2311.03542)
- Table 1 as extracted from the survey's HTML by the fetch tool (verify individual cells against the paper before quoting; k = number of labels/traversals, |S| = FERRARI seed count):

| Index | Class | Complete? | Input | Dynamic | Build | Size | Query |
|---|---|---|---|---|---|---|---|
| Agrawal tree cover | tree cover | complete | DAG | no | O(nm) | O(n^2) | O(log n) |
| Path-tree | tree cover | complete | DAG | insert+delete | O(nm) | O(#paths * n) | O(log^2 #paths) |
| GRAIL | tree cover | partial, no FN | DAG | no | O(k(n+m)) | O(kn) | O(k) or O(n+m) |
| FERRARI | tree cover | partial, no FN | DAG | no | O(k^2 m) | O((k+S)n) | O(k) or O(n+m) |
| DAGGER | tree cover | partial, no FN | DAG | insert+delete | O(k(n+m)) | O(kn) | O(k) or O(n+m) |
| GRIPP | tree cover | partial, no FP | general | no | O(n+m) | O(n+m) | O(m-n) |
| 2-hop (Cohen et al.) | 2-hop | complete | general | no | O(n^4) | O(n*sqrt(m)) | O(sqrt(m)) |
| PLL | 2-hop | complete | general | no | O(nm) | O(n log n) | O(log n) |
| TOL | 2-hop | complete | DAG | insert+delete | n/a | sum of label sizes | O(|Lout(s)|+|Lin(t)|) |
| DBL | 2-hop | partial | general | insert only | O((H+LV)(n+m)) | O((H+LV)n) | lookup or traversal |
| BFL | approx. TC | partial, no FN | DAG | no | O(B(n+m)) | O(Bn) | O(B) or traversal |
| IP | approx. TC | partial, no FN | DAG | insert+delete | O((ME+HVL)(n+m)) | O((ME+HVL)n) | O(ME) or traversal |
| Chain cover (Jagadish) | chain cover | complete | DAG | insert+delete | O(n^3) | O(#chains * n) | O(log #chains) |

— [Zhang, Bonifati, Özsu, "Indexing Techniques for Graph Reachability Queries" (ACM CSUR 2025, arXiv 2311.03542)](https://arxiv.org/pdf/2311.03542)

#### Individual schemes (from the original papers)
- Trees: interval labelling "takes linear time and space for constructing the index, and provides constant time querying"; each node gets a range from a post-order traversal and u reaches v iff v's interval is contained in u's. — [Yildirim, Chaoji, Zaki, GRAIL (VLDB 2010)](https://cs.rpi.edu/~zaki/PaperDir/VLDB10.pdf)
- GRAIL: d random interval labellings per node; build O(d(n+m)), index O(dn), query O(d) when the labels refute reachability, else O(n+m) pruned DFS. The paper's own comparison table lists full transitive closure at O(nm) build with O(1) query, and 2-hop at O(n^4) build, O(sqrt(m)) query, O(n*sqrt(m)) size. — [GRAIL](https://cs.rpi.edu/~zaki/PaperDir/VLDB10.pdf)
- GRAIL has no false negatives but can have false positives, so a containment "yes" must be confirmed by traversal. — [Zhang, Bonifati, Özsu, "Indexing Techniques for Graph Reachability Queries" (ACM CSUR 2025, arXiv 2311.03542)](https://arxiv.org/pdf/2311.03542)
- FERRARI: mixes exact and approximate intervals and merges intervals "whenever a certain space budget is exceeded", minimising expected query time "given a user-specified constraint on the resulting index size"; labels drive "a guided online search". — [Seufert et al., FERRARI (arXiv 1211.3375)](https://arxiv.org/pdf/1211.3375)
- 2-hop: t is reachable from s iff Lout(s) ∩ Lin(t) is non-empty; index size is the sum of label sizes; "the problem of computing the minimum 2-hop index is NP-hard"; choosing the vertex order that minimises size is also NP-hard, and degree order is the usual heuristic (PLL). — [Zhang, Bonifati, Özsu, "Indexing Techniques for Graph Reachability Queries" (ACM CSUR 2025, arXiv 2311.03542)](https://arxiv.org/pdf/2311.03542)
- PLL (distance version): pruned BFS from every vertex; handles "social networks and web graphs with hundreds of millions of edges"; query time "around ten microseconds"; exploits highly central vertices (process them first so later BFSs are pruned drastically). — [Akiba, Iwata, Yoshida, Pruned Landmark Labeling (arXiv 1304.4661)](https://arxiv.org/pdf/1304.4661)

#### Dynamic maintenance
- The DAG assumption is "a major bottleneck in maintaining indexes on dynamic graphs": tree-cover approaches must maintain reachability within SCCs and within the DAG, and "Maintaining SCCs over dynamic graphs is expensive, as edge insertions or deletions might lead to merging or splitting SCCs". — [Zhang, Bonifati, Özsu, "Indexing Techniques for Graph Reachability Queries" (ACM CSUR 2025, arXiv 2311.03542)](https://arxiv.org/pdf/2311.03542)
- Interval labels can absorb inserts by using non-contiguous post-order numbers (gaps); "Determining a reasonable gap ... for real-world applications has not been studied". — [Zhang, Bonifati, Özsu, "Indexing Techniques for Graph Reachability Queries" (ACM CSUR 2025, arXiv 2311.03542)](https://arxiv.org/pdf/2311.03542)
- DAGGER (dynamic GRAIL): on a DAG edge deletion "the index does not require any updates", because deletions only add false positives to a no-false-negative filter. — [Zhang, Bonifati, Özsu, "Indexing Techniques for Graph Reachability Queries" (ACM CSUR 2025, arXiv 2311.03542)](https://arxiv.org/pdf/2311.03542)
- 2-hop on dynamic graphs: TOL (insert+delete, needs SCC maintenance) and DBL (insert only, no DAG assumption, labels by forward/backward BFS). Earlier dynamic 2-hop proposals "cannot scale to large graphs". — [Zhang, Bonifati, Özsu, "Indexing Techniques for Graph Reachability Queries" (ACM CSUR 2025, arXiv 2311.03542)](https://arxiv.org/pdf/2311.03542)
- State of the art is partial indexes: BFL on 3M vertices / 16M edges builds in 1.3 s, 132 MB, 0.26 microseconds per query. No-false-negative partial indexes are preferred because the reachability ratio of real graphs "is typically very low", so most queries return False without traversal. — [Zhang, Bonifati, Özsu, "Indexing Techniques for Graph Reachability Queries" (ACM CSUR 2025, arXiv 2311.03542)](https://arxiv.org/pdf/2311.03542)
- Open problem: "Designing partial indexes without false negatives for dynamic graphs remains an open challenge"; such indexes "are mainly designed for static graphs" and DBL is insert-only. — [Zhang, Bonifati, Özsu, "Indexing Techniques for Graph Reachability Queries" (ACM CSUR 2025, arXiv 2311.03542)](https://arxiv.org/pdf/2311.03542)

#### Label-constrained (path-constrained) reachability
- "there is currently no reachability index that supports general path constraints"; existing indexes target either alternation ((l1 ∪ l2 ∪ ...)*) or concatenation ((l1·l2·...)*) constraints. — [Zhang, Bonifati, Özsu, "Indexing Techniques for Graph Reachability Queries" (ACM CSUR 2025, arXiv 2311.03542)](https://arxiv.org/pdf/2311.03542)
- Landmark index: partial, no false positives; computes single-source GTCs for the top-k degree vertices and uses them to accelerate and prune a BFS from s. — [Zhang, Bonifati, Özsu, "Indexing Techniques for Graph Reachability Queries" (ACM CSUR 2025, arXiv 2311.03542)](https://arxiv.org/pdf/2311.03542)
- P2H+ (static) and DLCR (insert+delete) are complete 2-hop indexes for alternation constraints; RLC index is a static 2-hop index for concatenation constraints. Their complexity entries in the survey's Table 2 carry 2^|L| (alternation) or |L|^M (concatenation) factors. — [Zhang, Bonifati, Özsu, "Indexing Techniques for Graph Reachability Queries" (ACM CSUR 2025, arXiv 2311.03542)](https://arxiv.org/pdf/2311.03542)

#### Tree/hierarchy encodings and update cost
- Nested sets: "Updating requires renumbering and is therefore expensive"; "Nested sets are very slow for inserts"; descendant tests are range comparisons on left/right numbers; rational-number nested intervals "can avoid renumbering". — [Wikipedia, Nested set model](https://en.wikipedia.org/wiki/Nested_set_model)
- Pre/post order: m is a descendant of n iff m is greater in pre-order and smaller in post-order, so an index on ascending pre-order linearises the tree for descendant lookups. — [Ali et al.](https://arxiv.org/pdf/2102.13027)
- ORDPATH (Dewey-style path labels, shipped in SQL Server): encodes parent-child by extending the parent's label with a component; byte comparison gives document order; new nodes are "careted in" between siblings "without relabeling any old nodes"; motivation was that single-node inserts in earlier schemes required "a large number of nodes to be relabeled". — [O'Neil et al., ORDPATHs (SIGMOD 2004)](https://www.cs.umb.edu/~poneil/ordpath.pdf)

#### Incremental view maintenance for materialised paths
- DBSP: one algorithm incrementalises any query expressible as a circuit over Z-sets (multisets with integer weights), covering relational algebra, aggregation, and "monotonic and non-monotonic recursion"; recursive Datalog is implemented as the semi-naive algorithm and transitive closure is a worked example; "the work performed by each operator for each new input is proportional to the size of change"; incremental distinct and join need O(R[t]) state (the size of the integrated relation). The authors state DBSP "is more general than" counting, DRed and backward/forward algorithms. — [Budiu, McSherry, Ryzhyk, Tannen, DBSP (arXiv 2203.16684)](https://arxiv.org/pdf/2203.16684)
- Differential dataflow: state varies over "a partially ordered set of versions" (input epoch x loop iteration); updates are stored as differences in an indexed structure, so work at version (i, j) reuses (i-1, j) and (i, j-1); the Naiad prototype maintains strongly connected components of the Twitter mention graph "with sub-second latency". — [McSherry, Murray, Isaacs, Isard, Differential Dataflow (CIDR 2013)](https://www.cidrdb.org/cidr2013/Papers/CIDR13_Paper111.pdf)
- DRed and Backward/Forward handle general (recursive) Datalog but "both contain steps that evaluate rules 'backwards'", which "can be a considerable source of overhead even on very small updates"; Counting avoids this but "can handle only nonrecursive rules". — [Motik et al., "Optimised Maintenance of Datalog Materialisations" (arXiv 1711.03987)](https://arxiv.org/abs/1711.03987)

### Inferences
- KV fit, complete labels (2-hop/PLL/TOL): query = fetch two label items and intersect, i.e. one BatchGetItem round trip. Excellent read fit, but labels are static or need SCC maintenance, and a label may exceed the 400 KB item limit on hub-poor graphs (item limit is unverified recall here).
- KV fit, partial no-FN labels (GRAIL/FERRARI/BFL): a few integers or a Bloom-style bitset stored on the vertex item itself; a negative answer costs one BatchGetItem for s and t; a positive needs guided traversal with one filter check per fetched neighbour (labels can be denormalised onto edge items). Best size/benefit ratio, but static; DAGGER-style "ignore deletes, accept more false positives, rebuild periodically" is the pragmatic dynamic story.
- KV fit, landmark indexes: store per-landmark reachable/label sets as items; they cut BFS depth for exactly the supernodes that make frontier expansion expensive.
- Hierarchies: an edge label known to form a tree/forest (parent-of, part-of, org chart) can get an ORDPATH/materialised-path sort key so "all descendants" is a single begins_with range Query, with O(1) insert (no relabelling) and a subtree move costing a rewrite of the subtree. Nested sets are a poor KV fit: one insert rewrites O(n) items. Closure table = transitive closure of the tree: O(n * depth) items, insert writes depth items (closure-table and materialised-path costs are unverified recall, no source fetched).
- A k-path index entry (p, a, b) is derivable by a join, so it is a materialised view; DBSP/semi-naive deltas say an edge insert (u, l, v) must add, for k=2, all (l'·l, x, v) for in-edges of u and (l·l', u, y) for out-edges of v: write cost deg_in(u) + deg_out(v) items per insert, which is unbounded at supernodes. Deletion needs counting (number of derivations per entry) or DRed-style rederivation, because several intermediate vertices can support the same (p, a, b).
- DynamoDB Streams + a delta rule per materialised path is the natural realisation of IVM here; it makes the path indexes eventually consistent (design inference, not from a source).

### Gaps
- Table 1 cells came through an automated extraction of the survey; PLL's O(n log n) size in particular looks like a bound under extra assumptions and should be checked in the paper.
- Table 2 (path-constrained indexes) was garbled in extraction; only the qualitative entries above are reliable.
- No primary source was retrieved for closure tables, materialised paths or classic Dewey order (Tatarinov et al. 2002 returned 404).
- DRed's original paper (Gupta, Mumick, Subrahmanian, SIGMOD 1993) was not opened; DRed is characterised only via Motik et al. and DBSP.
- The dynamic PLL variant (Akiba et al., WWW 2014, incremental only per search results) was not opened.

## 3. What is known about the space/time trade-off (lower bounds) for reachability and distance oracles?

### Takeaway
For general directed graphs nothing substantially better than "store the transitive closure (about n^2) or traverse at query time" is known, and conditional lower bounds say this is essentially forced. Bounded-hop reachability does admit a smooth trade-off (S * T^(2/(k-1)) = O(n^2)), and undirected approximate distances admit Thorup-Zwick's stretch/space trade-off.

### Cited Findings
- Thorup-Zwick: for any integer k >= 1, a stretch 2k-1 distance oracle with space O(k * n^(1+1/k)), expected preprocessing O(m * n^(1/k)), query time O(k), for weighted undirected graphs. — [Thorup, Zwick, "Approximate Distance Oracles" (JACM 2005)](https://www.cs.bgu.ac.il/~elkinm/thorup_zwick.do.pdf)
- Lower bound: the Erdős girth conjecture "implies that Ω(n^(1+1/k)) bits of storage are needed, in the worst case, by any oracle, however slow, that gives estimated distances with stretch strictly less than 2k+1"; the conjecture is proven for k = 1, 2, 3, 5, so stretch < 3 needs Ω(n^2) bits and stretch < 5 needs Ω(n^1.5) bits on some graphs. — [Thorup, Zwick](https://www.cs.bgu.ac.il/~elkinm/thorup_zwick.do.pdf)
- k-Reachability (is there a path of at most k edges from u to v, sparse directed graph): upper bound S * T^(2/(k-1)) = O(n^2) for every fixed k; conjectured tight (space Ω~(n^2 / T^(2/(k-1)))). The k=2 case is equivalent to SetDisjointness. — [Goldstein, Kopelowitz, Lewenstein, Porat, "Conditional Lower Bounds for Space/Time Tradeoffs" (arXiv 1706.05847)](https://arxiv.org/pdf/1706.05847)
- For non-constant k the trade-off disappears and the bound becomes Ω~(n^2): to answer unbounded reachability queries one conjecturally needs about n^2 space or a traversal. — [Goldstein et al.](https://arxiv.org/pdf/1706.05847)
- "Pǎtraşcu ... leaves it as an open question if a data structure with less than Ω~(n^2) space can answer reachability queries efficiently. Moreover, Pǎtraşcu proved that for constant time query, truly superlinear space is needed." — [Goldstein et al.](https://arxiv.org/pdf/1706.05847)
- Under the k-Reachability conjecture, distance oracles with stretch less than 1+2/k satisfy S * T^(2/(k-1)) = Ω~(n^2). — [Goldstein et al.](https://arxiv.org/pdf/1706.05847)
- Under the Boolean Matrix Multiplication conjecture, combinatorial algorithms for the reachability problems studied "cannot have truly subcubic preprocessing time and truly subquadratic query time", which "implies that combinatorial algorithms either essentially need to compute the transitive closure matrix of the graph during the preprocessing time or essentially need to traverse the graph at each query"; the same bounds are shown for static oracles for (5/3 - ε)-approximate all-pairs shortest paths. — [Henzinger, Lincoln, Neumann, Vassilevska Williams, "Conditional Hardness for Sensitivity Problems" (arXiv 1703.01638)](https://arxiv.org/pdf/1703.01638)
- Dynamic side: the Online Matrix-Vector multiplication (OMv) conjecture "implies tight hardness results" for decremental transitive closure, among other dynamic problems. — [Henzinger, Krinninger, Nanongkai, Saranurak (arXiv 1511.06773)](https://arxiv.org/abs/1511.06773)
- Practical counterpoint: on real graphs, partial indexes get around the worst case (BFL: 132 MB, 0.26 microseconds per query on 3M vertices / 16M edges). — [Zhang, Bonifati, Özsu, "Indexing Techniques for Graph Reachability Queries" (ACM CSUR 2025, arXiv 2311.03542)](https://arxiv.org/pdf/2311.03542)

### Inferences
- The lower bounds are worst-case over all graphs. Real graphs are indexable because of structure the bounds ignore: hubs (PLL prunes on them), low reachability ratio (no-FN filters), tree-like fringes.
- Design reading: do not promise unbounded-hop reachability from an index. Offer (a) bounded-k path indexes with small k, where the S/T trade-off is real, (b) filter-style labels to refute cheaply, and (c) honest traversal otherwise.
- The k=2 equivalence with SetDisjointness matches the implementation: a 2-hop reachability check is the intersection of out-neighbours(u) and in-neighbours(v), i.e. two sorted range scans and a merge/leapfrog. With both adjacency orderings stored, this costs 2 parallel Query calls and zero extra index.
- Thorup-Zwick applies to undirected graphs; property-graph traversals are directed and labelled, so it bounds what approximate distance could cost at best, not what directed reachability costs.

### Gaps
- The exact problem variant behind the BMM statement in Henzinger et al. (static reachability oracle versus reachability with a small number of edge failures/insertions) was read from a mid-paragraph excerpt; check the surrounding theorem before quoting.
- Pătrașcu's and Pătrașcu-Roditty's original papers were not retrieved (a wrong arXiv id was fetched); they are cited only through Goldstein et al.
- Concrete update-time/query-time exponents under OMv for dynamic transitive closure were not extracted (abstract only).
- No lower bounds specific to label-constrained reachability were found.

## 4. What does worst-case optimal join theory say about the minimal set of index orderings needed for triangle/cyclic pattern queries?

### Takeaway
The AGM bound caps the triangle output at N^(3/2), pairwise join plans can be forced to Ω(N^2), and worst-case optimal joins (Generic Join, Leapfrog Triejoin) close that gap provided every relation is available as a sorted trie whose attribute order is a subsequence of one global variable order. That requirement is the theoretical reason for hexastore-style multiple orderings; for a binary edge relation it means exactly two orderings (out- and in-adjacency).

### Cited Findings
- Triangles: with N edges, "the correct, tight, and non-trivial asymptotic is O(N^(3/2))", whereas "traditional databases evaluate joins pairwise, and ... this forces them to run in time Ω(N^2) on some instance of the triangle query". — [Ngo, Ré, Rudra, "Skew Strikes Back" (arXiv 1310.3314)](https://arxiv.org/pdf/1310.3314)
- AGM inequality: for any fractional edge cover x of the query hypergraph, |Q| <= product over relations of |R_F|^(x_F); the optimum of the corresponding linear program is the fractional edge cover number ρ*. — [Ngo, Ré, Rudra](https://arxiv.org/pdf/1310.3314)
- "any join-project plan is destined to be slower than the best possible run time by a polynomial factor in the data size". — [Ngo, Ré, Rudra](https://arxiv.org/pdf/1310.3314)
- The triangle algorithm works by "the power of two choices" per value a: either join the two a-sections or scan the third relation and probe, costing min(|σ_{A=a}R| * |σ_{A=a}T|, |S|), "Given that the relations R, S, and T are already indexed appropriately". "A key idea in the algorithms is handling skew in a theoretically optimal way". — [Ngo, Ré, Rudra](https://arxiv.org/pdf/1310.3314)
- Leapfrog Triejoin (LFTJ): for R(a,b), S(b,c), T(a,c) with |R|=|S|=|T|=n the fractional cover bound gives |Q| <= n^(3/2); LFTJ is worst-case optimal up to a log factor and "can be implemented using conventional data structures such as B-trees". — [Veldhuizen, Leapfrog Triejoin (arXiv 1210.0481)](https://arxiv.org/pdf/1210.0481)
- LFTJ needs one variable ordering for the whole join, and "Each argument list must be a subsequence of the variable ordering. For example, if the chosen variable ordering were [a, b, c] and the join contained a term U(c, a), we would rewrite this to U'(a, c) and define a materialized view U'(a, c) ≡ U(c, a)". Relations are assumed "provided in sorted order". — [Veldhuizen](https://arxiv.org/pdf/1210.0481)
- Iterator contract: key(), next(), seek(), atEnd() plus trie open()/up(); seek and next must take O(log N), and visiting m keys in ascending order must cost amortised O(1 + log(N/m)), "which can be accomplished using ... B-trees". — [Veldhuizen](https://arxiv.org/pdf/1210.0481)
- "Choosing a good variable ordering is crucial for performance, in practice, but immaterial for the complexity analysis". — [Veldhuizen](https://arxiv.org/pdf/1210.0481)
- RDF stores have adopted worst-case optimal joins; "traditional pairwise join algorithms are not wco" (the intermediate pairwise result has a quadratic AGM bound). — [Ali et al.](https://arxiv.org/pdf/2102.13027)

### Inferences
- Minimal orderings for a binary edge relation E(src, dst): any atom E(x, y) in any pattern, under any variable order, needs either (src, dst) or (dst, src). So two orderings, out-adjacency and in-adjacency, suffice for worst-case optimal evaluation of every cyclic pattern over one edge type. Examples with order [a, b, c]: the "transitive" triangle E(a,b), E(b,c), E(a,c) needs only (src, dst); the directed cycle E(a,b), E(b,c), E(c,a) also needs (dst, src) for the last atom (the U'(a,c) case in Veldhuizen's own example).
- With labels: if the label is always a constant in the pattern, key by label first and keep two orderings, (label, src, dst) and (label, dst, src). Only when the label itself is a join variable (schema-agnostic queries) do all 3! = 6 orders become necessary to satisfy the subsequence rule for every variable order; that is precisely the hexastore. The RDF survey's cyclic remark shows 3 orders are enough for lookups but not for every sort order.
- For an r-ary relation the worst case is r! orderings, but only the orderings actually demanded by chosen variable orders are needed; picking variable orders to reuse existing orderings is the same chain-cover problem as in Jordan et al. (question 1).
- KV fit: the LFTJ iterator maps onto DynamoDB as open = Query on partition key with a sort-key prefix, next = continue the page, seek(x) = new Query with sort key >= x. The O(log N) seek becomes one network round trip each, so leapfrogging value-by-value is far too chatty. The practical adaptation is to fetch each candidate adjacency list (or a page of it) in parallel and intersect client-side: this keeps the min(...) "two choices" cost in items read while using O(1) round trips per variable level for non-supernode lists (my design inference; no source evaluates WCOJ over a remote KV store).
- The "two choices" rule needs degree statistics up front (|σ_{A=a}R| before reading it): store out/in degree per (vertex, label) as a counter item so the planner can pick the smaller side without a scan.

### Gaps
- No source opened states the "two orderings suffice for binary relations" claim in those words; it is derived from the LFTJ subsequence rule.
- The NPRR paper (arXiv 1203.1952) and the Ngo PODS 2018 survey were found but not opened.
- No literature found on round-trip-aware WCOJ over remote storage.
- Factorised representations and free-connex/acyclic (Yannakakis) theory were out of scope here and not researched.

## 5. Which structural summaries or k-path indexes are used in practice, and what selectivity statistics let a planner choose?

### Takeaway
The k-path index with small k (1 to 2, sometimes 3) plus a per-label-path histogram is the scheme with working implementations (PostgreSQL-backed prototype, Telepath, a Neo4j/Cypher integration thesis); bisimulation summaries (1-index, A(k)) and DataGuides come from semistructured/XML data and are used as coarse structural filters. Planners choose with per-label-path cardinalities, label-pair synopses and characteristic sets.

### Cited Findings

#### k-path indexes and RPQ planning
- Three prior approaches to regular path query (RPQ) evaluation: automata/search-based (BFS over the product of query and graph), translation to recursive queries (Datalog/SQL), and reachability-index-based methods restricted to subclasses; the path-index approach "supports the evaluation of arbitrary RPQs" and improves query times "often by several orders of magnitude". — [Fletcher, Peters, Poulovassilis](https://openproceedings.org/2016/conf/edbt/paper-275.pdf)
- Kleene star is replaced by bounded recursion R^(i,j); for every graph there is a bound n(G) with R* = R^(0,n(G)); the query is rewritten into a union of label-path disjuncts, and each disjunct is cut into pieces of length <= k answered by index prefix scans and joined. — [Fletcher et al.](https://openproceedings.org/2016/conf/edbt/paper-275.pdf)
- Because entries are sorted by (path, source, target), a sub-path can be looked up inverted "to obtain the correct sort order to perform a merge join"; otherwise hash joins are used. — [Fletcher et al.](https://openproceedings.org/2016/conf/edbt/paper-275.pdf)
- Statistic: sel(G,k), which for a label path p of length <= k estimates "the fraction of paths in paths_k(G) which satisfy p", implemented as an equi-depth histogram. — [Fletcher et al.](https://openproceedings.org/2016/conf/edbt/paper-275.pdf)
- Strategies: semi-naive (left-to-right chunks of length k) versus minSupport (start from the most selective length-k sub-path according to the histogram and extend left and right). — [Fletcher et al.](https://openproceedings.org/2016/conf/edbt/paper-275.pdf)
- Reported speed-ups of the k-path approach in the fuller evaluation: "from 2 times to 8,000 times faster compared with Neo4j". — [Fletcher et al.](https://openproceedings.org/2016/conf/edbt/paper-275.pdf)
- Implementation: index and histogram are plain relational tables backed by a B+tree in PostgreSQL. — [Fletcher et al.](https://openproceedings.org/2016/conf/edbt/paper-275.pdf)
- Telepath: a dynamic-programming planner chooses a physical plan in polynomial time although "the space of physical plans grows exponentially by the size of the given regular path query"; the k-path index is part of the cost model. — [Mak, Telepath thesis](https://gfletche.win.tue.nl/Mak_thesis.pdf)
- Telepath statistics: SYN1 keeps per edge label the number of nodes with an outgoing l-edge, with an incoming l-edge, the number of l-paths of length one and the number of distinct node pairs; SYN2 keeps the same per pair of labels plus statistics on the middle node of the 2-path. — [Mak, Telepath thesis](https://gfletche.win.tue.nl/Mak_thesis.pdf)

#### Structural summaries
- DataGuide and 1-index "precisely encode all paths in the data graph, including long and complex paths"; the 1-index partitions nodes by bisimulation and can be computed with the Paige-Tarjan algorithm. — [Kaushik, Shenoy, Bohannon, Gudes, "Exploiting Local Similarity for Indexing Paths in Graph-Structured Data" (ICDE 2002)](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/icde2002.pdf)
- A(k)-index: groups nodes by k-bisimilarity, i.e. "the incoming paths of length up to k"; "if two nodes u and v are k-bisimilar, then the set of k-paths into these nodes is identical"; k "smoothly varies the level of detail (and accuracy)". The index is always safe (no missed answers); a label-only partition (k=0) "is never larger than the data graph in size" but "may not be precise", so longer path expressions need validation against the data. — [Kaushik et al.](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/icde2002.pdf)
- The authors report that neither they nor the DataGuide authors could compute the strong DataGuide on significant subsets of a cyclic movie dataset. — [Kaushik et al.](https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/icde2002.pdf)
- Quotient graphs: partition nodes into classes and add edge (Xi, p, Xj) iff some member edge exists; used as structural indexes in RDF stores. — [Ali et al.](https://arxiv.org/pdf/2102.13027)
- Characteristic sets: the set of predicates on a subject is its signature; extended characteristic sets (AxonDB) index each triple by the signatures of its subject and object. — [Ali et al.](https://arxiv.org/pdf/2102.13027)

#### Path semantics (what an RPQ index must answer)
- "finding nodes connected by arbitrary paths or finding a shortest path satisfying an RPQ can be done in polynomial time, whereas considering simple paths, the problem becomes intractable". — [Angles et al., "Foundations of Modern Query Languages for Graph Databases" (arXiv 1610.06264)](https://arxiv.org/pdf/1610.06264)
- Gremlin navigates with repeat ("arbitrary or fixed iteration of any graph traversal"), "uses the arbitrary path semantics", and "returns bags and not sets", so a pair of nodes may be returned multiple, potentially infinitely many, times. Cypher uses no-repeated-edge semantics. — [Angles et al.](https://arxiv.org/pdf/1610.06264)

### Inferences
- A (path, source, target) k-path entry reproduces set semantics (pair exists), not Gremlin's bag semantics (one traverser per walk). To serve Gremlin faithfully from a path index, store a multiplicity count per entry (which is also what counting-based maintenance needs, question 2), or only use the index for dedup/existence steps.
- KV fit of the k-path index: it maps directly onto DynamoDB (partition key = source + label path, sort key = target; mirrored item for the inverse direction). A k-hop traversal with a k-path index costs ceil(hops/k) frontier rounds instead of hops rounds. k=2 on selected label pairs only is the realistic budget given the 14x to 62x blow-up in question 1.
- Selective materialisation: use the SYN2-style label-pair statistics to materialise only label paths that are both frequently queried and low-cardinality; high-fanout pairs are cheaper to compute by traversal than to maintain.
- A(k)/quotient summaries are tiny (at most one item per class) and can be cached client-side: zero round trips to prove that a label path has no matches or to pick the most selective starting point. Their maintenance under updates is the difficulty (a single edge can change many nodes' k-bisimulation classes; unverified recall).
- Minimum planner statistics that are cheap to maintain with atomic counters: edge count per label, distinct sources and targets per label (SYN1), degree per (vertex, label, direction), and optionally 2-path counts per label pair (SYN2).

### Gaps
- DataGuide's original paper (Goldman and Widom, VLDB 1997) could not be fetched (connection refused); its worst-case exponential size on graph data is unverified recall, supported only indirectly by the Kaushik et al. remark above.
- No source was found on maintaining k-path indexes under updates (no match in the EDBT paper or the Telepath thesis).
- Incremental maintenance of bisimulation summaries (Yi et al., SIGMOD 2004; arXiv 2111.12493) surfaced in search but was not opened.
- The "Querying Graphs" book (Bonifati et al.) was not accessed.

## 6. Which ideas minimise the number of round trips for multi-hop traversals (batching frontier expansion, BFS levels as parallel queries, bidirectional search)?

### Takeaway
The literature optimises edges examined and memory locality, not network round trips, so most guidance here is inference: run BFS level-synchronously with one parallel batch per level (round trips = hops, not frontier size), search bidirectionally to keep frontiers small, switch direction when the frontier explodes, and treat supernodes as a separate case (vertex-cut style splitting, landmark labels).

### Cited Findings
- BFS on low-diameter, scale-free graphs: the middle levels dominate ("depths 2 and 3 constitute the majority of the runtime since they constitute the majority of the edges" on a Graph500 kron graph). — [Beamer, "Understanding and Improving Graph Algorithm Performance" (PhD thesis, UC Berkeley 2016)](https://www2.eecs.berkeley.edu/Pubs/TechRpts/2016/Archive/EECS-2016-153.pdf)
- Direction-optimising BFS combines top-down steps (frontier vertices look for unvisited children) with bottom-up steps (unvisited vertices look for a parent in the frontier), switching on frontier growth; "By examining substantially fewer edges, the new algorithm obtains speedups of 1.5–6.7x" on social-network graphs. — [Beamer](https://www2.eecs.berkeley.edu/Pubs/TechRpts/2016/Archive/EECS-2016-153.pdf)
- Small-world and scale-free properties make such graphs "difficult to partition". — [Beamer](https://www2.eecs.berkeley.edu/Pubs/TechRpts/2016/Archive/EECS-2016-153.pdf)
- Skew: "one percent of the vertices in the Twitter web-graph are adjacent to nearly half of the edges". — [Gonzalez et al., PowerGraph (OSDI 2012)](https://www.usenix.org/system/files/conference/osdi12/osdi12-final-167.pdf)
- Tools for balanced edge-cuts "perform poorly" on power-law graphs, so systems fall back to hashed (random) vertex placement; PowerGraph instead uses vertex-cuts (assign edges to machines, let high-degree vertices span machines), citing percolation theory: "by cutting a small fraction of the very high degree vertices we can quickly shatter a graph". Its Theorem 5.2 relates the expected replication factor of a random vertex-cut to the number of machines and the power-law constant. — [PowerGraph](https://www.usenix.org/system/files/conference/osdi12/osdi12-final-167.pdf)
- Bidirectional BFS has provable sublinear running time on real-world-like networks under deterministic, checkable properties, "in several regimes, some of which are tight". — [Bläsius, Wilhelm, "Deterministic Performance Guarantees for Bidirectional BFS on Real-World Networks" (arXiv 2209.15300)](https://arxiv.org/abs/2209.15300)
- On hyperbolic random graphs (a scale-free model) bidirectional BFS runs in Õ(n^(2-1/α) + n^(1/(2α)) + δ_max) with high probability, α in (0.5, 1). — [Bläsius, Freiberger, Friedrich, Katzmann, Montenegro-Retana, Thieffry, "Efficient Shortest Paths in Scale-Free Networks with Underlying Hyperbolic Geometry" (arXiv 1805.03253)](https://arxiv.org/abs/1805.03253)
- Matrix form: one BFS step is one sparse matrix-vector product, i.e. the whole frontier is expanded as one bulk operation. — [Kepner et al.](https://arxiv.org/pdf/1606.05790)
- DynamoDB BatchGetItem: up to 100 items and 16 MB per call, items identified by primary key only (no range conditions); partial results are returned via UnprocessedKeys and should be retried with exponential backoff; the service "may retrieve items in parallel". — [AWS, BatchGetItem API reference](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_BatchGetItem.html)
- Landmark index: a BFS is cut short when it reaches a landmark (top-degree vertex) whose reachability is precomputed. — [Zhang, Bonifati, Özsu, "Indexing Techniques for Graph Reachability Queries" (ACM CSUR 2025, arXiv 2311.03542)](https://arxiv.org/pdf/2311.03542)
- No-false-negative labels answer most real queries without traversal because most vertex pairs are unreachable. — [Zhang, Bonifati, Özsu, "Indexing Techniques for Graph Reachability Queries" (ACM CSUR 2025, arXiv 2311.03542)](https://arxiv.org/pdf/2311.03542)

### Inferences
- Level-synchronous BFS as parallel Query calls: a k-hop traversal needs k sequential "rounds"; within a round, issue one Query per frontier vertex concurrently. Wall-clock latency is about k x (slowest Query in the round), independent of frontier size up to client concurrency and table throughput. This is the frontier-vector x adjacency-matrix product of GraphBLAS executed as a scatter-gather.
- Adjacency lists need a range Query, which cannot be batched in one API call (BatchGetItem is point lookups only). Consequences: (a) vertex properties for a whole frontier can be fetched 100 per call; (b) packing a small adjacency list into a single item ("adjacency blob" for low-degree vertices) turns neighbour expansion into BatchGetItem-able point reads, 100 vertices per round trip.
- Avoid the extra hop for filters: denormalise the properties needed by common has()/filter steps onto the edge item (covering index, Datomic-style), so "out('knows').has('age', gt(30))" does not need a second round to fetch neighbour vertices. Cost: writes fan out to deg(v) edge items when the property changes.
- Bidirectional search for point-to-point queries (path between a and b, "is a within k hops of b"): expand from both ends, alternating on the smaller frontier; depth per side halves, and with both adjacency orderings stored the backward side costs the same as the forward side. In an idealised branching model the items read drop from about d^k to about 2*d^(k/2) (textbook recall; the cited papers give the rigorous sublinear results).
- Direction switching translates to: when the frontier is larger than the candidate target set, iterate over the candidates and probe their in-adjacency for a member of the frontier (existence check with Limit 1 per candidate) instead of expanding every frontier vertex.
- Supernodes: an adjacency list bigger than one Query page forces sequential pagination, one round trip per page, because each page needs the previous page's LastEvaluatedKey (page-size limit is unverified recall, covered by the DynamoDB researcher). Mitigations: (a) vertex-cut the supernode, i.e. shard its adjacency list over B partition keys (vertex#label#bucket) so pages are fetched in parallel; this also avoids a hot partition; (b) keep a degree counter so the planner starts from the low-degree side (the "two choices" rule of question 4); (c) give supernodes landmark/2-hop labels so traversals jump over them.
- Path indexes trade writes for rounds: a k-path index divides the number of rounds by k (question 5). The right spend is on label pairs that sit in the middle of frequent traversals, where the frontier is largest (Beamer's middle-levels observation).
- Edge-cut partitioning has no direct DynamoDB analogue (hash partitioning by key is fixed); the transferable idea is co-location in one item collection: keep a vertex, its properties and its out-edges under one partition key so one Query returns the full 1-hop neighbourhood (Houlihan-style adjacency list; design inference).
- Cache structural summaries and statistics client-side (question 5) to remove planning round trips altogether.

### Gaps
- No primary source was found that analyses graph traversal cost in a round-trip model over a remote key-value store; everything about DynamoDB call patterns above is inference.
- PowerGraph's Theorem 5.1/5.2 formulas and greedy vertex-cut heuristics were not extracted verbatim.
- Beamer's switching thresholds (alpha, beta) were not extracted.
- The exact conditions behind the bidirectional-BFS guarantees (arXiv 2209.15300) were not read beyond the abstract.
- DynamoDB Query page size, item size limit and parallelism limits were not fetched (out of scope; other researchers cover DynamoDB specifics).
