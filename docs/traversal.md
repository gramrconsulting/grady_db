# Traversal language

A traversal starts from the graph handle `g` (`graph::Graph`), takes steps and ends with an async terminal method: `g.v(["alice"]).out("knows").values("name").await?`. The handle is a thin layer over the pure core, `Traversal` and the terminal functions in `traversal`, which take the storage as closures; both have the same steps and meaning, and this page uses the handle's syntax. It follows Gremlin's meaning where it has an equivalent step: results are a bag, paths are kept per traverser, and `order` sorts. The interpreter runs one frontier at a time, so each step costs a known number of DynamoDB requests: one query per distinct vertex and direction for a hop, one batch read per 100 distinct edge keys for a hop by key, one batch read per 100 distinct vertices for a filter, each vertex and edge key read at most once per run. There is no text syntax and no full scan: every traversal starts from ids or from a declared index.

## Semantics

- **Bag.** A vertex reached along two paths comes back twice. `both` yields a self-loop's vertex twice; `both_e` yields a self-loop edge twice, once per direction. `dedup` removes duplicates.
- **Element kind in the type.** `Query<OnVertex>` (the default) and `Query<OnEdge>`, the same for an anonymous traversal `Sub` and for the core's `Traversal` and `Body`. A step on the wrong kind does not compile: hops, tree steps, `repeat`, `ids` and `vertices` need vertices; `in_v`, `out_v`, `other_v`, `both_v` and `edges` need edges. Filters, `dedup`, `limit`, `where_`, `not`, `union` and the result terminals work on both.
- **Edge direction.** An edge traverser remembers the direction it was reached in, so `other_v` is the end it did not come from (for a self-loop, the same vertex).
- **Order rule.** Result order is unspecified, with one exception: after `order`, steps that move no traverser keep the relative order. Filters keep it, `dedup` keeps the first traverser per element, `limit(n)` the first n (so `order(..).limit(n)` is a top n), and the terminals return that order. A step that moves traversers (`out`, `in_v`, `repeat`, tree steps, `union`) makes it unspecified again. Without `order`, `limit` keeps any n and `dedup` any one.
- **Paths.** `paths` returns, per traverser, the `Element`s (`Vertex(id)` or `Edge(edge)`) it visited from its start, as Gremlin's `path()`. A move appends what it reaches: `out_e` the edge, `*_v` the vertex, `out`/`in_`/`both` only the vertex (as Gremlin's `out().path()`), tree steps only the vertex reached. Filters, `dedup`, `limit` and `order` append nothing. Two traversers on one vertex with different paths are two results.
- **Missing vertices.** `v` drops ids of vertices that do not exist. `v_unchecked` reads nothing: an unknown id flows on until a step reads it. A hop finds no edges for it, a vertex filter or `vertices` drops it, `ids` and `paths` return it. A vertex that does not exist passes no vertex filter.
- **Predicates** (`domain::Predicate`): `Eq`, `Neq`, `Gt`, `Gte`, `Lt`, `Lte`, `Between` (lower inclusive, upper exclusive, as Gremlin's `P.between`). Numbers compare with numbers by exact value, an integer with a float too (`Eq(1)` matches `1.0`; `2^53 + 1` is above the float `2^53`); strings with strings; bool, list and map only with `Eq`/`Neq`. Any other pairing and a missing property never match, `Neq` included. `has(key, value)` is `Eq`. `order` sorts numbers together by value (an integer before an equal float); `group_count_by` keeps `1` and `1.0` apart, as stored values.
- **Value order** for `order` (the derived `Ord` of `Value`): type first, bool < integer < float < string < list < map; then false before true, numbers numerically, strings byte-wise, lists and maps element by element.

## Cost model

- Ports, in the order every terminal takes them:
  - `query_edges_fn` (`Fn(Key)`): every hop. Adapter: `dynamodb::query_edges`.
  - `get_vertices_fn` (`Fn(Vec<Key>)`): batch vertex reads, at most 100 keys. Adapter: `dynamodb::get_vertices` with `Read::Eventual` (every adapter read takes a `Read`; the handle's queries read eventually).
  - `get_edges_fn` (`Fn(Vec<Key>)`): batch edge item reads for hops by key, at most 100 distinct keys, returning the items that exist. Adapter: `dynamodb::get_edges`.
  - `query_prefix_fn` (`Fn(Key)`): the equality-index start. Adapter: `dynamodb::query_prefix`.
  - `query_range_fn` (`Fn(KeyRange)`): the range-index start only, once per shard. Adapter: `dynamodb::query_range`.
- A hop queries each distinct vertex once per direction (and per label for `Labels::any_of`), however many traversers sit there. A query follows all pages.
- Vertices are read through a per-run cache: each vertex at most once per run, in batches of up to 100 distinct ids, never an empty batch.
- A hop by key (`out_e_to`, `in_e_from`, `both_e_with`, `out_to`, `in_from`, `both_with`) makes no query. For n distinct vertices, L labels and m other-end ids it names n·L·m edge keys per direction and reads them in exactly ceil(n·L·m/100) batches, whatever the vertices' degrees; an empty label or id set makes no call. Edge keys go through the same per-run cache as vertices (a key with no item is remembered too), so keys read earlier in the run cost nothing.
- `has_id` reads nothing, also as an `until` condition (an `until` of id tests only reads no vertex).
- At most 16 storage calls of one run are in flight at once, nested fan-outs (the tree reads above the partition depth) included; each run has its own limit.
- Every terminal's future is `Send` when the closures and their futures are (the handle's always are), so a run can be spawned on a multi-threaded runtime.
- An invalid argument makes no call at all: the terminal returns the first one as `GraphError::Invalid` before any storage call.
- Edges carry their properties, so edge filters, `*_v` steps and the `edges` terminal make no call. A vertex reached through an edge is read only if a later vertex filter, `order` or terminal needs it.
- `limit` cuts the frontier after it is built; it does not save the calls of the steps before it.
- `repeat` costs one normal run of its body per round; the cache spans all rounds.

## Starts

| Start | Meaning | Cost |
|---|---|---|
| `g.v(ids)` | the vertices with these ids; unknown ids dropped | one batch read per 100 ids |
| `g.v_unchecked(ids)` | these ids, not read | none |
| `g.v_has(key, value)` | every vertex whose `key` equals `value`, from the equality index | one paged query per shard of the key (and of each count named with `Indexes::was`), in parallel, no vertex read; each vertex once |
| `g.v_has_where(key, predicate)` | every vertex whose `key` satisfies `predicate`, from the range index | as `v_has`; none for an empty range |

- The index starts use the handle's `Indexes` (the core's `Traversal::v_has` takes them as an argument and returns the refusal at once; the handle returns it from the terminal).
- `v_has` is refused with `GraphError::NotIndexed` unless the indexes declare an equality index on the key, and `NotIndexable` for a list or map value.
- `v_has_where` is refused with `NotIndexed` unless a range index is declared, and `NotRangeIndexable` for a predicate the index cannot answer: `Neq`, a bool, list or map, `Between` of a number and a string, text containing NUL.
- Index starts find only vertices written with the key declared. Range results are not in value order.

## Steps

| Step | On | Meaning | Cost |
|---|---|---|---|
| `out(l)`, `in_(l)`, `both(l)`; `to(direction, l)` | vertex | to the vertices at the other end of the edges of labels `l`; `to(Direction::Out, l)` is `out(l)`, likewise `In` and `Both` | one query per distinct vertex, direction (and label for `any_of`) |
| `out_e(l)`, `in_e(l)`, `both_e(l)`; `to_e(direction, l)` | vertex -> edge | onto the edges | as above |
| `out_e_to(labels, ids)`, `in_e_from(labels, ids)`, `both_e_with(labels, ids)` | vertex -> edge | onto the edges of the explicit `labels` whose other end is one of `ids`; a self-loop once per direction | one batch read per 100 distinct edge keys (vertices x labels x ids, per direction), no query |
| `out_to(labels, ids)`, `in_from(labels, ids)`, `both_with(labels, ids)` | vertex | to those of `ids` joined by such an edge; the path records only the vertex | as above |
| `in_v()`, `out_v()`, `other_v()`, `both_v()` | edge -> vertex | target, source, the end not come from, both (source then target) | none |
| `has_label(label)` | both | label equals | vertex: batch read; edge: none |
| `has(key, value)`, `has(key, p)` | both | property equals the value, or satisfies the predicate `p` (as `has_where`) | vertex: batch read; edge: none |
| `has_where(key, predicate)` | both | property satisfies the predicate | vertex: batch read; edge: none |
| `has_key(key)`, `has_not(key)` | both | property present / absent | vertex: batch read; edge: none |
| `has_id(ids)` | vertex | id is one of `ids` (Gremlin's `hasId`); an unchecked id of no vertex passes if listed. Negative: `not(has_id(ids))`; an edge's end: `where_(out_v().has_id(ids))` | none |
| `where_(sub)`, `not(sub)` | both | keep if the sub-traversal yields something / nothing from the element | the sub-traversal, run once per distinct element, all elements together |
| `union([out("a"), in_("b")])` | both | concatenation of the branches' results | each branch on a copy of the frontier, one after another |
| `simple_path()` | both | keep traversers whose path has no element twice | none (paths are tracked) |
| `dedup()` | both | one traverser per element (edges by identity) | none |
| `limit(n)` | both | the first n traversers | none |
| `order(key, Order::Asc \| Order::Desc)` | both, not in a body | stable sort by the property; traversers lacking it dropped | vertex: batch read; edge: none |
| `ancestors(tree)` | vertex | each ancestor in a declared tree | the start vertices' batch read only |
| `descendants(tree, label)` | vertex | each descendant in a declared tree, of one vertex label or any; `NotPathIndexed` for a tree not declared | the starts' batch read and, beside it, one index query per distinct vertex not read yet (a guess, the answer for a vertex at the partition depth; a start whose place the run already read, as after `v`, skips it); then below that depth one query, above it one per level down to that depth and one per partition. The vertices found come with label and properties |
| `children(tree, label)` | vertex | each child in a declared tree, of one vertex label or any; `NotPathIndexed` for a tree the handle does not declare | one index query per distinct vertex; the children come with label and properties |
| `subtree_out_e(tree, label)` | vertex -> edge | the out-edges of `label` from the vertex and each of its descendants in the tree, with their properties; `label` must be in its `edge_labels` (`NotEdgeIndexed`), the tree declared (`NotPathIndexed`). A root's own edges are not indexed | as `descendants`, on the `labels` GSI: for a vertex at the partition depth the starts' batch read and, beside it, one query (none beside it for a start read already); below it one more query; above it one query per level down to it and one per partition, with no query of a root's own |
| `nearest(tree, sub)` | vertex | the vertex itself if `sub` yields something from it, else its nearest ancestor that does; dropped if none | the starts' batch read, then `sub` once over all distinct candidates |
| `repeat(body)` ... `.times(n)` | vertex | bounded repeats, below | one run of the body per round |

### Labels of a hop

Hops take a label as text or `Label` (that one), `None` (every label) or a `Labels` value.

- `Labels::all()`: one query per vertex and direction.
- `Labels::any_of(labels)`: one query per distinct label, vertex and direction, run concurrently. An empty set makes no query.
- `Labels::prefix(label)`: every label starting with it, the prefix itself included; one query, exact because labels hold no `#`.
- `.except(labels)` on any of them: the same queries, the excepted edges dropped in memory (for `any_of`, the excepted labels are not queried).
- `.only(labels)` on any of them: the same queries, only edges of these labels kept (for `any_of`, the others are not queried). `Labels::all().only(labels)` is one query per vertex and direction for any number of labels: the right choice where a vertex has few edges in that direction (a hierarchy node's incoming grants), `any_of` where it has many of other labels.
- A hop by key takes its labels as a list of labels (text or `Label`), not as `Labels`: a prefix or every label cannot be enumerated into keys, so it cannot be built.

### Sub-traversals: `where_`, `not`, `union`

- `where_` and `not` take an anonymous traversal (`Sub`, built from the free functions in `graph::anon`; the core's `Body` closure) that starts on the current kind and may end on either. `not(has_label(l))` is the negative label filter. A body that starts on edges does not compile on vertices; a filter-first body takes its start from where it is attached.
- The sub-traversal runs once per distinct element (an edge together with its direction), all elements together step by step, so hops share queries and the run's cache.
- Sub-traversal paths start at the element; `dedup`, `limit` and `simple_path` inside act per element.
- `union`: the branches are anonymous traversals (`graph::anon`); `identity()` is the traverser itself. All branches end on one kind. Duplicates are kept. A union without branches yields nothing.
- `where_`, `not` and `union` work in repeat bodies too; `order` and repeats do not.

### Repeats

Every repeat has a bound, so there is no unbounded walk. `repeat(body)` returns a value that offers only the modifiers (`emit`, `until`, `visit_once`) and `times(n)`, which closes it: a repeat without its bound takes no step, has no terminal and cannot be awaited, so leaving the bound out does not compile. The body is an anonymous traversal of plain steps (`repeat(out("knows"))`): repeats do not nest, also not inside `where_`, `not` or `union` branches. A repeat stops early on an empty frontier.

| Form | Core | Gremlin | Result |
|---|---|---|---|
| `repeat(body).times(n)` | `Repeat::times(n)` | `repeat().times(n)` | the traversers after exactly n rounds; 0 changes nothing |
| `repeat(body).emit().times(n)` | `Repeat::emit(n)` | `repeat().emit().times(n)` | rounds 1..=n together, without the start |
| `emit().repeat(body).times(n)` | `Repeat::emit_first(n)` | `emit().repeat().times(n)` | the start plus every round |
| `repeat(body).until(has(..)).times(max)` | `Repeat::until(cond, max)` | `repeat().until()` | after each round, traversers passing every filter leave as results; the start is not tested; traversers still looping at the bound are dropped |
| `.visit_once()` before `times` | `.visit_once()` | | each vertex taken at most once in the whole run: a breadth-first search, one query per reachable vertex and direction |

- `until` takes filters only (`has`, `has_label`, `has_key`, `has_not`, `has_where`, `has_id`, chained): `until(has_label("company").has("active", true))`. A condition with any other step does not compile; the same filter functions also serve as bodies, where they take the kind the context asks for.
- `emit` and `until` exclude each other, as the core's forms do: after one of them only `visit_once` and `times` are offered.
- The condition holds vertex filters only: `has_label`, `has`, `has_where`, `has_key`, `has_not`, `has_id`. Its reads go through the cache, one batch per round.
- With `visit_once`, the kept traverser's path is a shortest one. With `times(n)`, a walk that runs out of new vertices returns nothing.
- `dedup` in the body forgets between rounds; `simple_path` in the body stops a walk on a cycle.

### Tree steps

`ancestors`, `descendants`, `children`, `subtree_out_e` and `nearest` need a tree declared when the edges were written (see [guide.md](guide.md#declared-trees)). In a declared tree `descendants` and `children` read its GSIs: eventually consistent, and a vertex they find is not read again for its label or properties, only for its ancestors if `ancestors` or `nearest` follows. With the core, call `Traversal::indexed` with the same `Trees` before a terminal. `descendants`, `children` and `subtree_out_e` in a tree not declared (misspelled, or `indexed` not called) refuse the whole run with `NotPathIndexed` before any storage call, wherever the step sits, as does `subtree_out_e` of an edge label the tree does not declare (`NotEdgeIndexed`); `ancestors` and `nearest` read the vertex item and work in any tree, finding nothing in one never written. They jump, so paths record only the vertex reached (`nearest` adds nothing when it stays on the traverser's own vertex). Each traverser gets its own nearest.

## Terminals

All terminals are `async` methods on the traversal, with no storage argument (the handle supplies it); in the core they are `async` functions in `traversal` taking `&Traversal<..>` and the six storage closures. None reads more than the steps need, except where noted.

| Terminal | On | Returns | Extra cost |
|---|---|---|---|
| `ids` | vertex | `Vec<VertexId>` | none |
| `vertices` | vertex | `Vec<Vertex>` | batch read of vertices not yet cached; missing ones dropped |
| `edges` | edge | `Vec<EdgeWithProperties>` | none |
| `edges_with_paths` | edge | `Vec<(EdgeWithProperties, Option<TreePath>)>`: each edge with its source's path in the first tree by name whose `edge_labels` declares the edge's label and that placed the source, where the run learnt it (from `subtree_out_e` or a read of the source), else `None` | none |
| `paths` | both | `Vec<Vec<Element>>` | none |
| `count` | both | `usize` | none |
| `values(key)` | both | `Vec<Value>` of elements that have the key | vertices: batch read |
| `value_rows(keys)` | both | `Vec<Vec<Option<Value>>>`, one row per existing element | vertices: batch read |
| `group_count` | both | `BTreeMap<Element, usize>` | none |
| `group_count_by_label` | both | `BTreeMap<Label, usize>` | vertices: batch read |
| `group_count_by(key)` | both | `BTreeMap<Value, usize>`, elements lacking the key not counted | vertices: batch read |

In the core, `traversal::edges` shares its name with `logic::edges`; import it by module path when both are needed.

## Recipes

- Top n by arrivals: `group_count`, then sort on the client. There is no server-side top n.
- Effective permission with a declared tree (a block on the node or any ancestor wins, else the nearest grant), the user known: `g.v_unchecked([node]).not(union([identity(), ancestors(tree)]).in_e_from(["blocked"], [user])).nearest(tree, in_e_from(grants, [user])).in_e_from(grants, [user]).edges()`. Three calls for a path of up to 25 nodes and 3 grant labels: the node's read (its ancestors), one batch for the blocks, one for the grants on the whole path; the last hop reads nothing new. Without a tree: a `not` over a union of walks up, `emit().repeat(up).times(depth)`, and the client picking the shortest path.

## Not expressible

- `order` by more than one key, or by id or label.
- Nested `repeat`, also inside `where_`, `not` and `union` in a body; `until` with a sub-traversal condition.
- Edge starts (`E()`), a full scan (`V()`).
- Server-side top n; aggregation over values (sum, mean, max).
- `choose`, `coalesce`, side effects, `select`/`as`.
- Depth bounds on `descendants`; a `parent` tree step (the parent is the last of a vertex's ancestors).
- An index on edge properties.
