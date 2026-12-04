//! Gremlin-like traversals: a start set and a list of steps, run one frontier at a time.
//! Pure, like `logic`: storage comes in as closures.
//!
//! Results are a bag: a vertex reached twice comes back twice. Their order is unspecified.

use std::collections::{HashMap, HashSet};

use futures_util::{StreamExt, TryStreamExt, stream};

use crate::domain::{Direction, Indexes, Label, Predicate, PropertyKey, Value, Vertex, VertexId};
use crate::keys::{
    EdgeItem, Key, KeyRange, Record, index_prefix, range_of, vertex_from_index_key,
    vertex_from_range_key,
};
use crate::logic::{self, GraphError, StoreError, get_vertex, storage};

/// Storage calls in flight at once while a frontier is expanded or loaded.
const CONCURRENCY: usize = 16;

#[derive(Debug, Clone, PartialEq, Eq)]
enum Step {
    Out(Option<Label>),
    In(Option<Label>),
    Both(Option<Label>),
    Dedup,
    Limit(usize),
    HasLabel(Label),
    Has(PropertyKey, Value),
    HasWhere(PropertyKey, Predicate),
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Start {
    Ids(Vec<VertexId>),
    Has(PropertyKey, Value),
    Range(KeyRange),
}

/// What a traversal is made of: a plain step, or a bounded repeat of plain steps.
/// A repeat holds only [`Step`]s, so repeats cannot nest.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Stage {
    Step(Step),
    Repeat {
        body: Vec<Step>,
        times: usize,
        emit: bool,
    },
}

/// A traversal, built step by step and run with [`ids`] or [`vertices`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Traversal {
    start: Start,
    stages: Vec<Stage>,
}

/// The steps a [`Traversal::repeat`] applies each round. It has no `repeat` of its own,
/// so a body cannot hold another repeat.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Body(Vec<Step>);

impl Body {
    /// Moves along outgoing edges of `label`, or of every label for `None`.
    pub fn out(self, label: impl Into<Option<Label>>) -> Self {
        self.then(Step::Out(label.into()))
    }

    /// Moves along incoming edges of `label`, or of every label for `None`.
    pub fn in_(self, label: impl Into<Option<Label>>) -> Self {
        self.then(Step::In(label.into()))
    }

    /// Moves along outgoing and incoming edges; a self-loop yields its vertex twice.
    pub fn both(self, label: impl Into<Option<Label>>) -> Self {
        self.then(Step::Both(label.into()))
    }

    /// Keeps one traverser at each vertex.
    pub fn dedup(self) -> Self {
        self.then(Step::Dedup)
    }

    /// Keeps `n` traversers, unspecified which.
    pub fn limit(self, n: usize) -> Self {
        self.then(Step::Limit(n))
    }

    /// Keeps vertices with this label.
    pub fn has_label(self, label: Label) -> Self {
        self.then(Step::HasLabel(label))
    }

    /// Keeps vertices whose property `key` equals `value`; a vertex without the key is dropped.
    pub fn has(self, key: PropertyKey, value: Value) -> Self {
        self.then(Step::Has(key, value))
    }

    /// Keeps vertices whose property `key` satisfies `predicate`; a vertex without the key is dropped.
    pub fn has_where(self, key: PropertyKey, predicate: Predicate) -> Self {
        self.then(Step::HasWhere(key, predicate))
    }

    fn then(mut self, step: Step) -> Self {
        self.0.push(step);
        self
    }
}

impl Traversal {
    /// Starts at the vertices with these ids; ids of vertices that do not exist are dropped.
    pub fn v(ids: impl IntoIterator<Item = VertexId>) -> Self {
        Self {
            start: Start::Ids(ids.into_iter().collect()),
            stages: Vec::new(),
        }
    }

    /// Starts at every vertex whose property `key` equals `value`, read from the value index.
    /// Refused unless `indexes` declares an equality index on `key`: there is no scan to fall back on.
    ///
    /// Finds only vertices added with `key` declared; reads the whole index partition.
    pub fn v_has(indexes: &Indexes, key: PropertyKey, value: Value) -> Result<Self, GraphError> {
        if !indexes.get(&key).is_some_and(|k| k.equality()) {
            return Err(GraphError::NotIndexed(key));
        }
        Ok(Self {
            start: Start::Has(key, value),
            stages: Vec::new(),
        })
    }

    /// Starts at every vertex whose property `key` satisfies `predicate`, read from the range
    /// index with one paged query. Refused unless `indexes` declares a range index on `key`,
    /// and for a predicate the index cannot answer (`Neq`, a bool, mixed types, text with NUL):
    /// there is no scan to fall back on.
    ///
    /// Finds only vertices added with `key` range-declared; results are not in value order.
    pub fn v_has_where(
        indexes: &Indexes,
        key: PropertyKey,
        predicate: Predicate,
    ) -> Result<Self, GraphError> {
        if !indexes.get(&key).is_some_and(|k| k.range()) {
            return Err(GraphError::NotIndexed(key));
        }
        let range = range_of(&key, &predicate).ok_or(GraphError::NotRangeIndexable(predicate))?;
        Ok(Self {
            start: Start::Range(range),
            stages: Vec::new(),
        })
    }

    fn then(mut self, step: Step) -> Self {
        self.stages.push(Stage::Step(step));
        self
    }

    /// Applies the body `times` times, each to the traversers the last round left; the result
    /// is what the last round leaves. `times` is mandatory: 0 changes nothing, and the repeat
    /// stops early once no traverser is left.
    pub fn repeat(self, body: impl FnOnce(Body) -> Body, times: usize) -> Self {
        self.repeat_stage(body, times, false)
    }

    /// Like [`repeat`](Self::repeat), but the result is every round's traversers together: after
    /// 1, 2, ..., `times` applications, as a bag. The start traversers are not part of it.
    pub fn repeat_emit(self, body: impl FnOnce(Body) -> Body, times: usize) -> Self {
        self.repeat_stage(body, times, true)
    }

    fn repeat_stage(mut self, body: impl FnOnce(Body) -> Body, times: usize, emit: bool) -> Self {
        let body = body(Body(Vec::new())).0;
        self.stages.push(Stage::Repeat { body, times, emit });
        self
    }

    /// Moves along outgoing edges of `label`, or of every label for `None`.
    pub fn out(self, label: impl Into<Option<Label>>) -> Self {
        self.then(Step::Out(label.into()))
    }

    /// Moves along incoming edges of `label`, or of every label for `None`.
    pub fn in_(self, label: impl Into<Option<Label>>) -> Self {
        self.then(Step::In(label.into()))
    }

    /// Moves along outgoing and incoming edges; a self-loop yields its vertex twice.
    pub fn both(self, label: impl Into<Option<Label>>) -> Self {
        self.then(Step::Both(label.into()))
    }

    /// Keeps one traverser at each vertex.
    pub fn dedup(self) -> Self {
        self.then(Step::Dedup)
    }

    /// Keeps `n` traversers, unspecified which. Steps before it still read everything they match.
    pub fn limit(self, n: usize) -> Self {
        self.then(Step::Limit(n))
    }

    /// Keeps vertices with this label.
    pub fn has_label(self, label: Label) -> Self {
        self.then(Step::HasLabel(label))
    }

    /// Keeps vertices whose property `key` equals `value`; a vertex without the key is dropped.
    pub fn has(self, key: PropertyKey, value: Value) -> Self {
        self.then(Step::Has(key, value))
    }

    /// Keeps vertices whose property `key` satisfies `predicate`; a vertex without the key is
    /// dropped, also for `Neq`.
    pub fn has_where(self, key: PropertyKey, predicate: Predicate) -> Self {
        self.then(Step::HasWhere(key, predicate))
    }
}

/// Vertices read during one run; `None` for an id with no vertex.
type Cache = HashMap<VertexId, Option<Vertex>>;

fn distinct(ids: &[VertexId]) -> Vec<&VertexId> {
    let mut ids: Vec<&VertexId> = ids.iter().collect();
    ids.sort();
    ids.dedup();
    ids
}

/// Reads the vertices of `ids` that are not cached yet, each once.
// shortcut: one GetItem per vertex; move to BatchGetItem when frontiers get wide.
async fn load<G, GF>(
    cache: &mut Cache,
    ids: &[VertexId],
    get_vertex_fn: &G,
) -> Result<(), GraphError>
where
    G: Fn(Key) -> GF,
    GF: Future<Output = Result<Option<Record>, StoreError>>,
{
    let missing = distinct(ids)
        .into_iter()
        .filter(|id| !cache.contains_key(*id));
    let read: Vec<(VertexId, Option<Vertex>)> =
        stream::iter(missing)
            .map(|id| async move {
                Ok::<_, GraphError>((id.clone(), get_vertex(id, get_vertex_fn).await?))
            })
            .buffer_unordered(CONCURRENCY)
            .try_collect()
            .await?;
    cache.extend(read);
    Ok(())
}

/// One hop: every traverser is replaced by its neighbours. Each distinct vertex is queried
/// once per direction, however many traversers sit on it.
async fn expand<E, EF>(
    frontier: Vec<VertexId>,
    directions: &[Direction],
    label: Option<&Label>,
    query_edges_fn: &E,
) -> Result<Vec<VertexId>, GraphError>
where
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
{
    let lookups = distinct(&frontier)
        .into_iter()
        .flat_map(|vertex| directions.iter().map(move |direction| (vertex, *direction)));
    let neighbours: HashMap<(&VertexId, usize), Vec<VertexId>> = stream::iter(lookups)
        .map(|(vertex, direction)| async move {
            let found = logic::edges(direction, vertex, label, query_edges_fn).await?;
            let ids = found.into_iter().map(|found| match direction {
                Direction::Out => found.edge.target,
                Direction::In => found.edge.source,
            });
            Ok::<_, GraphError>(((vertex, direction as usize), ids.collect()))
        })
        .buffer_unordered(CONCURRENCY)
        .try_collect()
        .await?;
    Ok(frontier
        .iter()
        .flat_map(|vertex| {
            directions
                .iter()
                .map(move |direction| (vertex, *direction as usize))
        })
        .flat_map(|at| neighbours[&at].iter().cloned())
        .collect())
}

/// The traversers whose vertex satisfies `keep`.
async fn filter<G, GF>(
    frontier: Vec<VertexId>,
    cache: &mut Cache,
    get_vertex_fn: &G,
    keep: impl Fn(&Vertex) -> bool,
) -> Result<Vec<VertexId>, GraphError>
where
    G: Fn(Key) -> GF,
    GF: Future<Output = Result<Option<Record>, StoreError>>,
{
    load(cache, &frontier, get_vertex_fn).await?;
    Ok(frontier
        .into_iter()
        .filter(|id| cache[id].as_ref().is_some_and(&keep))
        .collect())
}

/// One step applied to a frontier.
async fn apply<E, EF, G, GF>(
    step: &Step,
    mut frontier: Vec<VertexId>,
    query_edges_fn: &E,
    get_vertex_fn: &G,
    cache: &mut Cache,
) -> Result<Vec<VertexId>, GraphError>
where
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    G: Fn(Key) -> GF,
    GF: Future<Output = Result<Option<Record>, StoreError>>,
{
    Ok(match step {
        Step::Out(label) => {
            expand(frontier, &[Direction::Out], label.as_ref(), query_edges_fn).await?
        }
        Step::In(label) => {
            expand(frontier, &[Direction::In], label.as_ref(), query_edges_fn).await?
        }
        Step::Both(label) => {
            let directions = [Direction::Out, Direction::In];
            expand(frontier, &directions, label.as_ref(), query_edges_fn).await?
        }
        Step::Dedup => {
            let mut seen = HashSet::new();
            frontier
                .into_iter()
                .filter(|id| seen.insert(id.clone()))
                .collect()
        }
        Step::Limit(n) => {
            frontier.truncate(*n);
            frontier
        }
        Step::HasLabel(label) => {
            filter(frontier, cache, get_vertex_fn, |v| v.label == *label).await?
        }
        Step::Has(key, value) => {
            let keep = |v: &Vertex| v.properties.get(key) == Some(value);
            filter(frontier, cache, get_vertex_fn, keep).await?
        }
        Step::HasWhere(key, predicate) => {
            let keep = |v: &Vertex| v.properties.get(key).is_some_and(|x| predicate.test(x));
            filter(frontier, cache, get_vertex_fn, keep).await?
        }
    })
}

async fn run<E, EF, G, GF, Q, QF, R, RF>(
    traversal: &Traversal,
    query_edges_fn: &E,
    get_vertex_fn: &G,
    query_prefix_fn: Q,
    query_range_fn: R,
    cache: &mut Cache,
) -> Result<Vec<VertexId>, GraphError>
where
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    G: Fn(Key) -> GF,
    GF: Future<Output = Result<Option<Record>, StoreError>>,
    Q: FnOnce(Key) -> QF,
    QF: Future<Output = Result<Vec<Key>, StoreError>>,
    R: FnOnce(KeyRange) -> RF,
    RF: Future<Output = Result<Vec<Key>, StoreError>>,
{
    let mut frontier: Vec<VertexId> = match &traversal.start {
        Start::Ids(ids) => {
            load(cache, ids, get_vertex_fn).await?;
            ids.iter()
                .filter(|id| cache[*id].is_some())
                .cloned()
                .collect()
        }
        // Index items are written with their vertex, so the vertices need no existence read.
        Start::Has(key, value) => query_prefix_fn(index_prefix(key, value))
            .await
            .map_err(storage)?
            .into_iter()
            .map(|k| vertex_from_index_key(&k).ok_or(GraphError::CorruptKey(k)))
            .collect::<Result<_, _>>()?,
        Start::Range(range) if range.is_empty() => Vec::new(),
        Start::Range(range) => query_range_fn(range.clone())
            .await
            .map_err(storage)?
            .into_iter()
            .map(|k| vertex_from_range_key(&k).ok_or(GraphError::CorruptKey(k)))
            .collect::<Result<_, _>>()?,
    };
    for stage in &traversal.stages {
        match stage {
            Stage::Step(step) => {
                frontier = apply(step, frontier, query_edges_fn, get_vertex_fn, cache).await?;
            }
            Stage::Repeat { body, times, emit } => {
                let mut emitted = Vec::new();
                for _ in 0..*times {
                    if frontier.is_empty() {
                        break;
                    }
                    for step in body {
                        frontier =
                            apply(step, frontier, query_edges_fn, get_vertex_fn, cache).await?;
                    }
                    if *emit {
                        emitted.extend(frontier.iter().cloned());
                    }
                }
                if *emit {
                    frontier = emitted;
                }
            }
        }
    }
    Ok(frontier)
}

/// Runs `traversal` and returns the ids of the vertices it ends on. `query_edges_fn` and
/// `get_vertex_fn` are the storage closures of `logic::edges` and `logic::get_vertex`;
/// they are called many times. `query_prefix_fn` returns every key under a prefix and
/// `query_range_fn` every key of a [`KeyRange`]; each is called at most once, for an index
/// or a range start.
pub async fn ids<E, EF, G, GF, Q, QF, R, RF>(
    traversal: &Traversal,
    query_edges_fn: E,
    get_vertex_fn: G,
    query_prefix_fn: Q,
    query_range_fn: R,
) -> Result<Vec<VertexId>, GraphError>
where
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    G: Fn(Key) -> GF,
    GF: Future<Output = Result<Option<Record>, StoreError>>,
    Q: FnOnce(Key) -> QF,
    QF: Future<Output = Result<Vec<Key>, StoreError>>,
    R: FnOnce(KeyRange) -> RF,
    RF: Future<Output = Result<Vec<Key>, StoreError>>,
{
    let mut cache = Cache::new();
    run(
        traversal,
        &query_edges_fn,
        &get_vertex_fn,
        query_prefix_fn,
        query_range_fn,
        &mut cache,
    )
    .await
}

/// Like [`ids`], but returns the vertices with their labels and properties.
pub async fn vertices<E, EF, G, GF, Q, QF, R, RF>(
    traversal: &Traversal,
    query_edges_fn: E,
    get_vertex_fn: G,
    query_prefix_fn: Q,
    query_range_fn: R,
) -> Result<Vec<Vertex>, GraphError>
where
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    G: Fn(Key) -> GF,
    GF: Future<Output = Result<Option<Record>, StoreError>>,
    Q: FnOnce(Key) -> QF,
    QF: Future<Output = Result<Vec<Key>, StoreError>>,
    R: FnOnce(KeyRange) -> RF,
    RF: Future<Output = Result<Vec<Key>, StoreError>>,
{
    let mut cache = Cache::new();
    let found = run(
        traversal,
        &query_edges_fn,
        &get_vertex_fn,
        query_prefix_fn,
        query_range_fn,
        &mut cache,
    )
    .await?;
    load(&mut cache, &found, &get_vertex_fn).await?;
    Ok(found.iter().filter_map(|id| cache[id].clone()).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::collections::BTreeMap;

    use crate::domain::{Edge, IndexKind};
    use crate::keys::{edge_key, vertex_key};

    /// The fixture graph, counting storage calls.
    ///
    /// People alice (age 42), bob (age 30), carol (age 42) and eve; robot dave (no properties).
    /// alice knows bob and carol; bob and carol know dave; alice likes dave; eve knows eve.
    struct Store {
        items: BTreeMap<Key, Item>,
        /// Prefix queries, for edges and for the value index alike.
        queries: Cell<usize>,
        gets: Cell<usize>,
        ranges: Cell<usize>,
    }

    enum Item {
        Vertex(Record),
        Edge(BTreeMap<String, Value>),
        Index,
    }

    fn v(id: &str) -> VertexId {
        VertexId::parse(id).unwrap()
    }

    fn label(name: &str) -> Label {
        Label::parse(name).unwrap()
    }

    impl Store {
        fn new() -> Self {
            let mut items = BTreeMap::new();
            let vertices = [
                ("alice", "person", Some(42)),
                ("bob", "person", Some(30)),
                ("carol", "person", Some(42)),
                ("eve", "person", None),
                ("dave", "robot", None),
            ];
            for (id, label, age) in vertices {
                let record = Record {
                    label: label.into(),
                    properties: age
                        .map(|a| ("age".to_owned(), Value::Int(a)))
                        .into_iter()
                        .collect(),
                    degree: 0,
                    revision: 0,
                };
                items.insert(vertex_key(&v(id)), Item::Vertex(record));
            }
            let edges = [
                ("alice", "knows", "bob"),
                ("alice", "knows", "carol"),
                ("bob", "knows", "dave"),
                ("carol", "knows", "dave"),
                ("alice", "likes", "dave"),
                ("eve", "knows", "eve"),
            ];
            for (source, name, target) in edges {
                let edge = Edge {
                    source: v(source),
                    label: label(name),
                    target: v(target),
                };
                items.insert(edge_key(Direction::Out, &edge), Item::Edge(BTreeMap::new()));
                items.insert(edge_key(Direction::In, &edge), Item::Edge(BTreeMap::new()));
            }
            Self {
                items,
                queries: Cell::new(0),
                gets: Cell::new(0),
                ranges: Cell::new(0),
            }
        }

        fn under(&self, prefix: &Key) -> impl Iterator<Item = (&Key, &Item)> {
            (self.items.iter()).filter(|(k, _)| k.pk == prefix.pk && k.sk.starts_with(&prefix.sk))
        }

        async fn query(&self, prefix: Key) -> Result<Vec<Key>, StoreError> {
            self.queries.set(self.queries.get() + 1);
            Ok(self.under(&prefix).map(|(k, _)| k.clone()).collect())
        }

        async fn query_edges(&self, prefix: Key) -> Result<Vec<EdgeItem>, StoreError> {
            self.queries.set(self.queries.get() + 1);
            let edge = |(key, item): (&Key, &Item)| match item {
                Item::Edge(properties) => Some(EdgeItem {
                    key: key.clone(),
                    properties: properties.clone(),
                }),
                _ => None,
            };
            Ok(self.under(&prefix).filter_map(edge).collect())
        }

        async fn get(&self, key: Key) -> Result<Option<Record>, StoreError> {
            self.gets.set(self.gets.get() + 1);
            Ok(match self.items.get(&key) {
                Some(Item::Vertex(record)) => Some(record.clone()),
                _ => None,
            })
        }

        async fn range(&self, range: KeyRange) -> Result<Vec<Key>, StoreError> {
            self.ranges.set(self.ranges.get() + 1);
            Ok(self
                .items
                .keys()
                .filter(|k| k.pk == range.pk)
                .filter(|k| range.from.as_ref().is_none_or(|from| k.sk >= *from))
                .filter(|k| range.to.as_ref().is_none_or(|to| k.sk <= *to))
                .cloned()
                .collect())
        }

        /// The ids the traversal ends on, sorted: result order is unspecified.
        async fn ids(&self, traversal: Traversal) -> Vec<String> {
            let found = ids(
                &traversal,
                |k| self.query_edges(k),
                |k| self.get(k),
                |k| self.query(k),
                |r| self.range(r),
            )
            .await
            .unwrap();
            let mut found: Vec<String> = found.iter().map(|id| id.as_str().to_owned()).collect();
            found.sort();
            found
        }
    }

    fn start(ids: &[&str]) -> Traversal {
        Traversal::v(ids.iter().map(|id| v(id)))
    }

    #[tokio::test]
    async fn a_start_keeps_the_vertices_that_exist() {
        let store = Store::new();
        assert_eq!(
            store.ids(start(&["alice", "ghost", "dave"])).await,
            vec!["alice", "dave"]
        );
    }

    /// Given alice knows bob and carol and likes dave, when out is taken with and without a label,
    /// then the label narrows it.
    #[tokio::test]
    async fn out_follows_outgoing_edges() {
        let store = Store::new();
        assert_eq!(
            store.ids(start(&["alice"]).out(label("knows"))).await,
            vec!["bob", "carol"]
        );
        assert_eq!(
            store.ids(start(&["alice"]).out(None)).await,
            vec!["bob", "carol", "dave"]
        );
        assert_eq!(
            store.ids(start(&["dave"]).out(None)).await,
            Vec::<String>::new()
        );
    }

    /// Given bob and carol know dave and alice likes him, when in is taken from dave,
    /// then all three come back, or only alice for likes.
    #[tokio::test]
    async fn in_follows_incoming_edges() {
        let store = Store::new();
        assert_eq!(
            store.ids(start(&["dave"]).in_(None)).await,
            vec!["alice", "bob", "carol"]
        );
        assert_eq!(
            store.ids(start(&["dave"]).in_(label("likes"))).await,
            vec!["alice"]
        );
    }

    /// Given alice knows bob and bob knows dave, when both is taken from bob,
    /// then dave (out) and alice (in) come back.
    #[tokio::test]
    async fn both_follows_outgoing_and_incoming_edges() {
        let store = Store::new();
        assert_eq!(
            store.ids(start(&["bob"]).both(label("knows"))).await,
            vec!["alice", "dave"]
        );
    }

    #[tokio::test]
    async fn both_yields_a_self_loop_vertex_twice() {
        let store = Store::new();
        assert_eq!(
            store.ids(start(&["eve"]).both(None)).await,
            vec!["eve", "eve"]
        );
    }

    /// Given two paths from alice to dave over knows, when two hops are taken,
    /// then dave comes back once per path.
    #[tokio::test]
    async fn two_paths_to_a_vertex_yield_it_twice() {
        let store = Store::new();
        let two_hops = start(&["alice"]).out(label("knows")).out(label("knows"));
        assert_eq!(store.ids(two_hops).await, vec!["dave", "dave"]);
    }

    /// Given alice is started from twice, when out is taken, then her neighbours come back
    /// once per traverser, but she is read and queried once.
    #[tokio::test]
    async fn a_vertex_holding_several_traversers_is_read_and_queried_once() {
        let store = Store::new();
        assert_eq!(
            store
                .ids(start(&["alice", "alice"]).out(label("knows")))
                .await,
            vec!["bob", "bob", "carol", "carol"]
        );
        assert_eq!((store.gets.get(), store.queries.get()), (1, 1));
    }

    /// Two hops from alice: one read for the start, one query for alice, one each for bob and carol.
    #[tokio::test]
    async fn a_hop_costs_one_query_per_distinct_vertex() {
        let store = Store::new();
        store
            .ids(start(&["alice"]).out(label("knows")).out(label("knows")))
            .await;
        assert_eq!((store.gets.get(), store.queries.get()), (1, 3));
    }

    #[tokio::test]
    async fn an_empty_frontier_makes_no_storage_calls() {
        let store = Store::new();
        assert_eq!(
            store.ids(start(&["ghost"]).out(None).both(None)).await,
            Vec::<String>::new()
        );
        assert_eq!((store.gets.get(), store.queries.get()), (1, 0));
    }

    #[tokio::test]
    async fn a_storage_failure_stops_the_traversal() {
        let store = Store::new();
        let failed = ids(
            &start(&["alice"]).out(None),
            |_| async { Err(StoreError::Other("throttled".into())) },
            |k| store.get(k),
            |k| store.query(k),
            |r| store.range(r),
        )
        .await;
        assert_eq!(failed, Err(GraphError::Storage("throttled".into())));
    }

    /// Given dave is reached twice, when dedup follows, then he comes back once.
    #[tokio::test]
    async fn dedup_keeps_one_traverser_at_each_vertex() {
        let store = Store::new();
        let reached = start(&["alice"]).out(None).out(None).in_(label("knows"));
        assert_eq!(
            store.ids(reached.clone()).await,
            vec!["bob", "bob", "carol", "carol"]
        );
        assert_eq!(store.ids(reached.dedup()).await, vec!["bob", "carol"]);
    }

    /// Given alice has three neighbours, when the limit is 2, then two of the three come back.
    #[tokio::test]
    async fn limit_keeps_that_many_traversers() {
        let store = Store::new();
        let two = store.ids(start(&["alice"]).out(None).limit(2)).await;
        assert_eq!(two.len(), 2);
        assert!(
            two.iter()
                .all(|id| ["bob", "carol", "dave"].contains(&id.as_str()))
        );
        assert_ne!(two[0], two[1]);
        assert_eq!(
            store.ids(start(&["alice"]).out(None).limit(0)).await,
            Vec::<String>::new()
        );
        assert_eq!(
            store.ids(start(&["alice"]).out(None).limit(9)).await,
            vec!["bob", "carol", "dave"]
        );
    }

    fn age() -> PropertyKey {
        PropertyKey::parse("age").unwrap()
    }

    /// Given alice's neighbours are two people and a robot, when has_label is applied,
    /// then only that label remains.
    #[tokio::test]
    async fn has_label_keeps_vertices_of_that_label() {
        let store = Store::new();
        let neighbours = start(&["alice"]).out(None);
        assert_eq!(
            store
                .ids(neighbours.clone().has_label(label("person")))
                .await,
            vec!["bob", "carol"]
        );
        assert_eq!(
            store.ids(neighbours.has_label(label("robot"))).await,
            vec!["dave"]
        );
    }

    /// Given bob is 30, carol is 42 and dave has no age, when has(age, ..) is applied,
    /// then only an equal value of the same type matches, and dave never does.
    #[tokio::test]
    async fn has_keeps_vertices_whose_property_equals_the_value() {
        let store = Store::new();
        let neighbours = start(&["alice"]).out(None);
        assert_eq!(
            store
                .ids(neighbours.clone().has(age(), Value::Int(42)))
                .await,
            vec!["carol"]
        );
        assert_eq!(
            store
                .ids(neighbours.clone().has(age(), Value::Int(30)))
                .await,
            vec!["bob"]
        );
        assert_eq!(
            store
                .ids(neighbours.clone().has(age(), Value::Str("42".into())))
                .await,
            Vec::<String>::new()
        );
        assert_eq!(
            store.ids(neighbours.has(age(), Value::Int(7))).await,
            Vec::<String>::new()
        );
    }

    /// Two filters over alice's three neighbours: alice and each neighbour are read once.
    #[tokio::test]
    async fn a_vertex_is_read_once_per_run_however_many_filters_look_at_it() {
        let store = Store::new();
        let filtered = start(&["alice"])
            .out(None)
            .has_label(label("person"))
            .has(age(), Value::Int(42));
        assert_eq!(store.ids(filtered).await, vec!["carol"]);
        assert_eq!(store.gets.get(), 4);
    }

    /// Given alice knows bob and carol, when the traversal is run for vertices,
    /// then both come back with label and properties, each read once.
    #[tokio::test]
    async fn vertices_returns_labels_and_properties() {
        let store = Store::new();
        let traversal = start(&["alice"]).out(label("knows"));
        let mut found = vertices(
            &traversal,
            |k| store.query_edges(k),
            |k| store.get(k),
            |k| store.query(k),
            |r| store.range(r),
        )
        .await
        .unwrap();
        found.sort_by(|a, b| a.id.cmp(&b.id));

        let person = |id: &str, years| Vertex {
            id: v(id),
            label: label("person"),
            properties: [(age(), Value::Int(years))].into(),
        };
        assert_eq!(found, vec![person("bob", 30), person("carol", 42)]);
        assert_eq!(store.gets.get(), 3);
    }

    /// A store filled through `add_vertex`, so the write side and the index start must agree.
    async fn indexed_people(indexed: &Indexes) -> Store {
        let mut store = Store::new();
        store.items.clear();
        let items = std::cell::RefCell::new(BTreeMap::new());
        let people = [
            ("alice", Value::Int(42), "Alice"),
            ("bob", Value::Int(30), "Bob #1"),
            ("carol", Value::Int(42), "Carol"),
            ("dan", Value::Str("42".into()), "Dan"),
        ];
        for (id, years, name) in people {
            let vertex = Vertex {
                id: v(id),
                label: label("person"),
                properties: [
                    (age(), years),
                    (PropertyKey::parse("name").unwrap(), Value::Str(name.into())),
                    (PropertyKey::parse("shoe").unwrap(), Value::Int(44)),
                ]
                .into(),
            };
            let put = |write: crate::keys::VertexWrite| async {
                let mut items = items.borrow_mut();
                items.insert(write.key, Item::Vertex(write.record));
                items.extend(write.index.into_iter().map(|k| (k, Item::Index)));
                Ok(())
            };
            crate::logic::add_vertex(&vertex, indexed, put)
                .await
                .unwrap();
        }
        store.items = items.into_inner();
        store
    }

    fn declared(keys: &[&str]) -> Indexes {
        keys.iter()
            .map(|k| (PropertyKey::parse(k).unwrap(), IndexKind::Equality))
            .collect()
    }

    /// Given alice and carol are 42, bob is 30 and dan's age is the text "42", with age indexed,
    /// when a traversal starts from age = 42, then alice and carol are found
    /// with one query and no vertex reads.
    #[tokio::test]
    async fn an_index_start_finds_the_vertices_with_that_value() {
        let indexed = declared(&["age", "name"]);
        let store = indexed_people(&indexed).await;

        let aged = |value| Traversal::v_has(&indexed, age(), value).unwrap();
        assert_eq!(
            store.ids(aged(Value::Int(42))).await,
            vec!["alice", "carol"]
        );
        assert_eq!((store.gets.get(), store.queries.get()), (0, 1));
        assert_eq!(store.ids(aged(Value::Str("42".into()))).await, vec!["dan"]);
        assert_eq!(store.ids(aged(Value::Int(7))).await, Vec::<String>::new());
    }

    #[tokio::test]
    async fn an_index_start_finds_a_text_value_containing_the_separator() {
        let indexed = declared(&["age", "name"]);
        let store = indexed_people(&indexed).await;
        let name = PropertyKey::parse("name").unwrap();

        let named = Traversal::v_has(&indexed, name, Value::Str("Bob #1".into())).unwrap();
        assert_eq!(store.ids(named).await, vec!["bob"]);
    }

    /// Given shoe size is stored but not declared, when a traversal starts from it,
    /// then it is refused instead of returning nothing.
    #[tokio::test]
    async fn an_index_start_on_an_undeclared_key_is_refused() {
        let shoe = PropertyKey::parse("shoe").unwrap();
        assert_eq!(
            Traversal::v_has(&declared(&["age"]), shoe.clone(), Value::Int(44)),
            Err(GraphError::NotIndexed(shoe))
        );
    }

    /// Given the fixture graph plus an index item for alice, when steps follow an index start,
    /// then they run from the vertices it found.
    #[tokio::test]
    async fn steps_follow_an_index_start() {
        let mut store = Store::new();
        store.items.insert(
            crate::keys::index_key(&age(), &Value::Int(42), &v("alice")),
            Item::Index,
        );

        let indexed = declared(&["age"]);
        let friends = Traversal::v_has(&indexed, age(), Value::Int(42))
            .unwrap()
            .out(label("knows"))
            .has(age(), Value::Int(30));
        assert_eq!(store.ids(friends).await, vec!["bob"]);
    }
    fn knows() -> Label {
        label("knows")
    }

    /// Given alice knows bob and carol, who both know dave, when out(knows) is repeated n times,
    /// then the traversers are those after exactly n hops: 0 leaves alice, 1 bob and carol,
    /// 2 dave twice (once per path), 3 nobody (dave knows no one).
    #[tokio::test]
    async fn repeat_applies_the_body_exactly_n_times() {
        let store = Store::new();
        let hops = |n| start(&["alice"]).repeat(|b| b.out(knows()), n);
        assert_eq!(store.ids(hops(0)).await, vec!["alice"]);
        assert_eq!(store.ids(hops(1)).await, vec!["bob", "carol"]);
        assert_eq!(store.ids(hops(2)).await, vec!["dave", "dave"]);
        assert_eq!(store.ids(hops(3)).await, Vec::<String>::new());
    }

    /// Given times is 0, then the traversers are unchanged and nothing but the start is read.
    #[tokio::test]
    async fn repeat_zero_times_makes_no_storage_calls_beyond_the_start() {
        let store = Store::new();
        store
            .ids(start(&["alice"]).repeat(|b| b.out(knows()), 0))
            .await;
        assert_eq!((store.gets.get(), store.queries.get()), (1, 0));
    }

    /// Given dave knows no one, when the repeat is bounded far beyond that, then it stops
    /// once the frontier is empty: the same calls for 3 rounds and for 50.
    #[tokio::test]
    async fn repeat_stops_early_on_an_empty_frontier() {
        let store = Store::new();
        let hops = |n| start(&["alice"]).repeat(|b| b.out(knows()), n);
        store.ids(hops(3)).await;
        // one read for alice; queries for alice, bob and carol, then dave
        assert_eq!((store.gets.get(), store.queries.get()), (1, 4));

        let store = Store::new();
        store.ids(hops(50)).await;
        assert_eq!((store.gets.get(), store.queries.get()), (1, 4));
    }

    /// Two rounds from alice: one read for the start, one query for alice, one each for bob
    /// and carol; dave holds two traversers at the end but is never queried.
    #[tokio::test]
    async fn a_two_round_repeat_costs_one_query_per_distinct_vertex_and_round() {
        let store = Store::new();
        store
            .ids(start(&["alice"]).repeat(|b| b.out(knows()), 2))
            .await;
        assert_eq!((store.gets.get(), store.queries.get()), (1, 3));
    }

    /// Given eve knows herself, when out(knows) is repeated 3 times, then the bound ends it:
    /// she is the one traverser after every round, and each round queries her once.
    #[tokio::test]
    async fn repeat_over_a_cycle_ends_at_the_bound() {
        let store = Store::new();
        assert_eq!(
            store
                .ids(start(&["eve"]).repeat(|b| b.out(knows()), 3))
                .await,
            vec!["eve"]
        );
        assert_eq!((store.gets.get(), store.queries.get()), (1, 3));
    }

    /// Given a body of in_(knows) then has_label(person), when repeated twice from dave,
    /// then round 1 finds bob and carol and round 2 alice once per path; every vertex is
    /// read once: dave, bob, carol, alice (4 reads), and queried for in_ once per round and
    /// vertex: dave, bob, carol (3 queries).
    #[tokio::test]
    async fn a_body_may_have_several_steps() {
        let store = Store::new();
        let up = start(&["dave"]).repeat(|b| b.in_(knows()).has_label(label("person")), 2);
        assert_eq!(store.ids(up).await, vec!["alice", "alice"]);
        assert_eq!((store.gets.get(), store.queries.get()), (4, 3));
    }

    /// Given alice likes dave, who is known by bob and carol, who are known by alice,
    /// when steps come before and after a repeat, then they run on its input and its output.
    #[tokio::test]
    async fn steps_run_before_and_after_a_repeat() {
        let store = Store::new();
        let traversal = start(&["alice"])
            .out(label("likes"))
            .repeat(|b| b.in_(knows()), 2);
        assert_eq!(store.ids(traversal.clone()).await, vec!["alice", "alice"]);
        assert_eq!(
            store.ids(traversal.dedup().out(knows())).await,
            vec!["bob", "carol"]
        );
    }
    /// Given alice knows bob and carol, who both know dave, when out(knows) is repeated with
    /// emit, then the result is the bag of rounds 1..n, without the start: n = 0 is empty,
    /// 1 is bob and carol, 2 adds dave twice, and 3 adds nothing (dave knows no one).
    #[tokio::test]
    async fn repeat_emit_collects_every_round() {
        let store = Store::new();
        let hops = |n| start(&["alice"]).repeat_emit(|b| b.out(knows()), n);
        assert_eq!(store.ids(hops(0)).await, Vec::<String>::new());
        assert_eq!(store.ids(hops(1)).await, vec!["bob", "carol"]);
        assert_eq!(
            store.ids(hops(2)).await,
            vec!["bob", "carol", "dave", "dave"]
        );
        assert_eq!(
            store.ids(hops(3)).await,
            vec!["bob", "carol", "dave", "dave"]
        );
    }

    /// Emit reads no more than the plain repeat: the same calls for 3 rounds and for 50.
    #[tokio::test]
    async fn repeat_emit_stops_early_on_an_empty_frontier() {
        let store = Store::new();
        store
            .ids(start(&["alice"]).repeat_emit(|b| b.out(knows()), 50))
            .await;
        assert_eq!((store.gets.get(), store.queries.get()), (1, 4));
    }

    /// Given eve knows herself, when repeated with emit, then she comes back once per round;
    /// with both, a self-loop yields her twice per traverser: 2 in round 1, 4 in round 2.
    #[tokio::test]
    async fn repeat_emit_over_a_cycle_ends_at_the_bound() {
        let store = Store::new();
        let looped = start(&["eve"]).repeat_emit(|b| b.out(knows()), 3);
        assert_eq!(store.ids(looped).await, vec!["eve", "eve", "eve"]);
        assert_eq!((store.gets.get(), store.queries.get()), (1, 3));

        let store = Store::new();
        let both = start(&["eve"]).repeat_emit(|b| b.both(knows()), 2);
        assert_eq!(store.ids(both).await, vec!["eve"; 6]);
        // one query per direction in each of the 2 rounds, however many traversers sit on eve
        assert_eq!((store.gets.get(), store.queries.get()), (1, 4));
    }

    /// Given the multi-step body of the plain repeat, when emitted, then rounds 1 and 2
    /// are both in the bag, at the same cost.
    #[tokio::test]
    async fn repeat_emit_runs_a_body_with_several_steps() {
        let store = Store::new();
        let up = start(&["dave"]).repeat_emit(|b| b.in_(knows()).has_label(label("person")), 2);
        assert_eq!(store.ids(up).await, vec!["alice", "alice", "bob", "carol"]);
        assert_eq!((store.gets.get(), store.queries.get()), (4, 3));
    }

    /// Given a repeat with emit is followed by dedup, then each emitted vertex stays once.
    #[tokio::test]
    async fn steps_run_after_a_repeat_emit() {
        let store = Store::new();
        let reached = start(&["alice"]).repeat_emit(|b| b.out(None), 2).dedup();
        assert_eq!(store.ids(reached).await, vec!["bob", "carol", "dave"]);
    }
    /// A store filled through `add_vertex` with `indexes`, so the write and read sides must agree.
    ///
    /// x29, x30 and x31 have ages 29, 30, 31 and names "a", "a#", "a#b"; y has the text "30"
    /// as age and the name "ab"; z has no properties.
    async fn boundary_people(indexes: &Indexes) -> Store {
        let mut store = Store::new();
        let items = std::cell::RefCell::new(BTreeMap::new());
        let people = [
            ("x29", Some(Value::Int(29)), Some("a")),
            ("x30", Some(Value::Int(30)), Some("a#")),
            ("x31", Some(Value::Int(31)), Some("a#b")),
            ("y", Some(Value::Str("30".into())), Some("ab")),
            ("z", None, None),
        ];
        for (id, years, name) in people {
            let mut properties = crate::domain::Properties::new();
            if let Some(years) = years {
                properties.insert(age(), years);
            }
            if let Some(name) = name {
                properties.insert(name_key(), Value::Str(name.into()));
            }
            let vertex = Vertex {
                id: v(id),
                label: label("person"),
                properties,
            };
            let put = |write: crate::keys::VertexWrite| async {
                let mut items = items.borrow_mut();
                items.insert(write.key, Item::Vertex(write.record));
                items.extend(write.index.into_iter().map(|k| (k, Item::Index)));
                Ok(())
            };
            crate::logic::add_vertex(&vertex, indexes, put)
                .await
                .unwrap();
        }
        store.items = items.into_inner();
        store
    }

    fn name_key() -> PropertyKey {
        PropertyKey::parse("name").unwrap()
    }

    const EVERYONE: [&str; 5] = ["x29", "x30", "x31", "y", "z"];

    /// Each predicate at its bound (30 for age, "a#" for name), with the people of
    /// [`boundary_people`] it keeps, worked out by hand. y's age is text, so no age predicate
    /// keeps it; z has neither property, so none keeps z.
    fn boundary_cases() -> Vec<(PropertyKey, Predicate, Vec<&'static str>)> {
        use Predicate::*;
        let int = Value::Int;
        let s = |x: &str| Value::Str(x.into());
        vec![
            (age(), Eq(int(30)), vec!["x30"]),
            (age(), Neq(int(30)), vec!["x29", "x31"]),
            (age(), Gt(int(30)), vec!["x31"]),
            (age(), Gte(int(30)), vec!["x30", "x31"]),
            (age(), Lt(int(30)), vec!["x29"]),
            (age(), Lte(int(30)), vec!["x29", "x30"]),
            (age(), Between(int(30), int(31)), vec!["x30"]),
            (age(), Between(int(29), int(31)), vec!["x29", "x30"]),
            (age(), Between(int(31), int(30)), vec![]),
            (name_key(), Eq(s("a#")), vec!["x30"]),
            (name_key(), Neq(s("a#")), vec!["x29", "x31", "y"]),
            (name_key(), Gt(s("a#")), vec!["x31", "y"]),
            (name_key(), Gte(s("a#")), vec!["x30", "x31", "y"]),
            (name_key(), Lt(s("a#")), vec!["x29"]),
            (name_key(), Lte(s("a#")), vec!["x29", "x30"]),
            (name_key(), Between(s("a#"), s("ab")), vec!["x30", "x31"]),
            (name_key(), Between(s("a"), s("a#b")), vec!["x29", "x30"]),
        ]
    }

    /// Given the boundary people, when has_where filters them by each predicate,
    /// then exactly the hand-worked people remain.
    #[tokio::test]
    async fn has_where_keeps_vertices_satisfying_the_predicate_at_its_bounds() {
        let store = boundary_people(&Indexes::new()).await;
        for (key, predicate, expected) in boundary_cases() {
            let traversal = start(&EVERYONE).has_where(key, predicate.clone());
            assert_eq!(store.ids(traversal).await, expected, "{predicate:?}");
        }
    }

    /// Given y's age is the text "30", when it is compared with the integer 30 or 29,
    /// then no predicate keeps y, neq included; z, without an age, is never kept.
    #[tokio::test]
    async fn has_where_drops_other_types_and_missing_properties() {
        use Predicate::*;
        let store = boundary_people(&Indexes::new()).await;
        for predicate in [Neq(Value::Int(29)), Gt(Value::Int(0)), Lt(Value::Int(99))] {
            let traversal = start(&["y", "z"]).has_where(age(), predicate);
            assert_eq!(store.ids(traversal).await, Vec::<String>::new());
        }
        let text = start(&["y", "z"]).has_where(age(), Eq(Value::Str("30".into())));
        assert_eq!(store.ids(text).await, vec!["y"]);
    }

    /// Given alice knows bob (30) and carol (42), who know dave (no age), when a repeat body
    /// keeps people aged 30 or more, then round 1 keeps bob and carol and round 2 drops dave.
    #[tokio::test]
    async fn has_where_runs_inside_a_repeat_body() {
        let store = Store::new();
        let grown = |b: Body| {
            b.out(knows())
                .has_where(age(), Predicate::Gte(Value::Int(30)))
        };
        let traversal = start(&["alice"]).repeat_emit(grown, 2);
        assert_eq!(store.ids(traversal).await, vec!["bob", "carol"]);
    }
    fn ranged(keys: &[&str]) -> Indexes {
        keys.iter()
            .map(|k| (PropertyKey::parse(k).unwrap(), IndexKind::Range))
            .collect()
    }

    /// Given the boundary people with age and name range-indexed, when a traversal starts from
    /// each predicate but neq, then it finds the same hand-worked people as has_where.
    #[tokio::test]
    async fn a_range_start_finds_the_vertices_satisfying_the_predicate_at_its_bounds() {
        let indexes = ranged(&["age", "name"]);
        let store = boundary_people(&indexes).await;
        let cases = boundary_cases();
        let cases = cases
            .into_iter()
            .filter(|(_, p, _)| !matches!(p, Predicate::Neq(_)));
        for (key, predicate, expected) in cases {
            let traversal = Traversal::v_has_where(&indexes, key, predicate.clone()).unwrap();
            assert_eq!(store.ids(traversal).await, expected, "{predicate:?}");
        }
        let text = Traversal::v_has_where(&indexes, age(), Predicate::Eq(Value::Str("30".into())));
        assert_eq!(store.ids(text.unwrap()).await, vec!["y"]);
    }

    /// Given ages range-indexed, when a traversal starts from age >= 30, then x30 and x31 are
    /// found with one range query, no prefix query and no vertex reads.
    #[tokio::test]
    async fn a_range_start_costs_one_range_query_and_no_vertex_reads() {
        let indexes = ranged(&["age"]);
        let store = boundary_people(&indexes).await;
        let traversal = Traversal::v_has_where(&indexes, age(), Predicate::Gte(Value::Int(30)));
        assert_eq!(store.ids(traversal.unwrap()).await, vec!["x30", "x31"]);
        let calls = (store.ranges.get(), store.queries.get(), store.gets.get());
        assert_eq!(calls, (1, 0, 0));
    }

    /// Given between(31, 30), whose range is empty, then nothing is found and nothing queried.
    #[tokio::test]
    async fn a_reversed_between_start_makes_no_query() {
        let indexes = ranged(&["age"]);
        let store = boundary_people(&indexes).await;
        let reversed = Predicate::Between(Value::Int(31), Value::Int(30));
        let traversal = Traversal::v_has_where(&indexes, age(), reversed).unwrap();
        assert_eq!(store.ids(traversal).await, Vec::<String>::new());
        assert_eq!(store.ranges.get(), 0);
    }

    /// Given age has a range index and name only an equality index, then a range start is
    /// refused for neq, for a bool, and on name or an undeclared key, instead of scanning.
    #[tokio::test]
    async fn a_range_start_the_index_cannot_answer_is_refused() {
        let mut indexes = ranged(&["age"]);
        indexes.insert(name_key(), IndexKind::Equality);
        let neq = Predicate::Neq(Value::Int(30));
        assert_eq!(
            Traversal::v_has_where(&indexes, age(), neq.clone()),
            Err(GraphError::NotRangeIndexable(neq))
        );
        let flag = Predicate::Eq(Value::Bool(true));
        assert_eq!(
            Traversal::v_has_where(&indexes, age(), flag.clone()),
            Err(GraphError::NotRangeIndexable(flag))
        );
        let named = Predicate::Gt(Value::Str("a".into()));
        assert_eq!(
            Traversal::v_has_where(&indexes, name_key(), named.clone()),
            Err(GraphError::NotIndexed(name_key()))
        );
        let shoe = PropertyKey::parse("shoe").unwrap();
        assert_eq!(
            Traversal::v_has_where(&indexes, shoe.clone(), named),
            Err(GraphError::NotIndexed(shoe))
        );
    }

    /// Given the fixture graph plus range items for alice (42), bob (30) and carol (42),
    /// when out(knows) and age < 35 follow a start from age > 35, then alice and carol start,
    /// reach bob, carol and dave, and only bob (30) is kept.
    #[tokio::test]
    async fn steps_follow_a_range_start() {
        let mut store = Store::new();
        for (id, years) in [("alice", 42), ("bob", 30), ("carol", 42)] {
            let item = crate::keys::range_key(&age(), &Value::Int(years), &v(id)).unwrap();
            store.items.insert(item, Item::Index);
        }
        let traversal =
            Traversal::v_has_where(&ranged(&["age"]), age(), Predicate::Gt(Value::Int(35)))
                .unwrap()
                .out(knows())
                .has_where(age(), Predicate::Lt(Value::Int(35)));
        assert_eq!(store.ids(traversal).await, vec!["bob"]);
    }
}
