//! Gremlin-like traversals: a start set and a list of steps, run one frontier at a time.
//! Pure, like `logic`: storage comes in as closures.
//!
//! Results are a bag: a vertex reached twice comes back twice. Their order is unspecified.

use std::collections::{HashMap, HashSet};

use futures_util::{StreamExt, TryStreamExt, stream};

use crate::domain::{Direction, Label, PropertyKey, Value, Vertex, VertexId};
use crate::keys::{Key, Record};
use crate::logic::{GraphError, StoreError, edges, get_vertex};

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
}

/// A traversal, built step by step and run with [`ids`] or [`vertices`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Traversal {
    start: Vec<VertexId>,
    steps: Vec<Step>,
}

impl Traversal {
    /// Starts at the vertices with these ids; ids of vertices that do not exist are dropped.
    pub fn v(ids: impl IntoIterator<Item = VertexId>) -> Self {
        Self {
            start: ids.into_iter().collect(),
            steps: Vec::new(),
        }
    }

    fn then(mut self, step: Step) -> Self {
        self.steps.push(step);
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
async fn expand<Q, QF>(
    frontier: Vec<VertexId>,
    directions: &[Direction],
    label: Option<&Label>,
    query_prefix_fn: &Q,
) -> Result<Vec<VertexId>, GraphError>
where
    Q: Fn(Key) -> QF,
    QF: Future<Output = Result<Vec<Key>, StoreError>>,
{
    let lookups = distinct(&frontier)
        .into_iter()
        .flat_map(|vertex| directions.iter().map(move |direction| (vertex, *direction)));
    let neighbours: HashMap<(&VertexId, usize), Vec<VertexId>> = stream::iter(lookups)
        .map(|(vertex, direction)| async move {
            let found = edges(direction, vertex, label, query_prefix_fn).await?;
            let ids = found.into_iter().map(|edge| match direction {
                Direction::Out => edge.target,
                Direction::In => edge.source,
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

async fn run<Q, QF, G, GF>(
    traversal: &Traversal,
    query_prefix_fn: &Q,
    get_vertex_fn: &G,
    cache: &mut Cache,
) -> Result<Vec<VertexId>, GraphError>
where
    Q: Fn(Key) -> QF,
    QF: Future<Output = Result<Vec<Key>, StoreError>>,
    G: Fn(Key) -> GF,
    GF: Future<Output = Result<Option<Record>, StoreError>>,
{
    load(cache, &traversal.start, get_vertex_fn).await?;
    let mut frontier: Vec<VertexId> = traversal
        .start
        .iter()
        .filter(|id| cache[*id].is_some())
        .cloned()
        .collect();
    for step in &traversal.steps {
        frontier = match step {
            Step::Out(label) => {
                expand(frontier, &[Direction::Out], label.as_ref(), query_prefix_fn).await?
            }
            Step::In(label) => {
                expand(frontier, &[Direction::In], label.as_ref(), query_prefix_fn).await?
            }
            Step::Both(label) => {
                let directions = [Direction::Out, Direction::In];
                expand(frontier, &directions, label.as_ref(), query_prefix_fn).await?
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
        };
    }
    Ok(frontier)
}

/// Runs `traversal` and returns the ids of the vertices it ends on. `query_prefix_fn` and
/// `get_vertex_fn` are the storage closures of `logic::edges` and `logic::get_vertex`;
/// they are called many times.
pub async fn ids<Q, QF, G, GF>(
    traversal: &Traversal,
    query_prefix_fn: Q,
    get_vertex_fn: G,
) -> Result<Vec<VertexId>, GraphError>
where
    Q: Fn(Key) -> QF,
    QF: Future<Output = Result<Vec<Key>, StoreError>>,
    G: Fn(Key) -> GF,
    GF: Future<Output = Result<Option<Record>, StoreError>>,
{
    run(
        traversal,
        &query_prefix_fn,
        &get_vertex_fn,
        &mut Cache::new(),
    )
    .await
}

/// Like [`ids`], but returns the vertices with their labels and properties.
pub async fn vertices<Q, QF, G, GF>(
    traversal: &Traversal,
    query_prefix_fn: Q,
    get_vertex_fn: G,
) -> Result<Vec<Vertex>, GraphError>
where
    Q: Fn(Key) -> QF,
    QF: Future<Output = Result<Vec<Key>, StoreError>>,
    G: Fn(Key) -> GF,
    GF: Future<Output = Result<Option<Record>, StoreError>>,
{
    let mut cache = Cache::new();
    let found = run(traversal, &query_prefix_fn, &get_vertex_fn, &mut cache).await?;
    load(&mut cache, &found, &get_vertex_fn).await?;
    Ok(found.iter().filter_map(|id| cache[id].clone()).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::collections::BTreeMap;

    use crate::domain::Edge;
    use crate::keys::{edge_key, vertex_key};

    /// The fixture graph, counting storage calls.
    ///
    /// People alice (age 42), bob (age 30), carol (age 42) and eve; robot dave (no properties).
    /// alice knows bob and carol; bob and carol know dave; alice likes dave; eve knows eve.
    struct Store {
        items: BTreeMap<Key, Option<Record>>,
        queries: Cell<usize>,
        gets: Cell<usize>,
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
                };
                items.insert(vertex_key(&v(id)), Some(record));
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
                items.insert(edge_key(Direction::Out, &edge), None);
                items.insert(edge_key(Direction::In, &edge), None);
            }
            Self {
                items,
                queries: Cell::new(0),
                gets: Cell::new(0),
            }
        }

        async fn query(&self, prefix: Key) -> Result<Vec<Key>, StoreError> {
            self.queries.set(self.queries.get() + 1);
            Ok(self
                .items
                .keys()
                .filter(|k| k.pk == prefix.pk && k.sk.starts_with(&prefix.sk))
                .cloned()
                .collect())
        }

        async fn get(&self, key: Key) -> Result<Option<Record>, StoreError> {
            self.gets.set(self.gets.get() + 1);
            Ok(self.items.get(&key).cloned().flatten())
        }

        /// The ids the traversal ends on, sorted: result order is unspecified.
        async fn ids(&self, traversal: Traversal) -> Vec<String> {
            let found = ids(&traversal, |k| self.query(k), |k| self.get(k))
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
        let mut found = vertices(&traversal, |k| store.query(k), |k| store.get(k))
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
}
