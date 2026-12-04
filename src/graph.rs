//! The Gremlin-like front end: a graph handle `g` holding the storage and the declarations,
//! traversals started from it and run with async terminals. A thin layer over `logic` and
//! `traversal`: it parses plain arguments and passes the storage closures on, nothing more.

use std::collections::BTreeMap;

use futures_util::future::BoxFuture;
use typed_builder::TypedBuilder;

use crate::domain::{
    Edge, Float, Indexes, Label, Labels, ParseError, Properties, PropertyKey, TreeName, Trees,
    Value, Vertex, VertexId,
};
use crate::keys::{
    EdgeDelete, EdgeItem, EdgeUpdate, EdgeWrite, Key, KeyRange, Record, VertexDelete, VertexUpdate,
    VertexWrite,
};
use crate::logic::{self, GraphError, StoreError};

/// What a storage operation returns: a boxed future, so one [`Storage`] holds any backend.
pub type Stored<T> = BoxFuture<'static, Result<T, StoreError>>;

/// One storage operation: a boxed closure, callable many times and from any thread.
pub type Port<In, Out> = Box<dyn Fn(In) -> Stored<Out> + Send + Sync>;

/// The storage operations behind a graph handle: a plain struct of closures, not a trait.
/// `dynamodb::storage` builds it over a table, [`Memory::storage`](crate::memory::Memory::storage)
/// over memory; `Storage::builder()` takes custom closures, each one required, so a missing
/// operation does not compile. Each closure honours the contract of the adapter function named.
#[derive(TypedBuilder)]
pub struct Storage {
    /// The edge items under a prefix, with their properties (`dynamodb::query_edges`).
    #[builder(setter(transform = |f: impl Fn(Key) -> Stored<Vec<EdgeItem>> + Send + Sync + 'static| Box::new(f) as Port<Key, Vec<EdgeItem>>))]
    pub query_edges: Port<Key, Vec<EdgeItem>>,
    /// The vertex items at up to 100 distinct keys that exist (`dynamodb::get_vertices`).
    #[builder(setter(transform = |f: impl Fn(Vec<Key>) -> Stored<Vec<(Key, Record)>> + Send + Sync + 'static| Box::new(f) as Port<Vec<Key>, Vec<(Key, Record)>>))]
    pub get_vertices: Port<Vec<Key>, Vec<(Key, Record)>>,
    /// The edge items at up to 100 distinct keys that exist (`dynamodb::get_edges`).
    #[builder(setter(transform = |f: impl Fn(Vec<Key>) -> Stored<Vec<EdgeItem>> + Send + Sync + 'static| Box::new(f) as Port<Vec<Key>, Vec<EdgeItem>>))]
    pub get_edges: Port<Vec<Key>, Vec<EdgeItem>>,
    /// The keys under a prefix: equality-index starts and `descendants` (`dynamodb::query_prefix`).
    #[builder(setter(transform = |f: impl Fn(Key) -> Stored<Vec<Key>> + Send + Sync + 'static| Box::new(f) as Port<Key, Vec<Key>>))]
    pub query_prefix: Port<Key, Vec<Key>>,
    /// The keys in a range: range-index starts (`dynamodb::query_range`).
    #[builder(setter(transform = |f: impl Fn(KeyRange) -> Stored<Vec<Key>> + Send + Sync + 'static| Box::new(f) as Port<KeyRange, Vec<Key>>))]
    pub query_range: Port<KeyRange, Vec<Key>>,
    /// The vertex item at a key (`dynamodb::get_vertex`).
    #[builder(setter(transform = |f: impl Fn(Key) -> Stored<Option<Record>> + Send + Sync + 'static| Box::new(f) as Port<Key, Option<Record>>))]
    pub get_vertex: Port<Key, Option<Record>>,
    /// Writes a new vertex and its index items (`dynamodb::put_vertex`).
    #[builder(setter(transform = |f: impl Fn(VertexWrite) -> Stored<()> + Send + Sync + 'static| Box::new(f) as Port<VertexWrite, ()>))]
    pub put_vertex: Port<VertexWrite, ()>,
    /// Applies a vertex update (`dynamodb::update_vertex`).
    #[builder(setter(transform = |f: impl Fn(VertexUpdate) -> Stored<()> + Send + Sync + 'static| Box::new(f) as Port<VertexUpdate, ()>))]
    pub update_vertex: Port<VertexUpdate, ()>,
    /// Deletes a vertex and its index items (`dynamodb::delete_vertex`).
    #[builder(setter(transform = |f: impl Fn(VertexDelete) -> Stored<()> + Send + Sync + 'static| Box::new(f) as Port<VertexDelete, ()>))]
    pub delete_vertex: Port<VertexDelete, ()>,
    /// Writes a new edge (`dynamodb::put_edge`).
    #[builder(setter(transform = |f: impl Fn(EdgeWrite) -> Stored<()> + Send + Sync + 'static| Box::new(f) as Port<EdgeWrite, ()>))]
    pub put_edge: Port<EdgeWrite, ()>,
    /// Applies an edge update (`dynamodb::update_edge`).
    #[builder(setter(transform = |f: impl Fn(EdgeUpdate) -> Stored<()> + Send + Sync + 'static| Box::new(f) as Port<EdgeUpdate, ()>))]
    pub update_edge: Port<EdgeUpdate, ()>,
    /// Deletes an edge (`dynamodb::delete_edge`).
    #[builder(setter(transform = |f: impl Fn(EdgeDelete) -> Stored<()> + Send + Sync + 'static| Box::new(f) as Port<EdgeDelete, ()>))]
    pub delete_edge: Port<EdgeDelete, ()>,
}

/// A plain argument: text, a Rust literal or an already parsed value, parsed when it is used.
/// A step keeps the first parse error for its terminal, so building a traversal needs no `?`.
pub trait Arg<T> {
    fn arg(self) -> Result<T, ParseError>;
}

impl<T> Arg<T> for T {
    fn arg(self) -> Result<T, ParseError> {
        Ok(self)
    }
}

/// Text arguments for the parsed names.
macro_rules! parsed_from_text {
    ($($t:ty),*) => {$(
        impl Arg<$t> for &str {
            fn arg(self) -> Result<$t, ParseError> {
                <$t>::parse(self)
            }
        }

        impl Arg<$t> for String {
            fn arg(self) -> Result<$t, ParseError> {
                <$t>::parse(&self)
            }
        }
    )*};
}

parsed_from_text!(VertexId, Label, PropertyKey, TreeName);

impl From<i32> for Value {
    fn from(i: i32) -> Self {
        Self::Int(i.into())
    }
}

impl From<i64> for Value {
    fn from(i: i64) -> Self {
        Self::Int(i)
    }
}

impl From<bool> for Value {
    fn from(b: bool) -> Self {
        Self::Bool(b)
    }
}

impl From<&str> for Value {
    fn from(s: &str) -> Self {
        Self::Str(s.to_owned())
    }
}

impl From<String> for Value {
    fn from(s: String) -> Self {
        Self::Str(s)
    }
}

impl From<Float> for Value {
    fn from(f: Float) -> Self {
        Self::Float(f)
    }
}

/// Rust literals as values; an integer literal is an `Int`.
macro_rules! value_from {
    ($($t:ty),*) => {$(
        impl Arg<Value> for $t {
            fn arg(self) -> Result<Value, ParseError> {
                Ok(self.into())
            }
        }
    )*};
}

value_from!(i32, i64, bool, &str, String, Float);

impl Arg<Value> for f64 {
    fn arg(self) -> Result<Value, ParseError> {
        Float::parse(self).map(Value::Float)
    }
}

/// One label, or a parsed set.
macro_rules! labels_from {
    ($($t:ty),*) => {$(
        impl Arg<Labels> for $t {
            fn arg(self) -> Result<Labels, ParseError> {
                Ok(Labels::from(Arg::<Label>::arg(self)?))
            }
        }

        impl Arg<Option<Label>> for $t {
            fn arg(self) -> Result<Option<Label>, ParseError> {
                Arg::<Label>::arg(self).map(Some)
            }
        }
    )*};
}

labels_from!(&str, String, Label);

impl Arg<Labels> for Option<Label> {
    fn arg(self) -> Result<Labels, ParseError> {
        Ok(Labels::from(self))
    }
}

/// Properties, or property changes, from plain keys.
fn keyed<K: Arg<PropertyKey>, V>(
    entries: impl IntoIterator<Item = (K, V)>,
) -> Result<BTreeMap<PropertyKey, V>, ParseError> {
    entries
        .into_iter()
        .map(|(k, v)| Ok((k.arg()?, v)))
        .collect()
}

fn edge(
    source: impl Arg<VertexId>,
    label: impl Arg<Label>,
    target: impl Arg<VertexId>,
) -> Result<Edge, ParseError> {
    Ok(Edge {
        source: source.arg()?,
        label: label.arg()?,
        target: target.arg()?,
    })
}

/// Gremlin's `g`: the storage and the declarations every call needs, so a read and a write
/// cannot be given different ones. `Graph::builder().storage(s).build()` needs the storage;
/// `indexes` and `trees` default to none.
#[derive(TypedBuilder)]
pub struct Graph {
    storage: Storage,
    #[builder(default)]
    indexes: Indexes,
    #[builder(default)]
    trees: Trees,
}

impl Graph {
    /// Adds a vertex, as [`logic::add_vertex`] with the declared indexes. Properties take
    /// plain keys: `[("name", "Alice".into()), ("age", 42.into())]`.
    pub async fn add_vertex<K: Arg<PropertyKey>>(
        &self,
        id: impl Arg<VertexId>,
        label: impl Arg<Label>,
        properties: impl IntoIterator<Item = (K, Value)>,
    ) -> Result<(), GraphError> {
        let vertex = (|| {
            Ok(Vertex {
                id: id.arg()?,
                label: label.arg()?,
                properties: keyed(properties)?,
            })
        })()
        .map_err(GraphError::Invalid)?;
        let put = |w| (self.storage.put_vertex)(w);
        logic::add_vertex(&vertex, &self.indexes, put).await
    }

    /// The vertex with this id, if there is one, as [`logic::get_vertex`].
    pub async fn get_vertex(&self, id: impl Arg<VertexId>) -> Result<Option<Vertex>, GraphError> {
        let id = id.arg().map_err(GraphError::Invalid)?;
        logic::get_vertex(&id, |k| (self.storage.get_vertex)(k)).await
    }

    /// Sets (`Some`) or removes (`None`) vertex properties, as [`logic::update_vertex`] with
    /// the declared indexes.
    pub async fn update_vertex<K: Arg<PropertyKey>>(
        &self,
        id: impl Arg<VertexId>,
        changes: impl IntoIterator<Item = (K, Option<Value>)>,
    ) -> Result<(), GraphError> {
        let (id, changes) = (|| Ok((id.arg()?, keyed(changes)?)))().map_err(GraphError::Invalid)?;
        let (get, update) = (
            |k| (self.storage.get_vertex)(k),
            |w| (self.storage.update_vertex)(w),
        );
        logic::update_vertex(&id, &changes, &self.indexes, get, update).await
    }

    /// Deletes a vertex without edges, as [`logic::delete_vertex`] with the declared indexes.
    pub async fn delete_vertex(&self, id: impl Arg<VertexId>) -> Result<(), GraphError> {
        let id = id.arg().map_err(GraphError::Invalid)?;
        let (get, delete) = (
            |k| (self.storage.get_vertex)(k),
            |w| (self.storage.delete_vertex)(w),
        );
        logic::delete_vertex(&id, &self.indexes, get, delete).await
    }

    /// Adds the edge (source, label, target), as [`logic::add_edge`] with the declared trees.
    pub async fn add_edge<K: Arg<PropertyKey>>(
        &self,
        source: impl Arg<VertexId>,
        label: impl Arg<Label>,
        target: impl Arg<VertexId>,
        properties: impl IntoIterator<Item = (K, Value)>,
    ) -> Result<(), GraphError> {
        let (edge, properties): (Edge, Properties) =
            (|| Ok((edge(source, label, target)?, keyed(properties)?)))()
                .map_err(GraphError::Invalid)?;
        let (get, put) = (
            |k| (self.storage.get_vertices)(k),
            |w| (self.storage.put_edge)(w),
        );
        logic::add_edge(&edge, &properties, &self.trees, get, put).await
    }

    /// Sets (`Some`) or removes (`None`) edge properties, as [`logic::update_edge`].
    pub async fn update_edge<K: Arg<PropertyKey>>(
        &self,
        source: impl Arg<VertexId>,
        label: impl Arg<Label>,
        target: impl Arg<VertexId>,
        changes: impl IntoIterator<Item = (K, Option<Value>)>,
    ) -> Result<(), GraphError> {
        let (edge, changes) = (|| Ok((edge(source, label, target)?, keyed(changes)?)))()
            .map_err(GraphError::Invalid)?;
        logic::update_edge(&edge, &changes, |w| (self.storage.update_edge)(w)).await
    }

    /// Removes the edge (source, label, target), as [`logic::remove_edge`] with the declared
    /// trees.
    pub async fn remove_edge(
        &self,
        source: impl Arg<VertexId>,
        label: impl Arg<Label>,
        target: impl Arg<VertexId>,
    ) -> Result<(), GraphError> {
        let edge = edge(source, label, target).map_err(GraphError::Invalid)?;
        let (get, delete) = (
            |k| (self.storage.get_vertices)(k),
            |w| (self.storage.delete_edge)(w),
        );
        logic::remove_edge(&edge, &self.trees, get, delete).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

    use crate::domain::{IndexKind, Parent, Tree};
    use crate::memory::Memory;
    use crate::traversal::{self, Traversal};

    /// Storage calls by port, as the core and the handle make them.
    #[derive(Debug, Default)]
    struct Calls {
        edges: AtomicUsize,
        vertices: AtomicUsize,
        edge_items: AtomicUsize,
        prefixes: AtomicUsize,
        ranges: AtomicUsize,
        vertex: AtomicUsize,
        writes: AtomicUsize,
    }

    impl Calls {
        /// The counts so far, in field order, then all set back to 0.
        fn take(&self) -> [usize; 7] {
            [
                &self.edges,
                &self.vertices,
                &self.edge_items,
                &self.prefixes,
                &self.ranges,
                &self.vertex,
                &self.writes,
            ]
            .map(|count| count.swap(0, SeqCst))
        }
    }

    fn counting<In, Out>(
        port: Port<In, Out>,
        calls: &Arc<Calls>,
        count: fn(&Calls) -> &AtomicUsize,
    ) -> Port<In, Out>
    where
        In: 'static,
        Out: 'static,
    {
        let calls = calls.clone();
        Box::new(move |input| {
            count(&calls).fetch_add(1, SeqCst);
            port(input)
        })
    }

    /// The memory's storage, each call counted in `calls`.
    fn counted(memory: &Memory, calls: &Arc<Calls>) -> Storage {
        let s = memory.storage();
        Storage {
            query_edges: counting(s.query_edges, calls, |c| &c.edges),
            get_vertices: counting(s.get_vertices, calls, |c| &c.vertices),
            get_edges: counting(s.get_edges, calls, |c| &c.edge_items),
            query_prefix: counting(s.query_prefix, calls, |c| &c.prefixes),
            query_range: counting(s.query_range, calls, |c| &c.ranges),
            get_vertex: counting(s.get_vertex, calls, |c| &c.vertex),
            put_vertex: counting(s.put_vertex, calls, |c| &c.writes),
            update_vertex: counting(s.update_vertex, calls, |c| &c.writes),
            delete_vertex: counting(s.delete_vertex, calls, |c| &c.writes),
            put_edge: counting(s.put_edge, calls, |c| &c.writes),
            update_edge: counting(s.update_edge, calls, |c| &c.writes),
            delete_edge: counting(s.delete_edge, calls, |c| &c.writes),
        }
    }

    fn v(id: &str) -> VertexId {
        VertexId::parse(id).unwrap()
    }

    fn key(k: &str) -> PropertyKey {
        PropertyKey::parse(k).unwrap()
    }

    /// The ids the core traversal ends on, over the handle's storage, sorted.
    async fn core_ids(g: &Graph, traversal: &Traversal) -> Vec<VertexId> {
        let s = &g.storage;
        let mut found = traversal::ids(
            traversal,
            |k| (s.query_edges)(k),
            |keys| (s.get_vertices)(keys),
            |keys| (s.get_edges)(keys),
            |k| (s.query_prefix)(k),
            |r| (s.query_range)(r),
        )
        .await
        .unwrap();
        found.sort();
        found
    }

    /// Given a handle declaring "name" for equality and the tree "org" over "has" edges, when
    /// hub, s1 and s2 are written through it with s1 and s2 under hub, then the index and the
    /// tree know them; an update moves s1's index item, a removed edge leaves the tree, and the
    /// writes refuse what the core refuses with the same errors.
    #[tokio::test]
    async fn writes_follow_the_declared_indexes_and_trees() {
        let org = TreeName::parse("org").unwrap();
        let has = Labels::from(Label::parse("has").unwrap());
        let g = Graph::builder()
            .storage(Memory::new().storage())
            .indexes(Indexes::from([(key("name"), IndexKind::Equality)]))
            .trees(Trees::from([(
                org.clone(),
                Tree {
                    edges: has,
                    parent: Parent::Source,
                },
            )]))
            .build();
        for (id, name) in [("hub", "Hub"), ("s1", "S1"), ("s2", "S2")] {
            g.add_vertex(id, "node", [("name", name.into())])
                .await
                .unwrap();
        }
        for target in ["s1", "s2"] {
            g.add_edge("hub", "has", target, [("since", 2020.into())])
                .await
                .unwrap();
        }
        let named = |name: &str| Traversal::v_has(&g.indexes, key("name"), name.into()).unwrap();
        let below = || Traversal::v([v("hub")]).descendants(org.clone(), None);

        assert_eq!(core_ids(&g, &named("S1")).await, [v("s1")]);
        assert_eq!(core_ids(&g, &below()).await, [v("s1"), v("s2")]);
        g.update_vertex("s1", [("name", Some("T1".into()))])
            .await
            .unwrap();
        assert_eq!(core_ids(&g, &named("S1")).await, []);
        assert_eq!(core_ids(&g, &named("T1")).await, [v("s1")]);
        g.update_edge("hub", "has", "s2", [("since", None)])
            .await
            .unwrap();
        g.remove_edge("hub", "has", "s2").await.unwrap();
        g.delete_vertex("s2").await.unwrap();
        assert_eq!(g.get_vertex("s2").await, Ok(None));
        assert_eq!(core_ids(&g, &below()).await, [v("s1")]);
        assert_eq!(core_ids(&g, &named("S2")).await, []);
        let s1 = g.get_vertex("s1").await.unwrap().unwrap();
        assert_eq!(
            s1.properties,
            Properties::from([(key("name"), "T1".into())])
        );
        assert_eq!(
            g.delete_vertex("hub").await,
            Err(GraphError::VertexHasEdges(v("hub")))
        );
        let again = g.add_vertex("hub", "node", [("name", "Hub".into())]).await;
        assert_eq!(again, Err(GraphError::VertexExists(v("hub"))));
        let gone = g.remove_edge("hub", "has", "s2").await;
        assert!(matches!(gone, Err(GraphError::EdgeMissing(_))));
    }

    /// Given a handle over counted storage, when writes get an empty id, a label or property
    /// key with '#', then each is refused naming the argument, and storage is never called.
    #[tokio::test]
    async fn invalid_write_arguments_are_refused_before_any_storage_call() {
        let calls = Arc::new(Calls::default());
        let g = Graph::builder()
            .storage(counted(&Memory::new(), &calls))
            .build();
        fn invalid<T>(e: ParseError) -> Result<T, GraphError> {
            Err(GraphError::Invalid(e))
        }
        let no_properties: [(&str, Value); 0] = [];

        let empty = g.add_vertex("", "person", no_properties.clone()).await;
        assert_eq!(empty, invalid(ParseError::Empty("vertex id")));
        let label = g.add_edge("a", "has#x", "b", no_properties.clone()).await;
        assert_eq!(
            label,
            invalid(ParseError::ContainsSeparator("label", "has#x".into()))
        );
        let changes = g.update_vertex("a", [("k#", None)]).await;
        assert_eq!(
            changes,
            invalid(ParseError::ContainsSeparator("property key", "k#".into()))
        );
        assert_eq!(
            g.get_vertex("").await,
            invalid(ParseError::Empty("vertex id"))
        );
        assert_eq!(
            g.delete_vertex("").await,
            invalid(ParseError::Empty("vertex id"))
        );
        assert_eq!(
            g.remove_edge("a", "", "b").await,
            invalid(ParseError::Empty("label"))
        );
        let edge = g.update_edge("", "x", "b", [("k", None)]).await;
        assert_eq!(edge, invalid(ParseError::Empty("vertex id")));
        assert_eq!(calls.take(), [0; 7]);
    }
}
