//! The Gremlin-like front end: a graph handle `g` holding the storage and the declarations,
//! traversals started from it and run with async terminals. A thin layer over `logic` and
//! `traversal`: it parses plain arguments and passes the storage closures on, nothing more.

use std::collections::BTreeMap;
use std::marker::PhantomData;

use futures_util::future::BoxFuture;
use typed_builder::TypedBuilder;

use crate::domain::{
    Edge, EdgeWithProperties, Float, Indexes, Label, Labels, Order, ParseError, Predicate,
    Properties, PropertyKey, TreeName, Trees, Value, Vertex, VertexId, Writes,
};
use crate::keys::{
    EdgeDelete, EdgeItem, EdgeReindex, EdgeUpdate, EdgeWrite, IndexItem, IndexQuery, Key, KeyRange,
    Read, Record, Rehang, TreePath, VertexDelete, VertexUpdate, VertexWrite,
};
use crate::logic::{self, GraphError, StoreError};
use crate::traversal::{self, Body, Element, OnEdge, OnVertex, Repeat, Traversal, Union, Until};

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
    /// The edge items under a prefix, with their properties, read as fresh as asked: strongly
    /// before a write, eventually in a query (`dynamodb::query_edges`).
    #[builder(setter(transform = |f: impl Fn((Key, Read)) -> Stored<Vec<EdgeItem>> + Send + Sync + 'static| Box::new(f) as Port<(Key, Read), Vec<EdgeItem>>))]
    pub query_edges: Port<(Key, Read), Vec<EdgeItem>>,
    /// The vertex items at up to 100 distinct keys that exist, read as fresh as asked: strongly
    /// before a write, eventually in a query (`dynamodb::get_vertices`).
    #[builder(setter(transform = |f: impl Fn((Vec<Key>, Read)) -> Stored<Vec<(Key, Record)>> + Send + Sync + 'static| Box::new(f) as Port<(Vec<Key>, Read), Vec<(Key, Record)>>))]
    #[allow(clippy::type_complexity)]
    pub get_vertices: Port<(Vec<Key>, Read), Vec<(Key, Record)>>,
    /// The edge items at up to 100 distinct keys that exist (`dynamodb::get_edges`).
    #[builder(setter(transform = |f: impl Fn(Vec<Key>) -> Stored<Vec<EdgeItem>> + Send + Sync + 'static| Box::new(f) as Port<Vec<Key>, Vec<EdgeItem>>))]
    pub get_edges: Port<Vec<Key>, Vec<EdgeItem>>,
    /// The keys under a prefix: equality-index starts (`dynamodb::query_prefix`).
    #[builder(setter(transform = |f: impl Fn(Key) -> Stored<Vec<Key>> + Send + Sync + 'static| Box::new(f) as Port<Key, Vec<Key>>))]
    pub query_prefix: Port<Key, Vec<Key>>,
    /// The vertices of a tree index under a prefix, with label and properties, or the declared
    /// out-edges in the labels index, with their sources' paths: the tree steps of a
    /// path-indexed tree (`dynamodb::query_index`).
    #[builder(setter(transform = |f: impl Fn(IndexQuery) -> Stored<Vec<IndexItem>> + Send + Sync + 'static| Box::new(f) as Port<IndexQuery, Vec<IndexItem>>))]
    pub query_index: Port<IndexQuery, Vec<IndexItem>>,
    /// The keys in a range: range-index starts (`dynamodb::query_range`).
    #[builder(setter(transform = |f: impl Fn(KeyRange) -> Stored<Vec<Key>> + Send + Sync + 'static| Box::new(f) as Port<KeyRange, Vec<Key>>))]
    pub query_range: Port<KeyRange, Vec<Key>>,
    /// The vertex item at a key, read as fresh as asked, as `get_vertices` (`dynamodb::get_vertex`).
    #[builder(setter(transform = |f: impl Fn((Key, Read)) -> Stored<Option<Record>> + Send + Sync + 'static| Box::new(f) as Port<(Key, Read), Option<Record>>))]
    pub get_vertex: Port<(Key, Read), Option<Record>>,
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
    /// Re-indexes out-edges of a vertex that has not moved since (`dynamodb::reindex_edges`).
    #[builder(setter(transform = |f: impl Fn(EdgeReindex) -> Stored<()> + Send + Sync + 'static| Box::new(f) as Port<EdgeReindex, ()>))]
    pub reindex_edges: Port<EdgeReindex, ()>,
    /// Counts one more child of an existing vertex in a tree, returning the count: a child's
    /// path component (`dynamodb::next_ordinal`).
    #[builder(setter(transform = |f: impl Fn((Key, String)) -> Stored<u64> + Send + Sync + 'static| Box::new(f) as Port<(Key, String), u64>))]
    pub next_ordinal: Port<(Key, String), u64>,
    /// Moves a vertex to another place in a tree, the top of a moved subtree with its tree
    /// edge (`dynamodb::rehang`).
    #[builder(setter(transform = |f: impl Fn(Rehang) -> Stored<()> + Send + Sync + 'static| Box::new(f) as Port<Rehang, ()>))]
    pub rehang: Port<Rehang, ()>,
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
    /// Whether a vertex write too big for one transaction is refused or split.
    #[builder(default)]
    writes: Writes,
}

impl Graph {
    fn start(&self, traversal: Result<Traversal, GraphError>) -> Query<'_> {
        Query {
            graph: self,
            traversal,
        }
    }

    /// Starts at the vertices with these ids, as [`Traversal::v`]: `g.v(["alice"])`.
    pub fn v(&self, ids: impl IntoIterator<Item = impl Arg<VertexId>>) -> Query<'_> {
        self.start(args(ids).map(Traversal::v))
    }

    /// Starts at these ids without reading them, as [`Traversal::v_unchecked`].
    pub fn v_unchecked(&self, ids: impl IntoIterator<Item = impl Arg<VertexId>>) -> Query<'_> {
        self.start(args(ids).map(Traversal::v_unchecked))
    }

    /// Starts at every vertex whose `key` equals `value`, from the declared equality index,
    /// as [`Traversal::v_has`]; a refusal comes from the terminal.
    pub fn v_has(&self, key: impl Arg<PropertyKey>, value: impl Arg<Value>) -> Query<'_> {
        let start = || Traversal::v_has(&self.indexes, parsed(key)?, parsed(value)?);
        self.start(start())
    }

    /// Starts at every vertex whose `key` satisfies `predicate`, from the declared range
    /// index, as [`Traversal::v_has_where`]: `g.v_has_where("age", gte(18))`.
    pub fn v_has_where(
        &self,
        key: impl Arg<PropertyKey>,
        predicate: impl Arg<Predicate>,
    ) -> Query<'_> {
        let start = || Traversal::v_has_where(&self.indexes, parsed(key)?, parsed(predicate)?);
        self.start(start())
    }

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
        match self.writes {
            Writes::Atomic => logic::add_vertex(&vertex, &self.indexes, put).await,
            Writes::Split => {
                let (get, update) = (
                    |k| (self.storage.get_vertex)((k, Read::Strong)),
                    |w| (self.storage.update_vertex)(w),
                );
                logic::add_vertex_split(&vertex, &self.indexes, put, get, update).await
            }
        }
    }

    /// The vertex with this id, if there is one, as [`logic::get_vertex`].
    pub async fn get_vertex(&self, id: impl Arg<VertexId>) -> Result<Option<Vertex>, GraphError> {
        let id = id.arg().map_err(GraphError::Invalid)?;
        logic::get_vertex(&id, |k| (self.storage.get_vertex)((k, Read::Eventual))).await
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
            |k| (self.storage.get_vertex)((k, Read::Strong)),
            |w| (self.storage.update_vertex)(w),
        );
        match self.writes {
            Writes::Atomic => {
                let trees = &self.trees;
                logic::update_vertex(&id, &changes, &self.indexes, trees, get, update).await
            }
            Writes::Split => {
                logic::update_vertex_split(&id, &changes, &self.indexes, get, update).await
            }
        }
    }

    /// Deletes a vertex without edges, as [`logic::delete_vertex`] with the declared indexes.
    pub async fn delete_vertex(&self, id: impl Arg<VertexId>) -> Result<(), GraphError> {
        let id = id.arg().map_err(GraphError::Invalid)?;
        let (get, delete) = (
            |k| (self.storage.get_vertex)((k, Read::Strong)),
            |w| (self.storage.delete_vertex)(w),
        );
        match self.writes {
            Writes::Atomic => logic::delete_vertex(&id, &self.indexes, get, delete).await,
            Writes::Split => {
                let update = |w| (self.storage.update_vertex)(w);
                logic::delete_vertex_split(&id, &self.indexes, get, update, delete).await
            }
        }
    }

    /// Deletes a vertex and all its edges, as [`logic::delete_vertex_cascade`] with the declared
    /// trees: one write per edge, then the vertex. Not atomic: after an error some edges may be
    /// gone; call it again to finish.
    pub async fn delete_vertex_cascade(&self, id: impl Arg<VertexId>) -> Result<(), GraphError> {
        let id = id.arg().map_err(GraphError::Invalid)?;
        let edges = |k| (self.storage.query_edges)((k, Read::Strong));
        let remove = |e: Edge| self.remove_edge(e.source, e.label, e.target);
        let delete = || self.delete_vertex(id.clone());
        logic::delete_vertex_cascade(&id, &self.trees, edges, remove, delete).await
    }

    /// Rewrites a vertex's value index items to the declared indexes, as
    /// [`logic::reindex_vertex`] with the handle's [`Writes`]: the backfill after a key is
    /// declared. Not atomic: after an error, call it again.
    pub async fn reindex_vertex(&self, id: impl Arg<VertexId>) -> Result<(), GraphError> {
        let id = id.arg().map_err(GraphError::Invalid)?;
        let (get, update) = (
            |k| (self.storage.get_vertex)((k, Read::Strong)),
            |w| (self.storage.update_vertex)(w),
        );
        logic::reindex_vertex(&id, &self.indexes, self.writes, get, update).await
    }

    /// Adds the edge (source, label, target), as [`logic::add_edge_indexed`] with the declared trees.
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
        let (get, edges, put, reindex) = (
            |k| (self.storage.get_vertices)((k, Read::Strong)),
            |k| (self.storage.query_edges)((k, Read::Strong)),
            |w| (self.storage.put_edge)(w),
            |w| (self.storage.reindex_edges)(w),
        );
        let (trees, next) = (&self.trees, |k| (self.storage.next_ordinal)(k));
        logic::add_edge_indexed(&edge, &properties, trees, get, edges, put, reindex, next).await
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

    /// Removes the edge (source, label, target), as [`logic::remove_edge_indexed`] with the declared
    /// trees.
    pub async fn remove_edge(
        &self,
        source: impl Arg<VertexId>,
        label: impl Arg<Label>,
        target: impl Arg<VertexId>,
    ) -> Result<(), GraphError> {
        let edge = edge(source, label, target).map_err(GraphError::Invalid)?;
        let (get, edges, delete, reindex) = (
            |k| (self.storage.get_vertices)((k, Read::Strong)),
            |k| (self.storage.query_edges)((k, Read::Strong)),
            |w| (self.storage.delete_edge)(w),
            |w| (self.storage.reindex_edges)(w),
        );
        logic::remove_edge_indexed(&edge, &self.trees, get, edges, delete, reindex).await
    }

    /// Moves `vertex` with its subtree in `tree` under `parent` by an edge of `label`, as
    /// [`logic::move_subtree`]. Not atomic: after [`GraphError::MoveIncomplete`], call it again.
    pub async fn move_subtree(
        &self,
        tree: impl Arg<TreeName>,
        vertex: impl Arg<VertexId>,
        parent: impl Arg<VertexId>,
        label: impl Arg<Label>,
    ) -> Result<(), GraphError> {
        let args = || Ok((tree.arg()?, vertex.arg()?, parent.arg()?, label.arg()?));
        let (tree, vertex, parent, label) = args().map_err(GraphError::Invalid)?;
        let (get, edges, next, rehang, reindex) = (
            |k| (self.storage.get_vertices)((k, Read::Strong)),
            |k| (self.storage.query_edges)((k, Read::Strong)),
            |k| (self.storage.next_ordinal)(k),
            |w| (self.storage.rehang)(w),
            |w| (self.storage.reindex_edges)(w),
        );
        let trees = &self.trees;
        logic::move_subtree(
            &tree, &vertex, &parent, &label, trees, get, edges, next, rehang, reindex,
        )
        .await
    }

    /// Attaches in `tree`, from the root `root` down, the vertices whose tree edges were added
    /// before the tree was declared, as [`logic::reindex_tree`]; returns how many. Not atomic:
    /// on an error, call it again.
    pub async fn reindex_tree(
        &self,
        tree: impl Arg<TreeName>,
        root: impl Arg<VertexId>,
    ) -> Result<usize, GraphError> {
        let args = || Ok((tree.arg()?, root.arg()?));
        let (tree, root) = args().map_err(GraphError::Invalid)?;
        let (get, edges, next, rehang, reindex) = (
            |k| (self.storage.get_vertices)((k, Read::Strong)),
            |k| (self.storage.query_edges)((k, Read::Strong)),
            |k| (self.storage.next_ordinal)(k),
            |w| (self.storage.rehang)(w),
            |w| (self.storage.reindex_edges)(w),
        );
        let trees = &self.trees;
        logic::reindex_tree(&tree, &root, trees, get, edges, next, rehang, reindex).await
    }

    /// Re-indexes a vertex's declared out-edges from its current place, as
    /// [`logic::reindex_out_edges`]: the repair after [`GraphError::ReindexIncomplete`].
    /// Each declared tree in turn: their chunks check one vertex item, so at once they would
    /// cancel each other. A tree without edge labels indexes no edge, so it is skipped unread.
    pub async fn reindex_out_edges(&self, id: impl Arg<VertexId>) -> Result<(), GraphError> {
        let id = id.arg().map_err(GraphError::Invalid)?;
        for (tree, _) in self.trees.iter() {
            let (get, edges, reindex) = (
                |k| (self.storage.get_vertex)((k, Read::Strong)),
                |k| (self.storage.query_edges)((k, Read::Strong)),
                |w| (self.storage.reindex_edges)(w),
            );
            logic::reindex_out_edges(&id, tree, &self.trees, get, edges, reindex).await?;
        }
        Ok(())
    }
}

/// A hop's direction, as Gremlin's `Direction`: `to(Out, l)` is `out(l)`. Not the stored
/// [`domain::Direction`](crate::domain::Direction): `Both` is two hops, never a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    Out,
    In,
    Both,
}

/// Gremlin's `P`: a predicate from plain values, built by [`eq`], [`gt`], [`between`], ...
/// It keeps a parse error (a NaN bound) for the terminal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct P(Result<Predicate, ParseError>);

fn predicate(make: fn(Value) -> Predicate, value: impl Arg<Value>) -> P {
    P(value.arg().map(make))
}

/// Equal to `value`.
pub fn eq(value: impl Arg<Value>) -> P {
    predicate(Predicate::Eq, value)
}

/// Of `value`'s type and not equal to it.
pub fn neq(value: impl Arg<Value>) -> P {
    predicate(Predicate::Neq, value)
}

/// Greater than `value`.
pub fn gt(value: impl Arg<Value>) -> P {
    predicate(Predicate::Gt, value)
}

/// Greater than or equal to `value`.
pub fn gte(value: impl Arg<Value>) -> P {
    predicate(Predicate::Gte, value)
}

/// Less than `value`.
pub fn lt(value: impl Arg<Value>) -> P {
    predicate(Predicate::Lt, value)
}

/// Less than or equal to `value`.
pub fn lte(value: impl Arg<Value>) -> P {
    predicate(Predicate::Lte, value)
}

/// From `low` inclusive to `high` exclusive, as Gremlin's `P.between`.
pub fn between(low: impl Arg<Value>, high: impl Arg<Value>) -> P {
    P((|| Ok(Predicate::Between(low.arg()?, high.arg()?)))())
}

impl Arg<Predicate> for P {
    fn arg(self) -> Result<Predicate, ParseError> {
        self.0
    }
}

/// What `has(key, ..)` tests: equality with a value, or a predicate, as Gremlin overloads
/// `has`. A value type and a predicate type never coincide, so the choice is unambiguous.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Has {
    Value(Value),
    Predicate(Predicate),
}

macro_rules! has_value {
    ($($t:ty),*) => {$(
        impl Arg<Has> for $t {
            fn arg(self) -> Result<Has, ParseError> {
                Arg::<Value>::arg(self).map(Has::Value)
            }
        }
    )*};
}

has_value!(i32, i64, bool, &str, String, Float, f64, Value);

impl Arg<Has> for Predicate {
    fn arg(self) -> Result<Has, ParseError> {
        Ok(Has::Predicate(self))
    }
}

impl Arg<Has> for P {
    fn arg(self) -> Result<Has, ParseError> {
        self.0.map(Has::Predicate)
    }
}

/// A plain argument, its parse error as the graph error.
fn parsed<T>(arg: impl Arg<T>) -> Result<T, GraphError> {
    arg.arg().map_err(GraphError::Invalid)
}

/// Plain ids or labels, the first parse error if any.
fn args<T>(items: impl IntoIterator<Item = impl Arg<T>>) -> Result<Vec<T>, GraphError> {
    items.into_iter().map(parsed).collect()
}

/// A traversal started from a [`Graph`], with the first argument error of its steps, and run
/// by an async terminal (`ids`, `count`, ...) that returns that error before any storage call.
/// Its traversers sit on vertices or edges, as for [`Traversal`].
#[must_use = "a traversal does nothing until a terminal is awaited"]
pub struct Query<'g, At = OnVertex> {
    graph: &'g Graph,
    traversal: Result<Traversal<At>, GraphError>,
}

/// An anonymous traversal (Gremlin's `__`): the body of a `where_`, `not`, `union` branch,
/// `nearest` or `repeat`. It sits on `At` and starts on `Start`, so it attaches only where
/// that kind is. It has no `order` and no `repeat`, as [`Body`] has none.
#[must_use]
pub struct Sub<At = OnVertex, Start = OnVertex>(Result<Body<At>, GraphError>, PhantomData<Start>);

impl<S> Sub<S, S> {
    /// An empty body: the traverser itself.
    fn start() -> Self {
        Sub(Ok(Body::empty()), PhantomData)
    }
}

/// The union of `branches`, or the first branch's argument error.
fn branches<At, To>(
    branches: impl IntoIterator<Item = Sub<To, At>>,
) -> Result<Union<At, To>, GraphError> {
    branches.into_iter().try_fold(Union::empty(), |u, branch| {
        let body = branch.0?;
        Ok(u.branch(|_| body))
    })
}

/// The body built by `sub`, or its first argument error.
fn sub<At, To>(sub: impl FnOnce(Sub<At, At>) -> Sub<To, At>) -> Result<Body<To>, GraphError> {
    sub(Sub::start()).0
}

/// The steps on vertices and on edges alike; `$with` names the wrapper up to its kind.
macro_rules! any_steps {
    ([$($open:tt)*] [$($close:tt)*]) => {
        /// Keeps one traverser per element, as [`Traversal::dedup`].
        pub fn dedup(self) -> Self {
            self.map(|t| Ok(t.dedup()))
        }

        /// Keeps `n` traversers, as [`Traversal::limit`].
        pub fn limit(self, n: usize) -> Self {
            self.map(|t| Ok(t.limit(n)))
        }

        /// Keeps the elements with this label.
        pub fn has_label(self, label: impl Arg<Label>) -> Self {
            self.map(|t| Ok(t.has_label(parsed(label)?)))
        }

        /// Keeps the elements whose property `key` equals a value, or satisfies a predicate
        /// (`has("age", gt(30))`), as [`Traversal::has`] and [`Traversal::has_where`].
        pub fn has(self, key: impl Arg<PropertyKey>, test: impl Arg<Has>) -> Self {
            self.map(|t| {
                let key = parsed(key)?;
                Ok(match parsed(test)? {
                    Has::Value(value) => t.has(key, value),
                    Has::Predicate(predicate) => t.has_where(key, predicate),
                })
            })
        }

        /// Keeps the elements whose property `key` satisfies `predicate`.
        pub fn has_where(self, key: impl Arg<PropertyKey>, predicate: impl Arg<Predicate>) -> Self {
            self.map(|t| Ok(t.has_where(parsed(key)?, parsed(predicate)?)))
        }

        /// Keeps the elements that have the property `key`.
        pub fn has_key(self, key: impl Arg<PropertyKey>) -> Self {
            self.map(|t| Ok(t.has_key(parsed(key)?)))
        }

        /// Keeps the elements that lack the property `key`.
        pub fn has_not(self, key: impl Arg<PropertyKey>) -> Self {
            self.map(|t| Ok(t.has_not(parsed(key)?)))
        }

        /// Keeps the traversers from whose element `body` yields something, as
        /// [`Traversal::where_`].
        pub fn where_<To>(self, body: Sub<To, At>) -> Self {
            self.map(|t| {
                let body = body.0?;
                Ok(t.where_(|_| body))
            })
        }

        /// Keeps the traversers from whose element `body` yields nothing, as [`Traversal::not`].
        pub fn not<To>(self, body: Sub<To, At>) -> Self {
            self.map(|t| {
                let body = body.0?;
                Ok(t.not(|_| body))
            })
        }

        /// The results of every branch together, as [`Traversal::union`]: `union([out("a"),
        /// in_("b")])`, with [`anon::identity`] for the traverser itself.
        pub fn union<To>(self, all: impl IntoIterator<Item = Sub<To, At>>) -> $($open)* To $($close)* {
            self.map(|t| {
                let union = branches(all)?;
                Ok(t.union(|_| union))
            })
        }

        /// Keeps the traversers whose path visits no element twice.
        pub fn simple_path(self) -> Self {
            self.map(|t| Ok(t.simple_path()))
        }
    };
}

/// The steps from vertices; `$edges` is the wrapper on edges.
macro_rules! vertex_steps {
    ($edges:ty) => {
        /// Keeps the vertices with one of these ids, reading nothing, as [`Traversal::has_id`].
        pub fn has_id(self, ids: impl IntoIterator<Item = impl Arg<VertexId>>) -> Self {
            self.map(|t| Ok(t.has_id(args(ids)?)))
        }

        /// Moves along the edges of `labels` in `direction`: `out`, `in_` or `both`.
        pub fn to(self, direction: Direction, labels: impl Arg<Labels>) -> Self {
            self.map(|t| {
                let labels = parsed(labels)?;
                Ok(match direction {
                    Direction::Out => t.out(labels),
                    Direction::In => t.in_(labels),
                    Direction::Both => t.both(labels),
                })
            })
        }

        /// Moves along outgoing edges of `labels`: a label, `None` for all, or [`Labels`].
        pub fn out(self, labels: impl Arg<Labels>) -> Self {
            self.to(Direction::Out, labels)
        }

        /// Moves along incoming edges of `labels`.
        pub fn in_(self, labels: impl Arg<Labels>) -> Self {
            self.to(Direction::In, labels)
        }

        /// Moves along outgoing and incoming edges of `labels`.
        pub fn both(self, labels: impl Arg<Labels>) -> Self {
            self.to(Direction::Both, labels)
        }

        /// Moves onto the edges of `labels` in `direction`: `out_e`, `in_e` or `both_e`.
        pub fn to_e(self, direction: Direction, labels: impl Arg<Labels>) -> $edges {
            self.map(|t| {
                let labels = parsed(labels)?;
                Ok(match direction {
                    Direction::Out => t.out_e(labels),
                    Direction::In => t.in_e(labels),
                    Direction::Both => t.both_e(labels),
                })
            })
        }

        /// Moves onto the outgoing edges of `labels`.
        pub fn out_e(self, labels: impl Arg<Labels>) -> $edges {
            self.to_e(Direction::Out, labels)
        }

        /// Moves onto the incoming edges of `labels`.
        pub fn in_e(self, labels: impl Arg<Labels>) -> $edges {
            self.to_e(Direction::In, labels)
        }

        /// Moves onto the outgoing and incoming edges of `labels`.
        pub fn both_e(self, labels: impl Arg<Labels>) -> $edges {
            self.to_e(Direction::Both, labels)
        }

        /// Moves onto the outgoing edges of `labels` to `targets`, read by key, as
        /// [`Traversal::out_e_to`].
        pub fn out_e_to(
            self,
            labels: impl IntoIterator<Item = impl Arg<Label>>,
            targets: impl IntoIterator<Item = impl Arg<VertexId>>,
        ) -> $edges {
            self.map(|t| Ok(t.out_e_to(args(labels)?, args(targets)?)))
        }

        /// Moves onto the incoming edges of `labels` from `sources`, read by key.
        pub fn in_e_from(
            self,
            labels: impl IntoIterator<Item = impl Arg<Label>>,
            sources: impl IntoIterator<Item = impl Arg<VertexId>>,
        ) -> $edges {
            self.map(|t| Ok(t.in_e_from(args(labels)?, args(sources)?)))
        }

        /// Moves onto the edges of `labels` either way with `others`, read by key.
        pub fn both_e_with(
            self,
            labels: impl IntoIterator<Item = impl Arg<Label>>,
            others: impl IntoIterator<Item = impl Arg<VertexId>>,
        ) -> $edges {
            self.map(|t| Ok(t.both_e_with(args(labels)?, args(others)?)))
        }

        /// Moves to those of `targets` an outgoing edge of `labels` leads to, read by key.
        pub fn out_to(
            self,
            labels: impl IntoIterator<Item = impl Arg<Label>>,
            targets: impl IntoIterator<Item = impl Arg<VertexId>>,
        ) -> Self {
            self.map(|t| Ok(t.out_to(args(labels)?, args(targets)?)))
        }

        /// Moves to those of `sources` an incoming edge of `labels` comes from, read by key.
        pub fn in_from(
            self,
            labels: impl IntoIterator<Item = impl Arg<Label>>,
            sources: impl IntoIterator<Item = impl Arg<VertexId>>,
        ) -> Self {
            self.map(|t| Ok(t.in_from(args(labels)?, args(sources)?)))
        }

        /// Moves to those of `others` joined by an edge of `labels` either way, read by key.
        pub fn both_with(
            self,
            labels: impl IntoIterator<Item = impl Arg<Label>>,
            others: impl IntoIterator<Item = impl Arg<VertexId>>,
        ) -> Self {
            self.map(|t| Ok(t.both_with(args(labels)?, args(others)?)))
        }

        /// Moves to each ancestor in the declared tree, as [`Traversal::ancestors`].
        pub fn ancestors(self, tree: impl Arg<TreeName>) -> Self {
            self.map(|t| Ok(t.ancestors(parsed(tree)?)))
        }

        /// Moves to each descendant in the declared tree, of one vertex label or of any
        /// (`None`), as [`Traversal::descendants`].
        pub fn descendants(self, tree: impl Arg<TreeName>, label: impl Arg<Option<Label>>) -> Self {
            self.map(|t| Ok(t.descendants(parsed(tree)?, parsed(label)?)))
        }

        /// Moves to each child in the path-indexed tree, of one vertex label or of any
        /// (`None`), as [`Traversal::children`].
        pub fn children(self, tree: impl Arg<TreeName>, label: impl Arg<Option<Label>>) -> Self {
            self.map(|t| Ok(t.children(parsed(tree)?, parsed(label)?)))
        }

        /// Moves onto the out-edges of `label` from the vertex and its descendants in the
        /// path-indexed tree, from its `labels` index, as [`Traversal::subtree_out_e`].
        pub fn subtree_out_e(self, tree: impl Arg<TreeName>, label: impl Arg<Label>) -> $edges {
            self.map(|t| Ok(t.subtree_out_e(parsed(tree)?, parsed(label)?)))
        }

        /// Moves to the nearest of the vertex and its ancestors from which `body` yields
        /// something, as [`Traversal::nearest`].
        pub fn nearest<To>(self, tree: impl Arg<TreeName>, body: Sub<To>) -> Self {
            self.map(|t| {
                let tree = parsed(tree)?;
                let body = body.0?;
                Ok(t.nearest(tree, |_| body))
            })
        }
    };
}

/// The steps from edges; `$vertices` is the wrapper on vertices.
macro_rules! edge_steps {
    ($vertices:ty) => {
        /// Moves to each edge's target.
        pub fn in_v(self) -> $vertices {
            self.map(|t| Ok(t.in_v()))
        }

        /// Moves to each edge's source.
        pub fn out_v(self) -> $vertices {
            self.map(|t| Ok(t.out_v()))
        }

        /// Moves to the end the traverser did not come from.
        pub fn other_v(self) -> $vertices {
            self.map(|t| Ok(t.other_v()))
        }

        /// Moves to both ends, source then target.
        pub fn both_v(self) -> $vertices {
            self.map(|t| Ok(t.both_v()))
        }
    };
}

impl<At, Start> Sub<At, Start> {
    fn map<To>(
        self,
        step: impl FnOnce(Body<At>) -> Result<Body<To>, GraphError>,
    ) -> Sub<To, Start> {
        Sub(self.0.and_then(step), PhantomData)
    }

    any_steps!([Sub<] [, Start>]);
}

impl<Start> Sub<OnVertex, Start> {
    vertex_steps!(Sub<OnEdge, Start>);
}

impl<Start> Sub<OnEdge, Start> {
    edge_steps!(Sub<OnVertex, Start>);
}

impl<'g, At> Query<'g, At> {
    fn map<To>(
        self,
        step: impl FnOnce(Traversal<At>) -> Result<Traversal<To>, GraphError>,
    ) -> Query<'g, To> {
        Query {
            graph: self.graph,
            traversal: self.traversal.and_then(step),
        }
    }

    any_steps!([Query<'g,] [>]);

    /// Sorts the traversers by the property `key`, as [`Traversal::order`].
    pub fn order(self, key: impl Arg<PropertyKey>, order: Order) -> Self {
        self.map(|t| Ok(t.order(parsed(key)?, order)))
    }
}

impl<'g> Query<'g> {
    vertex_steps!(Query<'g, OnEdge>);
}

impl<'g> Query<'g, OnEdge> {
    edge_steps!(Query<'g>);
}

/// The condition of [`Repeating::until`]: vertex filters that must all hold, as [`Until`].
#[must_use]
pub struct Cond(Result<Until, GraphError>);

impl Cond {
    fn map(self, step: impl FnOnce(Until) -> Result<Until, GraphError>) -> Self {
        Self(self.0.and_then(step))
    }

    /// Holds for a vertex with this label.
    pub fn has_label(self, label: impl Arg<Label>) -> Self {
        self.map(|c| Ok(c.has_label(parsed(label)?)))
    }

    /// Holds for a vertex whose property `key` equals a value or satisfies a predicate.
    pub fn has(self, key: impl Arg<PropertyKey>, test: impl Arg<Has>) -> Self {
        self.map(|c| {
            let key = parsed(key)?;
            Ok(match parsed(test)? {
                Has::Value(value) => c.has(key, value),
                Has::Predicate(predicate) => c.has_where(key, predicate),
            })
        })
    }

    /// Holds for a vertex whose property `key` satisfies `predicate`.
    pub fn has_where(self, key: impl Arg<PropertyKey>, predicate: impl Arg<Predicate>) -> Self {
        self.map(|c| Ok(c.has_where(parsed(key)?, parsed(predicate)?)))
    }

    /// Holds for a vertex that has the property `key`.
    pub fn has_key(self, key: impl Arg<PropertyKey>) -> Self {
        self.map(|c| Ok(c.has_key(parsed(key)?)))
    }

    /// Holds for a vertex that lacks the property `key`.
    pub fn has_not(self, key: impl Arg<PropertyKey>) -> Self {
        self.map(|c| Ok(c.has_not(parsed(key)?)))
    }

    /// Holds for a vertex whose id is one of `ids`; reads nothing.
    pub fn has_id(self, ids: impl IntoIterator<Item = impl Arg<VertexId>>) -> Self {
        self.map(|c| Ok(c.has_id(args(ids)?)))
    }
}

/// A repeat that may still take `emit` or `until`.
pub struct Open;

/// A repeat whose ending is chosen: only `visit_once` and `times` are left.
pub struct Chosen;

/// How a repeat ends, as [`Repeat`] has it, before its bound is known.
enum Ending {
    Last,
    Emit,
    EmitFirst,
    Until(Result<Until, GraphError>),
}

/// A repeat without its bound yet. It offers only its modifiers and `times`, which closes it,
/// so an unbounded repeat cannot take more steps, run or be awaited.
#[must_use = "a repeat runs only once closed with times(n)"]
pub struct Repeating<'g, S = Open> {
    query: Query<'g>,
    body: Result<Body, GraphError>,
    ending: Ending,
    once: bool,
    state: PhantomData<S>,
}

/// Gremlin's `emit()` before `repeat`: the start traversers are part of the result.
#[must_use = "emit() only goes on with repeat(..)"]
pub struct EmitFirst<'g>(Query<'g>);

impl<'g> EmitFirst<'g> {
    /// The body of the repeat, as [`Query::repeat`].
    pub fn repeat(self, body: impl FnOnce(Sub) -> Sub) -> Repeating<'g, Chosen> {
        self.0.repeating(body, Ending::EmitFirst)
    }
}

impl<'g> Repeating<'g, Open> {
    /// Returns every round's traversers, as Gremlin's `repeat(..).emit()` ([`Repeat::emit`]).
    pub fn emit(self) -> Repeating<'g, Chosen> {
        self.ending(Ending::Emit)
    }

    /// Lets the traversers whose vertex passes `condition` leave after each round, as
    /// [`Repeat::until`]; `times` stays the bound.
    pub fn until(self, condition: impl FnOnce(Cond) -> Cond) -> Repeating<'g, Chosen> {
        let condition = condition(Cond(Ok(Until::empty()))).0;
        self.ending(Ending::Until(condition))
    }

    fn ending(self, ending: Ending) -> Repeating<'g, Chosen> {
        Repeating {
            query: self.query,
            body: self.body,
            ending,
            once: self.once,
            state: PhantomData,
        }
    }
}

impl<'g, S> Repeating<'g, S> {
    /// Takes each vertex at most once over the whole repeat, as [`Repeat::visit_once`].
    pub fn visit_once(mut self) -> Self {
        self.once = true;
        self
    }

    /// Closes the repeat with its bound: at most `rounds` rounds.
    pub fn times(self, rounds: usize) -> Query<'g> {
        let (body, ending, once) = (self.body, self.ending, self.once);
        self.query.map(|t| {
            let body = body?;
            let repeat = match ending {
                Ending::Last => Repeat::times(rounds),
                Ending::Emit => Repeat::emit(rounds),
                Ending::EmitFirst => Repeat::emit_first(rounds),
                Ending::Until(condition) => {
                    let condition = condition?;
                    Repeat::until(|_| condition, rounds)
                }
            };
            let repeat = if once { repeat.visit_once() } else { repeat };
            Ok(t.repeat_with(|_| body, repeat))
        })
    }
}

impl<'g> Query<'g> {
    /// Applies `body` round after round, as Gremlin's `repeat`; the bound is mandatory:
    /// `repeat(|b| b.out("knows")).times(3)`, with `emit()`, `until(..)` or `visit_once()`
    /// before it. The body holds no repeat and no `order`.
    pub fn repeat(self, body: impl FnOnce(Sub) -> Sub) -> Repeating<'g, Open> {
        self.repeating(body, Ending::Last)
    }

    /// Gremlin's emit-first form: `emit().repeat(body).times(n)` returns the start too.
    pub fn emit(self) -> EmitFirst<'g> {
        EmitFirst(self)
    }

    fn repeating<S>(self, body: impl FnOnce(Sub) -> Sub, ending: Ending) -> Repeating<'g, S> {
        Repeating {
            query: self,
            body: sub(body),
            ending,
            once: false,
            state: PhantomData,
        }
    }
}

/// Runs a core terminal over the handle's storage; a key argument goes after the traversal.
macro_rules! run {
    ($terminal:path, $query:expr $(, $key:expr)?) => {{
        let query = $query;
        let (s, index) = (&query.graph.storage, &query.graph.trees);
        let traversal = query.traversal?.indexed(index);
        $terminal(
            &traversal,
            $($key,)?
            |k| (s.query_edges)((k, Read::Eventual)),
            |keys| (s.get_vertices)((keys, Read::Eventual)),
            |keys| (s.get_edges)(keys),
            |k| (s.query_prefix)(k),
            |q| (s.query_index)(q),
            |r| (s.query_range)(r),
        )
        .await
    }};
}

impl Query<'_> {
    /// The ids of the vertices reached, as [`traversal::ids`].
    pub async fn ids(self) -> Result<Vec<VertexId>, GraphError> {
        run!(traversal::ids, self)
    }

    /// The vertices reached, as [`traversal::vertices`].
    pub async fn vertices(self) -> Result<Vec<Vertex>, GraphError> {
        run!(traversal::vertices, self)
    }
}

impl Query<'_, OnEdge> {
    /// The edges reached with their properties, as [`traversal::edges`].
    pub async fn edges(self) -> Result<Vec<EdgeWithProperties>, GraphError> {
        run!(traversal::edges, self)
    }

    /// The edges reached, each with its source's path in the tree whose path index declares
    /// its label, where the run learnt it, as [`traversal::edges_with_paths`].
    pub async fn edges_with_paths(
        self,
    ) -> Result<Vec<(EdgeWithProperties, Option<TreePath>)>, GraphError> {
        run!(traversal::edges_with_paths, self)
    }
}

impl<At> Query<'_, At> {
    /// The path of each traverser, as [`traversal::paths`].
    pub async fn paths(self) -> Result<Vec<Vec<Element>>, GraphError> {
        run!(traversal::paths, self)
    }

    /// The number of traversers, as [`traversal::count`].
    pub async fn count(self) -> Result<usize, GraphError> {
        run!(traversal::count, self)
    }

    /// The value of `key` of each element that has it, as [`traversal::values`].
    pub async fn values(self, key: impl Arg<PropertyKey>) -> Result<Vec<Value>, GraphError> {
        let key = parsed(key);
        run!(traversal::values, self, &key?)
    }

    /// One row of the values of `keys` per existing element, as [`traversal::value_rows`].
    pub async fn value_rows(
        self,
        keys: impl IntoIterator<Item = impl Arg<PropertyKey>>,
    ) -> Result<Vec<Vec<Option<Value>>>, GraphError> {
        let keys = args(keys);
        run!(traversal::value_rows, self, &keys?)
    }

    /// How many traversers end on each element, as [`traversal::group_count`].
    pub async fn group_count(self) -> Result<BTreeMap<Element, usize>, GraphError> {
        run!(traversal::group_count, self)
    }

    /// How many traversers end on each label, as [`traversal::group_count_by_label`].
    pub async fn group_count_by_label(self) -> Result<BTreeMap<Label, usize>, GraphError> {
        run!(traversal::group_count_by_label, self)
    }

    /// How many traversers end on each value of `key`, as [`traversal::group_count_by`].
    pub async fn group_count_by(
        self,
        key: impl Arg<PropertyKey>,
    ) -> Result<BTreeMap<Value, usize>, GraphError> {
        let key = parsed(key);
        run!(traversal::group_count_by, self, &key?)
    }
}

/// Gremlin's anonymous traversals (`__.out(..)`) as free functions, for the bodies of
/// `where_`, `not`, `union`, `nearest` and `repeat`. A filter-first body takes its start from
/// where it is attached:
///
/// ```
/// use grady_db::graph::{Graph, Sub, anon::*};
/// use grady_db::memory::Memory;
///
/// let g = Graph::builder().storage(Memory::new().storage()).build();
/// let _ = g.v(["alice"]).where_(out("knows").not(has("city", "Paris")));
/// let _ = g.v(["alice"]).out_e("knows").where_(has("since", 2020));
/// let _ = g.v(["alice"]).out_e("knows").where_(in_v().has_label("person"));
/// let _ = g.v(["alice"]).union([identity(), out("knows")]);
/// let _ = g.v(["alice"]).union([has("age", 30), out_e("knows").in_v()]);
/// let _ = g.v(["alice"]).union(Vec::<Sub>::new()); // no branch: yields nothing
/// ```
///
/// A body that starts on edges does not attach on vertices:
///
/// ```compile_fail
/// use grady_db::graph::{Graph, anon::*};
/// use grady_db::memory::Memory;
///
/// let g = Graph::builder().storage(Memory::new().storage()).build();
/// let _ = g.v(["alice"]).where_(in_v());
/// ```
pub mod anon {
    use super::*;

    /// The traverser itself, as Gremlin's `identity()`.
    pub fn identity<S>() -> Sub<S, S> {
        Sub::start()
    }

    /// As [`Sub::dedup`].
    pub fn dedup<S>() -> Sub<S, S> {
        identity().dedup()
    }

    /// As [`Sub::limit`].
    pub fn limit<S>(n: usize) -> Sub<S, S> {
        identity().limit(n)
    }

    /// As [`Sub::has_label`].
    pub fn has_label<S>(label: impl Arg<Label>) -> Sub<S, S> {
        identity().has_label(label)
    }

    /// As [`Sub::has`].
    pub fn has<S>(key: impl Arg<PropertyKey>, test: impl Arg<Has>) -> Sub<S, S> {
        identity().has(key, test)
    }

    /// As [`Sub::has_where`].
    pub fn has_where<S>(key: impl Arg<PropertyKey>, predicate: impl Arg<Predicate>) -> Sub<S, S> {
        identity().has_where(key, predicate)
    }

    /// As [`Sub::has_key`].
    pub fn has_key<S>(key: impl Arg<PropertyKey>) -> Sub<S, S> {
        identity().has_key(key)
    }

    /// As [`Sub::has_not`].
    pub fn has_not<S>(key: impl Arg<PropertyKey>) -> Sub<S, S> {
        identity().has_not(key)
    }

    /// As [`Sub::where_`].
    pub fn where_<S, To>(body: Sub<To, S>) -> Sub<S, S> {
        identity().where_(body)
    }

    /// As [`Sub::not`].
    pub fn not<S, To>(body: Sub<To, S>) -> Sub<S, S> {
        identity().not(body)
    }

    /// As [`Sub::union`].
    pub fn union<S, To>(branches: impl IntoIterator<Item = Sub<To, S>>) -> Sub<To, S> {
        identity().union(branches)
    }

    /// As [`Sub::simple_path`].
    pub fn simple_path<S>() -> Sub<S, S> {
        identity().simple_path()
    }

    /// As [`Sub::has_id`].
    pub fn has_id(ids: impl IntoIterator<Item = impl Arg<VertexId>>) -> Sub {
        identity().has_id(ids)
    }

    /// As [`Sub::to`].
    pub fn to(direction: Direction, labels: impl Arg<Labels>) -> Sub {
        identity().to(direction, labels)
    }

    /// As [`Sub::out`].
    pub fn out(labels: impl Arg<Labels>) -> Sub {
        identity().out(labels)
    }

    /// As [`Sub::in_`] (`in` is a Rust keyword).
    pub fn in_(labels: impl Arg<Labels>) -> Sub {
        identity().in_(labels)
    }

    /// As [`Sub::both`].
    pub fn both(labels: impl Arg<Labels>) -> Sub {
        identity().both(labels)
    }

    /// As [`Sub::to_e`].
    pub fn to_e(direction: Direction, labels: impl Arg<Labels>) -> Sub<OnEdge> {
        identity().to_e(direction, labels)
    }

    /// As [`Sub::out_e`].
    pub fn out_e(labels: impl Arg<Labels>) -> Sub<OnEdge> {
        identity().out_e(labels)
    }

    /// As [`Sub::in_e`].
    pub fn in_e(labels: impl Arg<Labels>) -> Sub<OnEdge> {
        identity().in_e(labels)
    }

    /// As [`Sub::both_e`].
    pub fn both_e(labels: impl Arg<Labels>) -> Sub<OnEdge> {
        identity().both_e(labels)
    }

    /// As [`Sub::out_e_to`].
    pub fn out_e_to(
        labels: impl IntoIterator<Item = impl Arg<Label>>,
        targets: impl IntoIterator<Item = impl Arg<VertexId>>,
    ) -> Sub<OnEdge> {
        identity().out_e_to(labels, targets)
    }

    /// As [`Sub::in_e_from`].
    pub fn in_e_from(
        labels: impl IntoIterator<Item = impl Arg<Label>>,
        sources: impl IntoIterator<Item = impl Arg<VertexId>>,
    ) -> Sub<OnEdge> {
        identity().in_e_from(labels, sources)
    }

    /// As [`Sub::both_e_with`].
    pub fn both_e_with(
        labels: impl IntoIterator<Item = impl Arg<Label>>,
        others: impl IntoIterator<Item = impl Arg<VertexId>>,
    ) -> Sub<OnEdge> {
        identity().both_e_with(labels, others)
    }

    /// As [`Sub::out_to`].
    pub fn out_to(
        labels: impl IntoIterator<Item = impl Arg<Label>>,
        targets: impl IntoIterator<Item = impl Arg<VertexId>>,
    ) -> Sub {
        identity().out_to(labels, targets)
    }

    /// As [`Sub::in_from`].
    pub fn in_from(
        labels: impl IntoIterator<Item = impl Arg<Label>>,
        sources: impl IntoIterator<Item = impl Arg<VertexId>>,
    ) -> Sub {
        identity().in_from(labels, sources)
    }

    /// As [`Sub::both_with`].
    pub fn both_with(
        labels: impl IntoIterator<Item = impl Arg<Label>>,
        others: impl IntoIterator<Item = impl Arg<VertexId>>,
    ) -> Sub {
        identity().both_with(labels, others)
    }

    /// As [`Sub::ancestors`].
    pub fn ancestors(tree: impl Arg<TreeName>) -> Sub {
        identity().ancestors(tree)
    }

    /// As [`Sub::descendants`].
    pub fn descendants(tree: impl Arg<TreeName>, label: impl Arg<Option<Label>>) -> Sub {
        identity().descendants(tree, label)
    }

    /// As [`Sub::children`].
    pub fn children(tree: impl Arg<TreeName>, label: impl Arg<Option<Label>>) -> Sub {
        identity().children(tree, label)
    }

    /// As [`Sub::subtree_out_e`].
    pub fn subtree_out_e(tree: impl Arg<TreeName>, label: impl Arg<Label>) -> Sub<OnEdge> {
        identity().subtree_out_e(tree, label)
    }

    /// As [`Sub::nearest`].
    pub fn nearest<To>(tree: impl Arg<TreeName>, body: Sub<To>) -> Sub {
        identity().nearest(tree, body)
    }

    /// As [`Sub::in_v`].
    pub fn in_v() -> Sub<OnVertex, OnEdge> {
        identity().in_v()
    }

    /// As [`Sub::out_v`].
    pub fn out_v() -> Sub<OnVertex, OnEdge> {
        identity().out_v()
    }

    /// As [`Sub::other_v`].
    pub fn other_v() -> Sub<OnVertex, OnEdge> {
        identity().other_v()
    }

    /// As [`Sub::both_v`].
    pub fn both_v() -> Sub<OnVertex, OnEdge> {
        identity().both_v()
    }
}

#[cfg(test)]
mod tests {
    use super::anon::*;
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
        /// Tree index queries; not part of `take`.
        index: AtomicUsize,
        /// The edge count of each re-index write; not part of `take`.
        reindexed: std::sync::Mutex<Vec<usize>>,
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

        /// The edge counts of the re-index writes so far, then none.
        fn reindexed(&self) -> Vec<usize> {
            std::mem::take(&mut self.reindexed.lock().unwrap())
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

    /// Given "team" spread over 4 shards for equality and "age" over 3 for ranges; alice, bob
    /// and carol in team x aged 30, 40 and 50 and dave in team y aged 60
    /// When team x and the ages from 35 are looked up
    /// Then each lookup queries every shard once and finds its vertices across the shards
    #[tokio::test]
    async fn a_sharded_index_is_read_from_every_shard() {
        let calls = Arc::new(Calls::default());
        let shards = |n| crate::domain::Shards::parse(n).unwrap();
        let indexes = Indexes::new()
            .sharded(key("team"), IndexKind::Equality, shards(4))
            .sharded(key("age"), IndexKind::Range, shards(3));
        let g = Graph::builder()
            .storage(counted(&Memory::new(), &calls))
            .indexes(indexes)
            .build();
        let people = [
            ("alice", "x", 30),
            ("bob", "x", 40),
            ("carol", "x", 50),
            ("dave", "y", 60),
        ];
        for (id, team, age) in people {
            let properties = [("team", team.into()), ("age", Value::Int(age))];
            g.add_vertex(id, "person", properties).await.unwrap();
        }
        calls.take();

        let mut team = g.v_has("team", "x").ids().await.unwrap();
        team.sort();
        assert_eq!(team, [v("alice"), v("bob"), v("carol")]);
        assert_eq!(calls.take(), [0, 0, 0, 4, 0, 0, 0]);
        let mut older = g.v_has_where("age", gte(35)).ids().await.unwrap();
        older.sort();
        assert_eq!(older, [v("bob"), v("carol"), v("dave")]);
        assert_eq!(calls.take(), [0, 0, 0, 0, 3, 0, 0]);
    }

    /// Given alice, bob and carol named a with "name" over 4 shards
    /// When a handle that spreads "name" over 2 and says it was over 4 renames alice to b,
    /// reindexes bob and deletes carol, and "name" goes back to 4 shards
    /// Then a lookup of a finds none of them: no item of the 4-shard layout is left behind
    #[tokio::test]
    async fn a_declared_earlier_count_leaves_no_stale_item() {
        let (memory, name) = (Memory::new(), key("name"));
        let shards = |n| crate::domain::Shards::parse(n).unwrap();
        let four = Indexes::new().sharded(name.clone(), IndexKind::Equality, shards(4));
        let two = Indexes::new()
            .sharded(name.clone(), IndexKind::Equality, shards(2))
            .was(name.clone(), shards(4));
        let handle = |indexes| {
            Graph::builder()
                .storage(memory.storage())
                .indexes(indexes)
                .build()
        };
        let (g4, g2) = (handle(four), handle(two));
        for id in ["alice", "bob", "carol"] {
            g4.add_vertex(id, "person", [("name", "a".into())])
                .await
                .unwrap();
        }

        g2.update_vertex("alice", [("name", Some("b".into()))])
            .await
            .unwrap();
        g2.reindex_vertex("bob").await.unwrap();
        g2.delete_vertex("carol").await.unwrap();

        assert_eq!(g4.v_has("name", "a").ids().await.unwrap(), []);
        assert_eq!(g2.v_has("name", "a").ids().await.unwrap(), [v("bob")]);
        assert_eq!(g2.v_has("name", "b").ids().await.unwrap(), [v("alice")]);
    }

    /// Given alice and bob named a and aged 30 under "name" and "age" on 4 shards, then a handle
    /// that spreads both over 2 and says they were on 4; bob reindexed by one that does not say
    /// so, which leaves him in both layouts
    /// When the first looks a and the ages from 20 up
    /// Then it finds both, each once, querying the 2 and the 4 shards
    #[tokio::test]
    async fn a_lookup_reads_the_earlier_counts_too() {
        let (memory, calls) = (Memory::new(), Arc::new(Calls::default()));
        let shards = |n| crate::domain::Shards::parse(n).unwrap();
        let four = Indexes::new()
            .sharded(key("name"), IndexKind::Equality, shards(4))
            .sharded(key("age"), IndexKind::Range, shards(4));
        let g4 = Graph::builder()
            .storage(memory.storage())
            .indexes(four)
            .build();
        for id in ["alice", "bob"] {
            let properties = [("name", "a".into()), ("age", Value::Int(30))];
            g4.add_vertex(id, "person", properties).await.unwrap();
        }
        let two = Indexes::new()
            .sharded(key("name"), IndexKind::Equality, shards(2))
            .sharded(key("age"), IndexKind::Range, shards(2))
            .was(key("name"), shards(4))
            .was(key("age"), shards(4));
        let g2 = Graph::builder()
            .storage(counted(&memory, &calls))
            .indexes(two)
            .build();
        let plain = Indexes::new()
            .sharded(key("name"), IndexKind::Equality, shards(2))
            .sharded(key("age"), IndexKind::Range, shards(2));
        let plain = Graph::builder()
            .storage(memory.storage())
            .indexes(plain)
            .build();
        plain.reindex_vertex("bob").await.unwrap();
        calls.take();

        let mut named = g2.v_has("name", "a").ids().await.unwrap();
        named.sort();
        assert_eq!(named, [v("alice"), v("bob")]);
        assert_eq!(calls.take(), [0, 0, 0, 6, 0, 0, 0]);
        let mut aged = g2.v_has_where("age", gte(20)).ids().await.unwrap();
        aged.sort();
        assert_eq!(aged, [v("alice"), v("bob")]);
        assert_eq!(calls.take(), [0, 0, 0, 0, 6, 0, 0]);
    }

    /// Given dan named a under an unsharded "name"
    /// When a handle that spreads "name" over 4 and says it was on one renames him to c
    /// Then the unsharded lookup of a no longer finds him
    #[tokio::test]
    async fn sharding_a_key_first_time_needs_its_one_shard_named() {
        let (memory, name) = (Memory::new(), key("name"));
        let one = Indexes::from([(name.clone(), IndexKind::Equality)]);
        let four = Indexes::new()
            .sharded(
                name.clone(),
                IndexKind::Equality,
                crate::domain::Shards::parse(4).unwrap(),
            )
            .was(name.clone(), crate::domain::Shards::ONE);
        let handle = |indexes| {
            Graph::builder()
                .storage(memory.storage())
                .indexes(indexes)
                .build()
        };
        let (g1, g4) = (handle(one), handle(four));
        g1.add_vertex("dan", "person", [("name", "a".into())])
            .await
            .unwrap();

        g4.update_vertex("dan", [("name", Some("c".into()))])
            .await
            .unwrap();

        assert_eq!(g1.v_has("name", "a").ids().await.unwrap(), []);
        assert_eq!(g4.v_has("name", "c").ids().await.unwrap(), [v("dan")]);
    }

    /// Given alice with 99 index items, "name" among them on 2 shards and said to have been on 4
    /// When one update renames her (deleting an item of each layout) and adds an indexed property
    /// Then it is refused: she would hold 100 items, and the earlier layout's delete is no offset
    #[tokio::test]
    async fn an_earlier_layout_delete_does_not_make_room_for_an_index_item() {
        let name = key("name");
        let shards = |n| crate::domain::Shards::parse(n).unwrap();
        let declared = (0..99).map(|i| (key(&format!("k{i:02}")), IndexKind::Equality));
        let indexes = declared
            .collect::<Indexes>()
            .sharded(name.clone(), IndexKind::Equality, shards(2))
            .was(name, shards(4));
        let g = Graph::builder()
            .storage(Memory::new().storage())
            .indexes(indexes)
            .build();
        let properties = (0..98).map(|i| (format!("k{i:02}"), Value::Int(i)));
        let properties: Vec<_> = properties.chain([("name".into(), "a".into())]).collect();
        let properties = properties.iter().map(|(k, v)| (k.as_str(), v.clone()));
        g.add_vertex("alice", "person", properties).await.unwrap();

        let change = [("name", Some("b".into())), ("k98", Some(Value::Int(98)))];
        let refused = g.update_vertex("alice", change).await;

        assert!(
            matches!(refused, Err(GraphError::TransactionTooLarge(101))),
            "{refused:?}"
        );
    }

    /// A plain handle and one declaring "nodes" over has_* edges (weight edges indexed), on
    /// one memory.
    fn late_tree() -> (Graph, Graph) {
        let memory = Memory::new();
        let tree = Tree {
            edges: Labels::prefix(label("has_")),
            parent: Parent::Source,
            partition_depth: 0,
            edge_labels: Labels::from(label("weight")),
        };
        let trees = Trees::parse([(crate::domain::TreeName::parse("nodes").unwrap(), tree)]);
        let plain = Graph::builder().storage(memory.storage()).build();
        let treed = (Graph::builder().storage(memory.storage()))
            .trees(trees.unwrap())
            .build();
        (plain, treed)
    }

    /// Given site has meter (since 1) and meter2, meter has sensor and weighs it, all added
    /// before the tree "nodes" was declared
    /// When the tree is reindexed from site, then again after sensor2 joins meter2 undeclared
    /// Then 3 and then 1 vertices are attached, the tree reads find them, the edges keep their
    /// properties, and detaching and deleting bottom-up works as for a tree built declared
    #[tokio::test]
    async fn a_tree_declared_late_is_attached_from_its_root() {
        let (plain, g) = late_tree();
        for (id, l) in [
            ("site", "site"),
            ("meter", "meter"),
            ("meter2", "meter"),
            ("sensor", "sensor"),
            ("sensor2", "sensor"),
        ] {
            plain.add_vertex(id, l, Properties::new()).await.unwrap();
        }
        plain
            .add_edge("site", "has_meter", "meter", [("since", Value::Int(1))])
            .await
            .unwrap();
        plain
            .add_edge("site", "has_meter", "meter2", Properties::new())
            .await
            .unwrap();
        plain
            .add_edge("meter", "has_sensor", "sensor", Properties::new())
            .await
            .unwrap();
        plain
            .add_edge("meter", "weight", "sensor", Properties::new())
            .await
            .unwrap();

        assert_eq!(g.reindex_tree("nodes", "site").await.unwrap(), 3);
        assert_eq!(g.reindex_tree("nodes", "site").await.unwrap(), 0);
        plain
            .add_edge("meter2", "has_sensor", "sensor2", Properties::new())
            .await
            .unwrap();
        assert_eq!(g.reindex_tree("nodes", "site").await.unwrap(), 1);

        assert_eq!(
            g.v(["site"])
                .descendants("nodes", None)
                .count()
                .await
                .unwrap(),
            4
        );
        assert_eq!(g.v(["sensor"]).ancestors("nodes").count().await.unwrap(), 2);
        let mut children = g.v(["site"]).children("nodes", None).ids().await.unwrap();
        children.sort();
        assert_eq!(children, [v("meter"), v("meter2")]);
        let weights = g
            .v(["site"])
            .subtree_out_e("nodes", "weight")
            .edges()
            .await
            .unwrap();
        assert_eq!(weights.len(), 1);
        let since = g
            .v(["site"])
            .out_e("has_meter")
            .has("since", 1)
            .count()
            .await;
        assert_eq!(since.unwrap(), 1);

        let early = g.remove_edge("site", "has_meter", "meter").await;
        assert!(
            matches!(early, Err(GraphError::TreeHasChildren(..))),
            "{early:?}"
        );
        g.remove_edge("meter", "weight", "sensor").await.unwrap();
        g.remove_edge("meter", "has_sensor", "sensor")
            .await
            .unwrap();
        g.delete_vertex("sensor").await.unwrap();
        g.remove_edge("site", "has_meter", "meter").await.unwrap();
        g.delete_vertex("meter").await.unwrap();
        assert_eq!(
            g.v(["site"])
                .descendants("nodes", None)
                .count()
                .await
                .unwrap(),
            2
        );
    }

    /// Given x under both a and b, and p under q under p, all added before the tree
    /// When the tree is reindexed from a then b, and from p
    /// Then x's second parent is refused, and so is the cycle
    #[tokio::test]
    async fn a_late_tree_refuses_a_second_parent_or_a_cycle() {
        let (plain, g) = late_tree();
        for id in ["a", "b", "x", "p", "q"] {
            plain
                .add_vertex(id, "node", Properties::new())
                .await
                .unwrap();
        }
        for (source, target) in [("a", "x"), ("b", "x"), ("p", "q"), ("q", "p")] {
            plain
                .add_edge(source, "has_node", target, Properties::new())
                .await
                .unwrap();
        }

        assert_eq!(g.reindex_tree("nodes", "a").await.unwrap(), 1);
        let second = g.reindex_tree("nodes", "b").await;
        assert!(
            matches!(second, Err(GraphError::TreeParentExists(_, ref x)) if *x == v("x")),
            "{second:?}"
        );
        let cycle = g.reindex_tree("nodes", "p").await;
        assert!(
            matches!(cycle, Err(GraphError::TreeLoop(_, ref p)) if *p == v("p")),
            "{cycle:?}"
        );
    }

    /// Given s under m under r added before the tree, and the tree reindexed from m first
    /// When it is reindexed from the root r
    /// Then m is attached under r with its branch: s two levels below r, its path rewritten
    #[tokio::test]
    async fn a_late_tree_brings_a_branch_attached_first_along() {
        let (plain, g) = late_tree();
        for id in ["r", "m", "s"] {
            plain
                .add_vertex(id, "node", Properties::new())
                .await
                .unwrap();
        }
        for (source, target) in [("r", "m"), ("m", "s")] {
            plain
                .add_edge(source, "has_node", target, Properties::new())
                .await
                .unwrap();
        }
        assert_eq!(g.reindex_tree("nodes", "m").await.unwrap(), 1);

        assert_eq!(g.reindex_tree("nodes", "r").await.unwrap(), 1);

        let ancestors = g.v(["s"]).ancestors("nodes").ids().await.unwrap();
        assert_eq!(ancestors.len(), 2);
        assert_eq!(
            g.v(["r"]).descendants("nodes", None).count().await.unwrap(),
            2
        );
        assert_eq!(
            g.v(["m"]).descendants("nodes", None).ids().await.unwrap(),
            [v("s")]
        );
    }

    /// Given meter with 96 weight edges under site, added before the tree
    /// When the tree is reindexed from site
    /// Then all 96 are indexed: 95 in meter's attach, the last one after it
    #[tokio::test]
    async fn a_late_tree_indexes_more_out_edges_than_one_transaction_holds() {
        let (plain, g) = late_tree();
        for id in ["site", "meter"] {
            plain
                .add_vertex(id, "node", Properties::new())
                .await
                .unwrap();
        }
        plain
            .add_edge("site", "has_meter", "meter", Properties::new())
            .await
            .unwrap();
        for i in 0..96 {
            let sensor = format!("s{i:02}");
            plain
                .add_vertex(sensor.as_str(), "sensor", Properties::new())
                .await
                .unwrap();
            plain
                .add_edge("meter", "weight", sensor.as_str(), Properties::new())
                .await
                .unwrap();
        }

        assert_eq!(g.reindex_tree("nodes", "site").await.unwrap(), 1);

        let weights = g.v(["site"]).subtree_out_e("nodes", "weight").count().await;
        assert_eq!(weights.unwrap(), 96);
    }

    /// The memory's storage, each call counted in `calls`.
    fn counted(memory: &Memory, calls: &Arc<Calls>) -> Storage {
        let s = memory.storage();
        Storage {
            query_edges: counting(s.query_edges, calls, |c| &c.edges),
            get_vertices: counting(s.get_vertices, calls, |c| &c.vertices),
            get_edges: counting(s.get_edges, calls, |c| &c.edge_items),
            query_prefix: counting(s.query_prefix, calls, |c| &c.prefixes),
            query_index: counting(s.query_index, calls, |c| &c.index),
            query_range: counting(s.query_range, calls, |c| &c.ranges),
            get_vertex: counting(s.get_vertex, calls, |c| &c.vertex),
            put_vertex: counting(s.put_vertex, calls, |c| &c.writes),
            update_vertex: counting(s.update_vertex, calls, |c| &c.writes),
            delete_vertex: counting(s.delete_vertex, calls, |c| &c.writes),
            put_edge: counting(s.put_edge, calls, |c| &c.writes),
            update_edge: counting(s.update_edge, calls, |c| &c.writes),
            delete_edge: counting(s.delete_edge, calls, |c| &c.writes),
            reindex_edges: {
                let (port, calls) = (s.reindex_edges, calls.clone());
                Box::new(move |w: EdgeReindex| {
                    calls.reindexed.lock().unwrap().push(w.edges.len());
                    port(w)
                })
            },
            next_ordinal: counting(s.next_ordinal, calls, |c| &c.writes),
            rehang: counting(s.rehang, calls, |c| &c.writes),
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
            &traversal.clone().indexed(&g.trees),
            |k| (s.query_edges)((k, Read::Eventual)),
            |keys| (s.get_vertices)((keys, Read::Eventual)),
            |keys| (s.get_edges)(keys),
            |k| (s.query_prefix)(k),
            |q| (s.query_index)(q),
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
            .trees(
                Trees::parse([(
                    org.clone(),
                    Tree {
                        edges: has,
                        parent: Parent::Source,
                        partition_depth: 0,
                        edge_labels: Labels::none(),
                    },
                )])
                .unwrap(),
            )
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

    /// A graph over memory whose tree "org" (edges "has", parent at the source) is indexed by
    /// path, one index partition per vertex `partition_depth` levels below a root.
    fn pathed(partition_depth: usize) -> Graph {
        pathed_over(&Memory::new(), partition_depth)
    }

    /// [`pathed`] over `memory`, so a test can read its items.
    fn pathed_over(memory: &Memory, partition_depth: usize) -> Graph {
        let has = Labels::from(Label::parse("has").unwrap());
        let org = Tree {
            edges: has,
            parent: Parent::Source,
            partition_depth,
            edge_labels: Labels::none(),
        };
        Graph::builder()
            .storage(memory.storage())
            .trees(Trees::parse([(TreeName::parse("org").unwrap(), org)]).unwrap())
            .build()
    }

    /// The path of a vertex whose ancestors, then itself, are the `ordinals`-th children of
    /// their parents; the tests write it as those numbers, `1 3` for `path(&[1, 3])`.
    fn path(ordinals: &[u64]) -> String {
        (ordinals.iter())
            .map(|&n| TreePath::below(None, n).as_str().to_owned())
            .collect()
    }

    /// The path stored on a vertex attached in the path tree.
    async fn path_of(g: &Graph, id: &str) -> String {
        let key = crate::keys::vertex_key(&v(id));
        let record = (g.storage.get_vertex)((key, Read::Strong)).await.unwrap();
        let place = record.unwrap().trees.remove("org").unwrap_or_default();
        place.path.expect("attached").as_str().to_owned()
    }

    /// A vertex's keys in the path tree, held by its membership item, its path also on its
    /// vertex item; `None` with neither.
    async fn position(memory: &Memory, id: &str) -> Option<crate::keys::IndexKeys> {
        use crate::memory::Item;
        let items = memory.items();
        let keys = match items.get(&crate::keys::membership_key(&tree("org"), &v(id))) {
            Some(Item::Membership { keys, .. }) => Some(keys.clone()),
            _ => None,
        };
        let path = match items.get(&crate::keys::vertex_key(&v(id))) {
            Some(Item::Vertex(record)) => record.trees.get("org").and_then(|p| p.path.clone()),
            _ => None,
        };
        assert_eq!(
            path,
            keys.as_ref().map(|k| k.path.clone()),
            "{id}'s pth#org"
        );
        keys
    }

    async fn grown(g: &Graph, edges: &[(&str, &str)]) {
        let mut seen = std::collections::BTreeSet::new();
        for (parent, child) in edges {
            for id in [parent, child] {
                if seen.insert(*id) {
                    g.add_vertex(*id, "node", [] as [(&str, Value); 0])
                        .await
                        .unwrap();
                }
            }
            g.add_edge(*parent, "has", *child, [] as [(&str, Value); 0])
                .await
                .unwrap();
        }
    }

    /// Given a path-indexed tree with one partition per child of a root
    /// When a, then b and c under a, then d under b are attached
    /// Then each child's path is its parent's plus its ordinal among its parent's children (b 1,
    /// c 2, d b's 1), a child of the root and all below it share its partition.
    #[tokio::test]
    async fn an_attach_in_a_path_tree_writes_index_keys() {
        let memory = Memory::new();
        let g = pathed_over(&memory, 1);
        grown(&g, &[("a", "b"), ("a", "c"), ("b", "d")]).await;

        let (a, b, c, d) = (
            position(&memory, "a").await,
            position(&memory, "b").await,
            position(&memory, "c").await,
            position(&memory, "d").await,
        );
        let keys = |p: &Option<crate::keys::IndexKeys>| {
            let k = p.as_ref().expect("attached");
            [
                k.path.as_str(),
                &k.subtree,
                &k.labels,
                &k.children,
                &k.sibling,
            ]
            .map(str::to_owned)
        };
        assert_eq!(a, None);
        assert_eq!(
            keys(&b),
            [&path(&[1]), "S#org#b", "L#org#b#node", "K#org#a", "node#b"]
        );
        assert_eq!(
            keys(&c),
            [&path(&[2]), "S#org#c", "L#org#c#node", "K#org#a", "node#c"]
        );
        assert_eq!(
            keys(&d),
            [
                &path(&[1, 1]),
                "S#org#b",
                "L#org#b#node",
                "K#org#b",
                "node#d"
            ]
        );
        let above_d = Traversal::v([v("d")]).ancestors(TreeName::parse("org").unwrap());
        assert_eq!(core_ids(&g, &above_d).await, [v("a"), v("b")]);
    }

    /// Given two roots, each with a child
    /// Then each child's path is one component, the same under each root (its first child), and
    /// each has its own root's partition.
    #[tokio::test]
    async fn two_roots_of_a_path_tree_share_no_partition() {
        let memory = Memory::new();
        let g = pathed_over(&memory, 0);
        grown(&g, &[("r1", "x"), ("r2", "y")]).await;

        let (x, y) = (position(&memory, "x").await, position(&memory, "y").await);
        let (x, y) = (x.unwrap(), y.unwrap());
        assert_eq!(
            (x.path.as_str(), y.path.as_str()),
            (&path(&[1])[..], &path(&[1])[..])
        );
        assert_eq!(
            (x.subtree.as_str(), y.subtree.as_str()),
            ("S#org#r1", "S#org#r2")
        );
        assert_eq!(
            (x.labels.as_str(), y.labels.as_str()),
            ("L#org#r1#node", "L#org#r2#node")
        );
    }

    /// Given a with children b and c
    /// When c is detached and attached again
    /// Then detached it has no index key, and attached again it has a new path (a's third child).
    #[tokio::test]
    async fn a_detach_in_a_path_tree_removes_the_index_keys() {
        let memory = Memory::new();
        let g = pathed_over(&memory, 0);
        grown(&g, &[("a", "b"), ("a", "c")]).await;
        g.remove_edge("a", "has", "c").await.unwrap();

        assert_eq!(position(&memory, "c").await, None);
        g.add_edge("a", "has", "c", [] as [(&str, Value); 0])
            .await
            .unwrap();
        assert_eq!(path_of(&g, "c").await, path(&[3]));
    }

    /// Given a and b in a path tree
    /// When b is attached under a, then detached
    /// Then attached, b's vertex keeps its path (a's first child, 1) in its place in org;
    /// detached, it has none.
    #[tokio::test]
    async fn the_vertex_keeps_its_path_in_its_place() {
        let g = pathed(0);
        let place = async || {
            let key = crate::keys::vertex_key(&v("b"));
            let record = (g.storage.get_vertex)((key, Read::Strong)).await.unwrap();
            record.unwrap().trees.remove("org").unwrap_or_default()
        };
        grown(&g, &[("a", "b")]).await;

        let attached = place().await.path.map(|p| p.as_str().to_owned());
        assert_eq!(attached, Some(path(&[1])));
        g.remove_edge("a", "has", "b").await.unwrap();
        assert_eq!(place().await.path, None);
    }

    /// Given an attach of c under a computed from a read
    /// When b is attached under a after that read
    /// Then the attach of c succeeds too: it takes a's next ordinal after the read, so c gets a
    /// path of its own beside b's (2 and 1), and a has both children.
    #[tokio::test]
    async fn a_sibling_attached_since_the_read_does_not_conflict_in_a_path_tree() {
        let g = pathed(0);
        for id in ["a", "b", "c"] {
            g.add_vertex(id, "node", [] as [(&str, Value); 0])
                .await
                .unwrap();
        }
        let keys = vec![
            crate::keys::vertex_key(&v("a")),
            crate::keys::vertex_key(&v("c")),
        ];
        let stale = (g.storage.get_vertices)((keys, Read::Strong))
            .await
            .unwrap();
        g.add_edge("a", "has", "b", [] as [(&str, Value); 0])
            .await
            .unwrap();

        let edge = edge("a", "has", "c").unwrap();
        let late = logic::add_edge_indexed(
            &edge,
            &Properties::new(),
            &g.trees,
            |_| std::future::ready(Ok(stale)),
            |k| (g.storage.query_edges)((k, Read::Strong)),
            |w| (g.storage.put_edge)(w),
            |w| (g.storage.reindex_edges)(w),
            |k| (g.storage.next_ordinal)(k),
        )
        .await;
        assert_eq!(late, Ok(()));
        assert_eq!(path_of(&g, "b").await, path(&[1]));
        assert_eq!(path_of(&g, "c").await, path(&[2]));
        let children = g.v(["a"]).children("org", None).ids().await;
        assert_eq!(names(children.unwrap()), ["b", "c"]);
    }

    /// Given p and c, and an attach of c under p computed from a read of both
    /// When p is deleted before the attach runs
    /// Then the attach is VertexMissing(p): p's count is refused, and no item for p is made.
    #[tokio::test]
    async fn an_attach_under_a_parent_deleted_since_the_read_is_refused() {
        let memory = Memory::new();
        let g = pathed_over(&memory, 0);
        for id in ["p", "c"] {
            g.add_vertex(id, "node", [] as [(&str, Value); 0])
                .await
                .unwrap();
        }
        let p = crate::keys::vertex_key(&v("p"));
        let keys = vec![p.clone(), crate::keys::vertex_key(&v("c"))];
        let stale = (g.storage.get_vertices)((keys, Read::Strong))
            .await
            .unwrap();
        g.delete_vertex("p").await.unwrap();

        let late = logic::add_edge_indexed(
            &edge("p", "has", "c").unwrap(),
            &Properties::new(),
            &g.trees,
            |_| std::future::ready(Ok(stale)),
            |k| (g.storage.query_edges)((k, Read::Strong)),
            |w| (g.storage.put_edge)(w),
            |w| (g.storage.reindex_edges)(w),
            |k| (g.storage.next_ordinal)(k),
        )
        .await;
        assert_eq!(late, Err(GraphError::VertexMissing(v("p"))));
        assert!(!memory.items().contains_key(&p));
    }

    /// Adds `e` with `g`'s trees through logic, taking counts from `next`.
    async fn attach_counted<O, OF>(g: &Graph, e: &Edge, next: O) -> Result<(), GraphError>
    where
        O: Fn((Key, String)) -> OF,
        OF: std::future::Future<Output = Result<u64, StoreError>>,
    {
        logic::add_edge_indexed(
            e,
            &Properties::new(),
            &g.trees,
            |k| (g.storage.get_vertices)((k, Read::Strong)),
            |k| (g.storage.query_edges)((k, Read::Strong)),
            |w| (g.storage.put_edge)(w),
            |w| (g.storage.reindex_edges)(w),
            next,
        )
        .await
    }

    /// A count that must not be taken.
    fn no_count(_: (Key, String)) -> std::future::Ready<Result<u64, StoreError>> {
        panic!("a refused attach takes no count")
    }

    /// Given c under a, d with a child e, and m in site under h0 (added with only site declared)
    /// When c, d and a missing e2 are attached under b, and m in h in org and site (org first)
    /// Then each is refused (TreeParentExists, TreeHasChildren, VertexMissing, TreeParentExists
    /// in site) before
    /// any count is taken; and a count refused as Conflict or Throttled is that error.
    #[tokio::test]
    async fn a_refused_attach_takes_no_count() {
        let memory = Memory::new();
        let g = pathed_over(&memory, 0);
        grown(&g, &[("a", "c"), ("d", "e")]).await;
        g.add_vertex("b", "node", [] as [(&str, Value); 0])
            .await
            .unwrap();
        let has = |child| edge("b", "has", child).unwrap();
        let refused = attach_counted(&g, &has("c"), no_count).await;
        assert_eq!(
            refused,
            Err(GraphError::TreeParentExists(tree("org"), v("c")))
        );
        let refused = attach_counted(&g, &has("d"), no_count).await;
        assert_eq!(
            refused,
            Err(GraphError::TreeHasChildren(tree("org"), v("d")))
        );
        let failing = |e: StoreError| move |_| std::future::ready(Err(e.clone()));
        let missing = attach_counted(&g, &has("e2"), no_count).await;
        assert_eq!(missing, Err(GraphError::VertexMissing(v("e2"))));
        g.add_vertex("f", "node", [] as [(&str, Value); 0])
            .await
            .unwrap();
        let conflict = attach_counted(&g, &has("f"), failing(StoreError::Conflict)).await;
        assert_eq!(conflict, Err(GraphError::Conflict));
        let throttled = attach_counted(&g, &has("f"), failing(StoreError::Throttled)).await;
        assert_eq!(throttled, Err(GraphError::Throttled));
        assert_eq!(position(&memory, "f").await, None);

        let in_tree = || Tree {
            edges: Labels::from(Label::parse("in").unwrap()),
            parent: Parent::Target,
            partition_depth: 0,
            edge_labels: Labels::none(),
        };
        let shared = Memory::new();
        let over = |trees: Vec<&str>| {
            let trees = trees.into_iter().map(|t| (tree(t), in_tree()));
            Graph::builder()
                .storage(shared.storage())
                .trees(Trees::parse(trees).unwrap())
                .build()
        };
        let (site, both) = (over(vec!["site"]), over(vec!["org", "site"]));
        for id in ["m", "h", "h0"] {
            site.add_vertex(id, "node", [] as [(&str, Value); 0])
                .await
                .unwrap();
        }
        site.add_edge("m", "in", "h0", [] as [(&str, Value); 0])
            .await
            .unwrap();
        let refused = attach_counted(&both, &edge("m", "in", "h").unwrap(), no_count).await;
        assert_eq!(
            refused,
            Err(GraphError::TreeParentExists(tree("site"), v("m")))
        );
    }

    /// Given a chain of 511 first children (1,022 bytes) ending at n511, and one of 512 ending
    /// at p512 (1,024 bytes)
    /// When 36 children are attached under n511, and one under p512
    /// Then the first 35 take 2-byte components (1,024 bytes) and the 36th, 3 bytes (210), is
    /// PathTooLong(1025) after its count; the one under p512 is PathTooLong(1026) before any.
    #[tokio::test]
    async fn a_path_too_long_is_refused_by_its_counted_component() {
        let g = pathed(0);
        let none = [] as [(&str, Value); 0];
        let chain = async |name: &str, levels: usize| {
            let id = |i: usize| format!("{name}{i}");
            g.add_vertex(id(0), "node", none.clone()).await.unwrap();
            for i in 1..=levels {
                g.add_vertex(id(i), "node", none.clone()).await.unwrap();
                g.add_edge(id(i - 1), "has", id(i), none.clone())
                    .await
                    .unwrap();
            }
        };
        chain("n", 511).await;
        assert_eq!(path_of(&g, "n511").await.len(), 1022);
        for i in 1..=36 {
            let child = format!("k{i}");
            g.add_vertex(child.as_str(), "node", none.clone())
                .await
                .unwrap();
            let attached = g
                .add_edge("n511", "has", child.as_str(), none.clone())
                .await;
            match i {
                36 => assert_eq!(attached, Err(GraphError::PathTooLong(1025))),
                _ => assert_eq!(attached, Ok(())),
            }
        }
        assert_eq!(path_of(&g, "k35").await.len(), 1024);

        chain("p", 512).await;
        g.add_vertex("q", "node", none.clone()).await.unwrap();
        let deep = attach_counted(&g, &edge("p512", "has", "q").unwrap(), no_count).await;
        assert_eq!(deep, Err(GraphError::PathTooLong(1026)));
    }

    /// Given p under r, and an attach of c under p computed from a read
    /// When p is detached and attached under r again after that read (same ancestors, a new path)
    /// Then the attach of c conflicts: its path would start with the path p no longer has.
    #[tokio::test]
    async fn a_parent_moved_since_the_read_conflicts_in_a_path_tree() {
        let g = pathed(0);
        grown(&g, &[("r", "p")]).await;
        g.add_vertex("c", "node", [] as [(&str, Value); 0])
            .await
            .unwrap();
        let keys = vec![
            crate::keys::vertex_key(&v("p")),
            crate::keys::vertex_key(&v("c")),
        ];
        let stale = (g.storage.get_vertices)((keys, Read::Strong))
            .await
            .unwrap();
        g.remove_edge("r", "has", "p").await.unwrap();
        g.add_edge("r", "has", "p", [] as [(&str, Value); 0])
            .await
            .unwrap();
        assert_eq!(path_of(&g, "p").await, path(&[2]));

        let late = logic::add_edge_indexed(
            &edge("p", "has", "c").unwrap(),
            &Properties::new(),
            &g.trees,
            |_| std::future::ready(Ok(stale)),
            |k| (g.storage.query_edges)((k, Read::Strong)),
            |w| (g.storage.put_edge)(w),
            |w| (g.storage.reindex_edges)(w),
            |k| (g.storage.next_ordinal)(k),
        )
        .await;
        assert_eq!(late, Err(GraphError::Conflict));
        g.add_edge("p", "has", "c", [] as [(&str, Value); 0])
            .await
            .unwrap();
        // The conflicting attach took p's first ordinal.
        assert_eq!(path_of(&g, "c").await, path(&[2, 2]));
    }

    /// Given r, and c labelled node and named C, in a path tree partitioned at its roots
    /// When c is attached under r, then detached
    /// Then attached, c's membership item (V#c, T#org) holds its label, its properties as read
    /// and its keys: path 1, partition S#org#r, L#org#r#node, K#org#r and node#c; detached, it
    /// is gone.
    #[tokio::test]
    async fn an_attach_puts_the_membership_item_and_a_detach_deletes_it() {
        let memory = Memory::new();
        let g = Graph {
            storage: memory.storage(),
            ..pathed(0)
        };
        let named = [("name", Value::Str("C".into()))];
        g.add_vertex("r", "node", [] as [(&str, Value); 0])
            .await
            .unwrap();
        g.add_vertex("c", "node", named.clone()).await.unwrap();
        let member = Key {
            pk: "V#c".into(),
            sk: "T#org".into(),
        };

        g.add_edge("r", "has", "c", [] as [(&str, Value); 0])
            .await
            .unwrap();
        let expected = crate::memory::Item::Membership {
            label: "node".into(),
            properties: BTreeMap::from([("name".into(), Value::Str("C".into()))]),
            keys: crate::keys::IndexKeys {
                path: crate::keys::TreePath::parse(&path(&[1])).unwrap(),
                subtree: "S#org#r".into(),
                labels: "L#org#r#node".into(),
                children: "K#org#r".into(),
                sibling: "node#c".into(),
            },
        };
        assert_eq!(memory.items().get(&member), Some(&expected));
        g.remove_edge("r", "has", "c").await.unwrap();
        assert_eq!(memory.items().get(&member), None);
    }

    /// Given c attached under r in a path tree partitioned at its roots
    /// When the subtree, labels and children indexes are read where c is
    /// Then each holds c's membership item (V#c, T#org), not its vertex item.
    #[tokio::test]
    async fn the_tree_indexes_hold_the_membership_items() {
        use crate::keys::{IndexQuery, TreeIndex};
        let g = pathed(0);
        grown(&g, &[("r", "c")]).await;
        let member = crate::keys::membership_key(&tree("org"), &v("c"));

        for (index, partition) in [
            (TreeIndex::Subtree, "S#org#r"),
            (TreeIndex::Labels, "L#org#r#node"),
            (TreeIndex::Children, "K#org#r"),
        ] {
            let query = IndexQuery {
                index,
                partition: partition.into(),
                prefix: String::new(),
            };
            let found = (g.storage.query_index)(query).await.unwrap();
            let keys: Vec<Key> = found.into_iter().map(|i| i.key).collect();
            assert_eq!(keys, std::slice::from_ref(&member), "{index:?}");
        }
    }

    /// Given r and c in a path tree, c attached under r
    /// When c and r are updated
    /// Then c's write carries its membership item (V#c, T#org), r's none: r is a root.
    #[tokio::test]
    async fn an_update_carries_the_membership_items_of_the_vertex() {
        let g = pathed(0);
        grown(&g, &[("r", "c")]).await;
        let named = BTreeMap::from([(key("name"), Some(Value::Str("N".into())))]);
        for (id, expected) in [
            (
                "c",
                vec![crate::keys::membership_key(&tree("org"), &v("c"))],
            ),
            ("r", vec![]),
        ] {
            logic::update_vertex(
                &v(id),
                &named,
                &g.indexes,
                &Trees::new(),
                |k| (g.storage.get_vertex)((k, Read::Strong)),
                |w| {
                    assert_eq!(w.membership, expected);
                    (g.storage.update_vertex)(w)
                },
            )
            .await
            .unwrap();
        }
    }

    /// Given r, and c named C aged 1, in a path tree with name indexed, c attached under r
    /// When c's name is set to D and her age removed, then her name removed
    /// Then her membership item's copy holds name D alone, then nothing, its label and keys
    /// unchanged; the first update is 4 operations: the vertex, the membership item, the old
    /// and the new name item.
    #[tokio::test]
    async fn an_update_rewrites_the_membership_copy() {
        let memory = Memory::new();
        let g = Graph {
            storage: memory.storage(),
            indexes: Indexes::from([(key("name"), crate::domain::IndexKind::Equality)]),
            ..pathed(0)
        };
        g.add_vertex("r", "node", [] as [(&str, Value); 0])
            .await
            .unwrap();
        let named = [("name", Value::from("C")), ("age", Value::Int(1))];
        g.add_vertex("c", "node", named).await.unwrap();
        g.add_edge("r", "has", "c", [] as [(&str, Value); 0])
            .await
            .unwrap();
        let member = crate::keys::membership_key(&tree("org"), &v("c"));
        let copy = || match memory.items().get(&member).cloned() {
            Some(crate::memory::Item::Membership {
                label,
                properties,
                keys,
            }) => (label, properties, keys),
            other => panic!("no membership item: {other:?}"),
        };
        let (label, _, keys) = copy();
        let changes = BTreeMap::from([(key("name"), Some(Value::from("D"))), (key("age"), None)]);

        logic::update_vertex(
            &v("c"),
            &changes,
            &g.indexes,
            &Trees::new(),
            |k| (g.storage.get_vertex)((k, Read::Strong)),
            |w| {
                let operations = 1 + w.membership.len() + w.delete.len() + w.put.len();
                assert_eq!(operations, 4);
                (g.storage.update_vertex)(w)
            },
        )
        .await
        .unwrap();
        let d = BTreeMap::from([("name".to_owned(), Value::from("D"))]);
        assert_eq!(copy(), (label.clone(), d, keys.clone()));
        g.update_vertex("c", [("name", None)]).await.unwrap();
        assert_eq!(copy(), (label, BTreeMap::new(), keys));
    }

    /// Given c attached under r in a path tree, its membership item lost
    /// When c is updated
    /// Then it is refused as a storage error, not a missing vertex; c keeps its properties and
    /// no membership item is made.
    #[tokio::test]
    async fn an_update_does_not_recreate_a_lost_membership_item() {
        let memory = Memory::new();
        let g = Graph {
            storage: memory.storage(),
            ..pathed(0)
        };
        grown(&g, &[("r", "c")]).await;
        let member = crate::keys::membership_key(&tree("org"), &v("c"));
        memory.items().remove(&member);

        let got = g.update_vertex("c", [("name", Some("C".into()))]).await;
        let missing = format!("membership item {member:?} is missing");
        assert_eq!(got, Err(GraphError::Storage(missing)));
        let c = g.get_vertex("c").await.unwrap().unwrap();
        assert_eq!(c.properties, Properties::new());
        assert_eq!(memory.items().get(&member), None);
    }

    async fn revision_of(g: &Graph, id: &str) -> u64 {
        let key = crate::keys::vertex_key(&v(id));
        let record = (g.storage.get_vertex)((key, Read::Strong)).await.unwrap();
        record.unwrap().revision
    }

    /// Given r and c in a path tree
    /// When c is attached under r, then detached
    /// Then each moves c's revision on (1, then 2), as each copies or drops its properties; r
    /// stays at 0.
    #[tokio::test]
    async fn an_attach_or_detach_in_a_path_tree_moves_the_child_revision() {
        let g = pathed(0);
        grown(&g, &[("r", "c")]).await;
        assert_eq!(
            (revision_of(&g, "r").await, revision_of(&g, "c").await),
            (0, 1)
        );
        g.remove_edge("r", "has", "c").await.unwrap();
        assert_eq!(
            (revision_of(&g, "r").await, revision_of(&g, "c").await),
            (0, 2)
        );
    }

    /// Given r and c in a path tree, and an update of c's name computed from a read
    /// When c is attached under r before the update lands
    /// Then the update conflicts and writes nothing: the attach copied c's properties as read.
    #[tokio::test]
    async fn an_update_planned_before_an_attach_conflicts() {
        let g = pathed(0);
        for id in ["r", "c"] {
            g.add_vertex(id, "node", [] as [(&str, Value); 0])
                .await
                .unwrap();
        }
        let named = BTreeMap::from([(key("name"), Some(Value::Str("C".into())))]);

        let late = logic::update_vertex(
            &v("c"),
            &named,
            &g.indexes,
            &Trees::new(),
            |k| (g.storage.get_vertex)((k, Read::Strong)),
            |w| async {
                g.add_edge("r", "has", "c", [] as [(&str, Value); 0])
                    .await
                    .unwrap();
                (g.storage.update_vertex)(w).await
            },
        )
        .await;
        assert_eq!(late, Err(GraphError::Conflict));
        let c = g.get_vertex("c").await.unwrap().unwrap();
        assert_eq!(c.properties, Properties::new());
    }

    /// Given r and c in a path tree, and an attach of c under r computed from a read
    /// When c's name is updated before the attach lands, and likewise for its detach
    /// Then the attach and the detach conflict and write nothing: they would copy or drop
    /// properties c no longer has.
    #[tokio::test]
    async fn an_attach_or_detach_planned_before_an_update_conflicts() {
        let memory = Memory::new();
        let g = pathed_over(&memory, 0);
        for id in ["r", "c"] {
            g.add_vertex(id, "node", [] as [(&str, Value); 0])
                .await
                .unwrap();
        }
        let rename = async |name: &str| {
            let changes = [("name", Some(Value::Str(name.into())))];
            g.update_vertex("c", changes).await.unwrap();
        };
        let has = edge("r", "has", "c").unwrap();
        let (get, edges, reindex) = (
            |k| (g.storage.get_vertices)((k, Read::Strong)),
            |k| (g.storage.query_edges)((k, Read::Strong)),
            |w| (g.storage.reindex_edges)(w),
        );

        let put = |w| async {
            rename("C").await;
            (g.storage.put_edge)(w).await
        };
        let trees = &g.trees;
        let props = Properties::new();
        let late = logic::add_edge_indexed(&has, &props, trees, get, edges, put, reindex, |k| {
            (g.storage.next_ordinal)(k)
        });
        assert_eq!(late.await, Err(GraphError::Conflict));
        assert_eq!(position(&memory, "c").await, None);

        g.add_edge("r", "has", "c", [] as [(&str, Value); 0])
            .await
            .unwrap();
        let delete = |w| async {
            rename("D").await;
            (g.storage.delete_edge)(w).await
        };
        let late = logic::remove_edge_indexed(&has, trees, get, edges, delete, reindex);
        assert_eq!(late.await, Err(GraphError::Conflict));
        // The conflicting attach took r's first ordinal.
        assert_eq!(path_of(&g, "c").await, path(&[2]));
    }

    /// Given a chain in a path tree, each level a first child adding a 2-byte component (11)
    /// Then level 512 (1,024 bytes) is attached and level 513 (1,026) is refused.
    #[tokio::test]
    async fn a_path_longer_than_a_sort_key_is_refused() {
        let g = pathed(0);
        let id = |i: usize| format!("n{i}");
        g.add_vertex(id(0), "node", [] as [(&str, Value); 0])
            .await
            .unwrap();
        for i in 1..=513 {
            g.add_vertex(id(i), "node", [] as [(&str, Value); 0])
                .await
                .unwrap();
            let attached = g
                .add_edge(id(i - 1), "has", id(i), [] as [(&str, Value); 0])
                .await;
            match i {
                513 => assert_eq!(attached, Err(GraphError::PathTooLong(1026))),
                _ => assert_eq!(attached, Ok(())),
            }
        }
        assert_eq!(path_of(&g, "n512").await.len(), 1024);
    }

    /// Attaches `child` under `parent` as the code before ULID components did: at the ordinal
    /// path `old`, written in place of the path the attach would give (its count still taken).
    async fn attach_at_ordinal(g: &Graph, parent: &str, child: &str, old: &str) {
        let put = |mut w: EdgeWrite| {
            for i in w.attach.iter_mut().map(|a| &mut a.index) {
                i.keys.path = TreePath::parse(old).unwrap();
            }
            (g.storage.put_edge)(w)
        };
        logic::add_edge_indexed(
            &edge(parent, "has", child).unwrap(),
            &Properties::new(),
            &g.trees,
            |k| (g.storage.get_vertices)((k, Read::Strong)),
            |k| (g.storage.query_edges)((k, Read::Strong)),
            put,
            |w| (g.storage.reindex_edges)(w),
            |k| (g.storage.next_ordinal)(k),
        )
        .await
        .unwrap();
    }

    /// Given a tree whose b and c were attached at the ordinal paths 10 and 1010 of the earlier
    /// layout (each taking its parent's count all the same: a's 1, b's 1)
    /// When d is attached under b and e under c now
    /// Then d (b's 2) and e (c's 1) get counted components below the old paths, and
    /// descendants and children read old and new paths alike.
    #[tokio::test]
    async fn a_tree_with_ordinal_paths_grows_with_counted_components() {
        let g = pathed(0);
        for id in ["a", "b", "c", "d", "e"] {
            g.add_vertex(id, "node", [] as [(&str, Value); 0])
                .await
                .unwrap();
        }
        attach_at_ordinal(&g, "a", "b", "10").await;
        attach_at_ordinal(&g, "b", "c", "1010").await;

        for (parent, child) in [("b", "d"), ("c", "e")] {
            g.add_edge(parent, "has", child, [] as [(&str, Value); 0])
                .await
                .unwrap();
        }
        assert_eq!(path_of(&g, "d").await, format!("10{}", path(&[2])));
        assert_eq!(path_of(&g, "e").await, format!("1010{}", path(&[1])));
        let below = |id| descendants_of(&g, id, None);
        assert_eq!(below("a").await, [v("b"), v("c"), v("d"), v("e")]);
        assert_eq!(below("b").await, [v("c"), v("d"), v("e")]);
        assert_eq!(below("c").await, [v("e")]);
        let children = g.v(["b"]).children("org", None).ids().await;
        assert_eq!(names(children.unwrap()), ["c", "d"]);
    }

    /// Two roots in "org": r over a (over c over e, and d) and b (over f); s over t. The
    /// vertices d, e and f are units, the others nodes.
    async fn forest(g: &Graph) {
        for id in ["r", "a", "b", "c", "d", "e", "f", "s", "t"] {
            let label = if "def".contains(id) { "unit" } else { "node" };
            g.add_vertex(id, label, [("name", id.into())])
                .await
                .unwrap();
        }
        let edges = [
            ("r", "a"),
            ("r", "b"),
            ("a", "c"),
            ("a", "d"),
            ("c", "e"),
            ("b", "f"),
            ("s", "t"),
        ];
        for (parent, child) in edges {
            g.add_edge(parent, "has", child, [] as [(&str, Value); 0])
                .await
                .unwrap();
        }
    }

    async fn descendants_of(g: &Graph, id: &str, label: Option<Label>) -> Vec<VertexId> {
        let below = g.v_unchecked([id]).descendants("org", label);
        below.ids().await.unwrap()
    }

    /// Given the forest in a path tree at every partition depth
    /// Then descendants of every vertex, of any label and of each, are what the edges say, a
    /// root's never holding the other root's; and so are children.
    #[tokio::test]
    async fn a_path_tree_answers_tree_steps_at_every_partition_depth() {
        let below = |id: &str| match id {
            "r" => "abcdef",
            "a" => "cde",
            "b" => "f",
            "c" => "e",
            "s" => "t",
            _ => "",
        };
        let wanted = |id: &str, label: Option<&Label>| {
            let of = |d: char| match label.map(Label::as_str) {
                None => true,
                Some("unit") => "def".contains(d),
                Some("node") => !"def".contains(d),
                Some(_) => false,
            };
            let found = below(id).chars().filter(|d| of(*d));
            found.map(|d| v(&d.to_string())).collect::<Vec<_>>()
        };
        for depth in 0..=4 {
            let g = pathed(depth);
            forest(&g).await;
            for id in ["r", "a", "b", "c", "d", "e", "f", "s", "t", "nobody"] {
                for label in [None, Some("unit"), Some("node"), Some("uni")] {
                    let label = label.map(self::label);
                    let path = descendants_of(&g, id, label.clone()).await;
                    assert_eq!(
                        sorted(path),
                        wanted(id, label.as_ref()),
                        "below {id} of {label:?} at {depth}"
                    );
                }
            }
            let children = |id: &'static str, label: Option<&str>| {
                let found = g
                    .v_unchecked([id])
                    .children("org", label.map(self::label))
                    .ids();
                async { names(found.await.unwrap()) }
            };
            assert_eq!(children("r", None).await, ["a", "b"]);
            assert_eq!(children("a", None).await, ["c", "d"]);
            assert_eq!(children("a", Some("unit")).await, ["d"]);
            assert_eq!(children("a", Some("uni")).await, [""; 0]);
            assert_eq!(children("e", None).await, [""; 0]);
            assert_eq!(children("s", None).await, ["t"]);
        }
        let g = pathed(0);
        forest(&g).await;
        let below_r = names(g.v(["r"]).descendants("org", None).ids().await.unwrap());
        assert_eq!(below_r, ["a", "b", "c", "d", "e", "f"]);
    }

    /// Given the forest in a path tree with one partition per child of a root
    /// When a's descendants are read as vertices
    /// Then it costs the read of a and, beside it, one query of the partition a heads, which
    /// brings the labels and properties; from the root, above the partition depth, it is that
    /// guess, one query of its children and one per partition.
    #[tokio::test]
    async fn path_descendants_come_with_their_properties_from_the_index() {
        let calls = Arc::new(Calls::default());
        let has = Labels::from(Label::parse("has").unwrap());
        let org = Tree {
            edges: has,
            parent: Parent::Source,
            partition_depth: 1,
            edge_labels: Labels::none(),
        };
        let g = Graph::builder()
            .storage(counted(&Memory::new(), &calls))
            .trees(Trees::parse([(tree("org"), org)]).unwrap())
            .build();
        forest(&g).await;
        let spent = || {
            let read = calls.take();
            (read[1], calls.index.swap(0, SeqCst))
        };
        spent();

        let found = g
            .v_unchecked(["a"])
            .descendants("org", None)
            .vertices()
            .await
            .unwrap();
        assert_eq!(spent(), (1, 1));
        let mut found: Vec<(String, String)> = (found.iter())
            .map(|v| (v.id.as_str().to_owned(), v.label.as_str().to_owned()))
            .collect();
        found.sort();
        let named = |id: &str, label: &str| (id.to_owned(), label.to_owned());
        assert_eq!(
            found,
            [named("c", "node"), named("d", "unit"), named("e", "unit")]
        );
        let units = g
            .v_unchecked(["a"])
            .descendants("org", "unit")
            .values("name")
            .await;
        assert_eq!(sorted(units.unwrap()), [Value::from("d"), Value::from("e")]);
        assert_eq!(spent(), (1, 1));
        let all = g.v_unchecked(["r"]).descendants("org", None).count().await;
        assert_eq!((all, spent()), (Ok(6), (1, 4)));
        let kids = g.v_unchecked(["a"]).children("org", None).vertices().await;
        assert_eq!((kids.unwrap().len(), spent()), (2, (0, 1)));
    }

    /// A graph over `memory` with two path-indexed trees over shared vertices: org (r has a,
    /// r has b, a has m; declaring weight edges) and site (m in h, b in h; declaring feeds
    /// edges). m and b are in both; r and a in org only, h in site only.
    async fn two_trees(memory: &Memory) -> Graph {
        let tree_of = |label, parent, declared| Tree {
            edges: Labels::from(Label::parse(label).unwrap()),
            parent,
            partition_depth: 0,
            edge_labels: Labels::from(Label::parse(declared).unwrap()),
        };
        let g = Graph::builder()
            .storage(memory.storage())
            .trees(
                Trees::parse([
                    (tree("org"), tree_of("has", Parent::Source, "weight")),
                    (tree("site"), tree_of("in", Parent::Target, "feeds")),
                ])
                .unwrap(),
            )
            .build();
        for (id, label) in [("r", "node"), ("a", "node"), ("b", "node"), ("m", "meter")] {
            g.add_vertex(id, label, [("name", Value::from(id))])
                .await
                .unwrap();
        }
        g.add_vertex("h", "hall", [] as [(&str, Value); 0])
            .await
            .unwrap();
        let none = [] as [(&str, Value); 0];
        for (source, label, target) in [
            ("r", "has", "a"),
            ("r", "has", "b"),
            ("a", "has", "m"),
            ("m", "in", "h"),
            ("b", "in", "h"),
        ] {
            g.add_edge(source, label, target, none.clone())
                .await
                .unwrap();
        }
        g
    }

    /// A vertex's path in `tree` as its vertex item holds it.
    async fn path_in(g: &Graph, tree: &str, id: &str) -> Option<String> {
        let key = crate::keys::vertex_key(&v(id));
        let record = (g.storage.get_vertex)((key, Read::Strong)).await.unwrap();
        let place = record.unwrap().trees.remove(tree).unwrap_or_default();
        place.path.map(|p| p.as_str().to_owned())
    }

    /// Given two path-indexed trees over shared vertices
    /// When each tree's descendants, children and label reads run
    /// Then each returns only that tree's members, with their properties from its index, and
    /// each declared edge comes with its source's path in the tree that declares its label,
    /// from the index or a read of the source; an undeclared edge with none.
    #[tokio::test]
    async fn each_path_indexed_tree_reads_only_its_own_members() {
        let g = two_trees(&Memory::new()).await;

        let below = async |start: &str, tree: &str, of: Option<&str>| {
            let found = g.v_unchecked([start]).descendants(tree, of.map(label));
            names(found.ids().await.unwrap())
        };
        assert_eq!(below("r", "org", None).await, ["a", "b", "m"]);
        assert_eq!(below("h", "site", None).await, ["b", "m"]);
        assert_eq!(below("r", "site", None).await, [] as [&str; 0]);
        assert_eq!(below("h", "org", None).await, [] as [&str; 0]);
        assert_eq!(below("r", "org", Some("meter")).await, ["m"]);
        assert_eq!(below("h", "site", Some("meter")).await, ["m"]);
        let kids = async |start: &str, tree: &str| {
            names(
                g.v_unchecked([start])
                    .children(tree, None)
                    .ids()
                    .await
                    .unwrap(),
            )
        };
        assert_eq!(kids("a", "org").await, ["m"]);
        assert_eq!(kids("h", "site").await, ["b", "m"]);
        assert_eq!(kids("h", "org").await, [] as [&str; 0]);
        let named = g
            .v_unchecked(["h"])
            .descendants("site", "meter")
            .values("name");
        assert_eq!(named.await, Ok(vec![Value::from("m")]));

        let none = [] as [(&str, Value); 0];
        g.add_vertex("x", "node", none.clone()).await.unwrap();
        g.add_edge("m", "weight", "x", none.clone()).await.unwrap();
        g.add_edge("m", "feeds", "x", none).await.unwrap();
        let from = async |start: &str, tree: &str, label: &str| {
            let found = g.v_unchecked([start]).subtree_out_e(tree, label);
            sourced(found.edges_with_paths().await.unwrap())
        };
        // Ordinals: a 1, b 2 under r and m 1 under a in org; m 1 and b 2 under h in site.
        let (in_org, in_site) = (path(&[1, 1]), path(&[1]));
        assert_eq!(path_in(&g, "org", "m").await, Some(in_org.clone()));
        assert_eq!(from("r", "org", "weight").await, [at("m", "x", &in_org)]);
        assert_eq!(from("h", "site", "feeds").await, [at("m", "x", &in_site)]);
        let read =
            async |label: &str| sourced(g.v(["m"]).out_e(label).edges_with_paths().await.unwrap());
        assert_eq!(read("weight").await, [at("m", "x", &in_org)]);
        assert_eq!(read("feeds").await, [at("m", "x", &in_site)]);
        assert_eq!(read("in").await, [("m".to_owned(), "h".to_owned(), None)]);
        let refused = g
            .v_unchecked(["h"])
            .subtree_out_e("site", "weight")
            .count()
            .await;
        assert_eq!(refused, Err(GraphError::NotEdgeIndexed(label("weight"))));
    }

    /// Given org (has edges) declaring in edges, and site made of in edges, both path-indexed
    /// When m, attached in org under r, is attached in site by the edge m in h
    /// Then that edge is indexed by m's place in org, the tree that declares its label, not
    /// by the place the edge gives m in site.
    #[tokio::test]
    async fn an_attaching_edge_is_indexed_in_the_tree_declaring_its_label() {
        let tree_of = |label, parent, declared| Tree {
            edges: Labels::from(Label::parse(label).unwrap()),
            parent,
            partition_depth: 0,
            edge_labels: Labels::from(Label::parse(declared).unwrap()),
        };
        let g = Graph::builder()
            .storage(Memory::new().storage())
            .trees(
                Trees::parse([
                    (tree("org"), tree_of("has", Parent::Source, "in")),
                    (tree("site"), tree_of("in", Parent::Target, "feeds")),
                ])
                .unwrap(),
            )
            .build();
        let none = [] as [(&str, Value); 0];
        for id in ["r", "m", "h"] {
            g.add_vertex(id, "node", none.clone()).await.unwrap();
        }
        g.add_edge("r", "has", "m", none.clone()).await.unwrap();

        g.add_edge("m", "in", "h", none).await.unwrap();

        let found = g
            .v_unchecked(["r"])
            .subtree_out_e("org", "in")
            .edges_with_paths();
        let m_in_org = path_in(&g, "org", "m").await.unwrap();
        assert_eq!(sourced(found.await.unwrap()), [at("m", "h", &m_in_org)]);
        assert_eq!(
            names(
                g.v_unchecked(["h"])
                    .children("site", None)
                    .ids()
                    .await
                    .unwrap()
            ),
            ["m"]
        );
    }

    /// Given org and site both made of in edges and path-indexed, org declaring weight edges
    /// and site feeds edges, and m with 60 weight and 60 feeds out-edges
    /// When m in h is added, then m's name is updated, then the edge is removed
    /// Then the one edge attaches m in both trees (one revision step), its 120 edges take the
    /// room of one transaction and the rest follow, the update rewrites both membership items
    /// and the removal detaches m from both, its edges losing their keys.
    #[tokio::test]
    async fn one_edge_attaches_in_two_path_indexed_trees() {
        let memory = Memory::new();
        let g = in_two_trees(&memory, 60, 60).await;
        let none = [] as [(&str, Value); 0];
        let revision = || {
            let key = crate::keys::vertex_key(&v("m"));
            match memory.items().get(&key) {
                Some(crate::memory::Item::Vertex(record)) => record.revision,
                _ => panic!("m is gone"),
            }
        };
        let indexed = async |tree: &str, label: &str| {
            g.v_unchecked(["h"])
                .subtree_out_e(tree, label)
                .count()
                .await
        };

        g.add_edge("m", "in", "h", none).await.unwrap();
        assert_eq!(revision(), 1);
        assert!(path_in(&g, "org", "m").await.is_some());
        assert!(path_in(&g, "site", "m").await.is_some());
        assert_eq!(indexed("org", "weight").await, Ok(60));
        assert_eq!(indexed("site", "feeds").await, Ok(60));

        g.update_vertex("m", [("name", Some(Value::from("meter m")))])
            .await
            .unwrap();
        assert_eq!(
            member_name(&memory, "org", "m"),
            Some(Value::from("meter m"))
        );
        assert_eq!(
            member_name(&memory, "site", "m"),
            Some(Value::from("meter m"))
        );

        g.remove_edge("m", "in", "h").await.unwrap();
        assert_eq!(revision(), 3);
        assert_eq!(member_name(&memory, "org", "m"), None);
        assert_eq!(member_name(&memory, "site", "m"), None);
        assert_eq!(indexed("org", "weight").await, Ok(0));
        assert_eq!(indexed("site", "feeds").await, Ok(0));
        let edges = g.v_unchecked(["m"]).out_e(Labels::all()).count().await;
        assert_eq!(edges, Ok(120));
    }

    /// Given org and site as in [`one_edge_attaches_in_two_path_indexed_trees`], m with 100
    /// weight and 60 feeds out-edges, and every follow-up write of org failing
    /// When m in h is added, then m's out-edges are re-indexed
    /// Then the attach is reported as ReindexIncomplete(m, Throttled) after site's follow-up
    /// ran too: org has the 94 edges of the transaction, site all 60 (none fitted); the
    /// re-index then indexes all 100 in org.
    #[tokio::test]
    async fn each_trees_follow_up_runs_though_another_fails() {
        let g = in_two_trees(&Memory::new(), 100, 60).await;
        let indexed = async |tree: &str, label: &str| {
            g.v_unchecked(["h"])
                .subtree_out_e(tree, label)
                .count()
                .await
        };
        let reindex = |w: EdgeReindex| match w.tree.as_str() {
            "org" => Box::pin(std::future::ready(Err(StoreError::Throttled))) as Stored<()>,
            _ => (g.storage.reindex_edges)(w),
        };

        let attached = logic::add_edge_indexed(
            &edge("m", "in", "h").unwrap(),
            &Properties::new(),
            &g.trees,
            |k| (g.storage.get_vertices)((k, Read::Strong)),
            |k| (g.storage.query_edges)((k, Read::Strong)),
            |w| (g.storage.put_edge)(w),
            reindex,
            |k| (g.storage.next_ordinal)(k),
        )
        .await;

        let incomplete = GraphError::ReindexIncomplete(v("m"), Box::new(GraphError::Throttled));
        assert_eq!(attached, Err(incomplete));
        assert_eq!(indexed("org", "weight").await, Ok(94));
        assert_eq!(indexed("site", "feeds").await, Ok(60));
        g.reindex_out_edges("m").await.unwrap();
        assert_eq!(indexed("org", "weight").await, Ok(100));
        assert_eq!(indexed("site", "feeds").await, Ok(60));
    }

    /// Org and site, both made of in edges and path-indexed, org declaring weight edges and
    /// site feeds edges, over `memory`: h, and m with `weights` weight and `feeds` feeds
    /// out-edges to t0, t1, ...
    async fn in_two_trees(memory: &Memory, weights: usize, feeds: usize) -> Graph {
        let in_edges = |declared| Tree {
            edges: Labels::from(Label::parse("in").unwrap()),
            parent: Parent::Target,
            partition_depth: 0,
            edge_labels: Labels::from(Label::parse(declared).unwrap()),
        };
        let trees = [
            (tree("org"), in_edges("weight")),
            (tree("site"), in_edges("feeds")),
        ];
        let g = Graph::builder()
            .storage(memory.storage())
            .trees(Trees::parse(trees).unwrap())
            .build();
        let none = [] as [(&str, Value); 0];
        g.add_vertex("h", "hall", none.clone()).await.unwrap();
        g.add_vertex("m", "meter", [("name", Value::from("m"))])
            .await
            .unwrap();
        for i in 0..weights.max(feeds) {
            let t = format!("t{i}");
            g.add_vertex(t.as_str(), "node", none.clone())
                .await
                .unwrap();
            if i < weights {
                g.add_edge("m", "weight", t.as_str(), none.clone())
                    .await
                    .unwrap();
            }
            if i < feeds {
                g.add_edge("m", "feeds", t.as_str(), none.clone())
                    .await
                    .unwrap();
            }
        }
        g
    }

    /// The name m's membership item in `tree` holds, if it has one.
    fn member_name(memory: &Memory, tree: &str, id: &str) -> Option<Value> {
        use crate::memory::Item;
        match memory
            .items()
            .get(&crate::keys::membership_key(&self::tree(tree), &v(id)))
        {
            Some(Item::Membership { properties, .. }) => properties.get("name").cloned(),
            _ => None,
        }
    }

    /// Given two path-indexed trees over shared vertices, m in both
    /// When m's name is updated, then m is detached from site
    /// Then the update rewrites both membership copies; the detach drops site's alone, so org
    /// still finds m with its new name and site no longer does.
    #[tokio::test]
    async fn a_vertex_in_two_path_indexed_trees_keeps_both_memberships_in_step() {
        let memory = Memory::new();
        let g = two_trees(&memory).await;

        g.update_vertex("m", [("name", Some(Value::from("meter m")))])
            .await
            .unwrap();
        assert_eq!(
            member_name(&memory, "org", "m"),
            Some(Value::from("meter m"))
        );
        assert_eq!(
            member_name(&memory, "site", "m"),
            Some(Value::from("meter m"))
        );

        g.remove_edge("m", "in", "h").await.unwrap();
        assert_eq!(member_name(&memory, "site", "m"), None);
        assert_eq!(
            member_name(&memory, "org", "m"),
            Some(Value::from("meter m"))
        );
        assert_eq!(path_in(&g, "site", "m").await, None);
        assert!(path_in(&g, "org", "m").await.is_some());
        let named = g
            .v_unchecked(["r"])
            .descendants("org", "meter")
            .values("name");
        assert_eq!(named.await, Ok(vec![Value::from("meter m")]));
        let site = g.v_unchecked(["h"]).descendants("site", None).ids().await;
        assert_eq!(names(site.unwrap()), ["b"]);
    }

    /// Given the forest in a path tree
    /// Then a step after an index read still finds each vertex's ancestors (the index holds
    /// none: the vertices are read for them), tree steps inside where and repeat bodies read
    /// the indexes too, and children of a tree that is not path-indexed is refused.
    #[tokio::test]
    async fn path_tree_steps_combine_with_other_steps() {
        let g = pathed(1);
        forest(&g).await;

        let above = g
            .v(["r"])
            .descendants("org", None)
            .ancestors("org")
            .ids()
            .await;
        let above = names(above.unwrap()).join("");
        assert_eq!(above, "aaabcrrrrrr");
        let nearest = g.v(["a"]).descendants("org", "unit");
        let nearest = nearest.nearest("org", has_label("node")).ids().await;
        assert_eq!(names(nearest.unwrap()), ["a", "c"]);
        let with_units = g.v(["r", "s", "c"]).where_(descendants("org", "unit"));
        assert_eq!(names(with_units.ids().await.unwrap()), ["c", "r"]);
        let grandchildren = g.v(["r"]).repeat(|b| b.children("org", None)).times(2);
        assert_eq!(names(grandchildren.ids().await.unwrap()), ["c", "d", "f"]);

        let refused = g.v(["r"]).children("other", None).ids().await;
        assert_eq!(refused, Err(GraphError::NotPathIndexed(tree("other"))));
    }

    /// The forest in a path tree with one partition per child of a root, whose index declares
    /// the edge label "weight", over counted memory; sensors m1..m5 outside the tree and x, a
    /// node outside it, each with a weight edge:
    /// a -> m1, c -> m2, e -> m3, f -> m4, r -> m5 (r is a root), x -> m1; and d feeds m1, a label
    /// not declared. Each weight edge carries a share and a split map keyed "electricity#cooling".
    async fn weighted(calls: &Arc<Calls>) -> Graph {
        weighted_over(&Memory::new(), calls).await
    }

    /// [`weighted`] over `memory`, so a test can read its items.
    async fn weighted_over(memory: &Memory, calls: &Arc<Calls>) -> Graph {
        let org = Tree {
            edges: Labels::from(Label::parse("has").unwrap()),
            parent: Parent::Source,
            partition_depth: 1,
            edge_labels: Labels::from(Label::parse("weight").unwrap()),
        };
        let g = Graph::builder()
            .storage(counted(memory, calls))
            .trees(Trees::parse([(tree("org"), org)]).unwrap())
            .build();
        forest(&g).await;
        for id in ["m1", "m2", "m3", "m4", "m5", "x"] {
            g.add_vertex(id, "sensor", [] as [(&str, Value); 0])
                .await
                .unwrap();
        }
        for (i, (source, target)) in [
            ("a", "m1"),
            ("c", "m2"),
            ("e", "m3"),
            ("f", "m4"),
            ("r", "m5"),
            ("x", "m1"),
        ]
        .into_iter()
        .enumerate()
        {
            g.add_edge(source, "weight", target, share(i))
                .await
                .unwrap();
        }
        g.add_edge("d", "feeds", "m1", [] as [(&str, Value); 0])
            .await
            .unwrap();
        calls.take();
        calls.index.swap(0, SeqCst);
        g
    }

    /// The weight edges from `start`'s subtree in org, each with its source's path, sorted.
    async fn weights_below(g: &Graph, start: &str) -> Vec<(String, String, Option<String>)> {
        let found = g.v([start]).subtree_out_e("org", "weight");
        sourced(found.edges_with_paths().await.unwrap())
    }

    /// The degree and org child count stored on `id`.
    async fn counts(g: &Graph, id: &str) -> (u64, u64) {
        let key = crate::keys::vertex_key(&v(id));
        let record = (g.storage.get_vertex)((key, Read::Strong))
            .await
            .unwrap()
            .unwrap();
        (
            record.degree,
            record.trees.get("org").map_or(0, |p| p.children),
        )
    }

    /// Given the weighted forest (r over a over c over e, and d; r over b over f; s over t)
    /// When a moves under t, then the root s moves under f
    /// Then each vertex below keeps its place among its siblings under its new ancestors: a
    /// 1111 under t, c 111111, d 111112, e 11111111; then s 121111 under f, e 12111111111111.
    /// Descendants, children, edges and weight edges follow; r loses a child and an edge, t
    /// gains them; a's degree stays 4; s gains its new edge.
    #[tokio::test]
    async fn a_subtree_moves_with_everything_under_it() {
        let calls = Arc::new(Calls::default());
        let g = weighted(&calls).await;

        g.move_subtree("org", "a", "t", "has").await.unwrap();

        assert_eq!(
            descendants_of(&g, "s", None).await,
            [v("a"), v("c"), v("d"), v("e"), v("t")]
        );
        assert_eq!(descendants_of(&g, "r", None).await, [v("b"), v("f")]);
        for (id, p) in [
            ("a", "1111"),
            ("c", "111111"),
            ("d", "111112"),
            ("e", "11111111"),
        ] {
            assert_eq!(path_of(&g, id).await, p, "{id}");
        }
        let hops = |id| g.v([id]).out("has").ids();
        assert_eq!(names(hops("r").await.unwrap()), ["b"]);
        assert_eq!(names(hops("t").await.unwrap()), ["a"]);
        let above = g.v(["e"]).ancestors("org").ids().await.unwrap();
        assert_eq!(names(above), ["a", "c", "s", "t"]);
        assert_eq!(
            weights_below(&g, "s").await,
            [
                at("a", "m1", "1111"),
                at("c", "m2", "111111"),
                at("e", "m3", "11111111")
            ]
        );
        assert_eq!(weights_below(&g, "r").await, [at("f", "m4", "1211")]);
        assert_eq!(counts(&g, "r").await, (2, 1));
        assert_eq!(counts(&g, "t").await, (2, 1));
        assert_eq!(counts(&g, "a").await, (4, 2));

        g.move_subtree("org", "s", "f", "has").await.unwrap();

        assert_eq!(path_of(&g, "s").await, "121111");
        assert_eq!(path_of(&g, "e").await, "12111111111111");
        let below_f = descendants_of(&g, "f", None).await;
        assert_eq!(below_f, [v("a"), v("c"), v("d"), v("e"), v("s"), v("t")]);
        assert_eq!(counts(&g, "s").await, (2, 1));
        assert_eq!(counts(&g, "f").await, (3, 1));
    }

    /// Given the weighted forest
    /// When c is rewritten at its own place under a, once with a's path given as b's (12)
    /// Then that write is refused as a conflict, and with a's own path (11) it holds.
    #[tokio::test]
    async fn a_moved_child_holds_only_while_its_parent_is_where_it_was_read() {
        use crate::keys::{
            IndexKeys, Indexed, children_partition, children_sort, label_partition, membership_key,
            subtree_partition, vertex_key,
        };
        let calls = Arc::new(Calls::default());
        let g = weighted(&calls).await;
        let read = (g.storage.get_vertex)((vertex_key(&v("c")), Read::Strong));
        let c = read.await.unwrap().unwrap();
        let place = |above: &str| Rehang {
            tree: "org".into(),
            vertex: vertex_key(&v("c")),
            label: "node".into(),
            before: vec!["r".into(), "a".into()],
            before_path: TreePath::parse("1111"),
            ancestors: vec!["r".into(), "a".into()],
            index: Indexed {
                above: TreePath::parse(above),
                keys: IndexKeys {
                    path: TreePath::parse("1111").unwrap(),
                    subtree: subtree_partition(&tree("org"), &v("a")),
                    labels: label_partition(&tree("org"), &v("a"), &Label::parse("node").unwrap()),
                    children: children_partition(&tree("org"), &v("a")),
                    sibling: children_sort(&Label::parse("node").unwrap(), &v("c")),
                },
                revision: c.revision,
                born: c.born.clone(),
                membership: membership_key(&tree("org"), &v("c")),
                properties: c.properties.clone(),
            },
            reindex: None,
            edge: None,
            under: Some(vertex_key(&v("a"))),
        };

        assert_eq!(
            (g.storage.rehang)(place("12")).await,
            Err(StoreError::Conflict)
        );
        assert_eq!((g.storage.rehang)(place("11")).await, Ok(()));
    }

    /// Given the weighted forest
    /// When a is moved under itself, under its grandchild e, by weight (no tree edge), or
    /// under a missing vertex
    /// Then each is refused before any write.
    #[tokio::test]
    async fn a_move_into_its_own_subtree_is_refused() {
        let calls = Arc::new(Calls::default());
        let g = weighted(&calls).await;

        let moved = async |parent, label| g.move_subtree("org", "a", parent, label).await;
        assert_eq!(
            moved("a", "has").await,
            Err(GraphError::TreeLoop(tree("org"), v("a")))
        );
        assert_eq!(
            moved("e", "has").await,
            Err(GraphError::TreeLoop(tree("org"), v("e")))
        );
        let weight = Label::parse("weight").unwrap();
        let not_tree = Err(GraphError::NotTreeEdge(tree("org"), weight));
        assert_eq!(moved("t", "weight").await, not_tree);
        assert_eq!(
            moved("nobody", "has").await,
            Err(GraphError::VertexMissing(v("nobody")))
        );
        assert_eq!(calls.writes.load(SeqCst), 0);
    }

    /// Given the weighted forest, and a store whose second move write fails once
    /// When a moves under t, then the move is called again
    /// Then the first call moves a but stops at c (`MoveIncomplete`), and the second finishes:
    /// every path is as if it had not stopped.
    #[tokio::test]
    async fn a_stopped_move_is_finished_by_calling_it_again() {
        let calls = Arc::new(Calls::default());
        let memory = Memory::new();
        let g = weighted_over(&memory, &calls).await;
        let rehangs = Arc::new(AtomicUsize::new(0));
        let mut storage = memory.storage();
        let (port, seen) = (storage.rehang, rehangs.clone());
        storage.rehang = Box::new(move |w| match seen.fetch_add(1, SeqCst) {
            1 => Box::pin(std::future::ready(Err(StoreError::Other("down".into())))),
            _ => port(w),
        });
        let g = Graph::builder()
            .storage(storage)
            .trees(g.trees.clone())
            .build();

        let stopped = g.move_subtree("org", "a", "t", "has").await;
        let down = Box::new(GraphError::Storage("down".into()));
        assert_eq!(stopped, Err(GraphError::MoveIncomplete(v("a"), down)));
        assert_eq!(path_of(&g, "a").await, "1111");
        assert_eq!(path_of(&g, "c").await, "1111");

        g.move_subtree("org", "a", "t", "has").await.unwrap();
        for (id, p) in [
            ("a", "1111"),
            ("c", "111111"),
            ("d", "111112"),
            ("e", "11111111"),
        ] {
            assert_eq!(path_of(&g, id).await, p, "{id}");
        }
        assert_eq!(
            descendants_of(&g, "s", None).await,
            [v("a"), v("c"), v("d"), v("e"), v("t")]
        );
    }

    /// Given trees org (a has b) and zones (z covers b) that both declare weight edges, and b
    /// weight m added while b is in org only
    /// When b is attached in zones, detached there, and the edge removed
    /// Then each tree's subtree of weight edges holds b weight m (with its share) exactly while
    /// b is placed in that tree, at b's path there (1 in both).
    #[tokio::test]
    async fn two_trees_index_one_edge_label() {
        let declared = |edges: &str| Tree {
            edges: Labels::from(Label::parse(edges).unwrap()),
            parent: Parent::Source,
            partition_depth: 0,
            edge_labels: Labels::from(Label::parse("weight").unwrap()),
        };
        let trees = [
            (tree("org"), declared("has")),
            (tree("zones"), declared("covers")),
        ];
        let g = Graph::builder()
            .storage(Memory::new().storage())
            .trees(Trees::parse(trees).unwrap())
            .build();
        for id in ["a", "b", "z", "m"] {
            g.add_vertex(id, "node", [] as [(&str, Value); 0])
                .await
                .unwrap();
        }
        let none = [] as [(&str, Value); 0];
        g.add_edge("a", "has", "b", none.clone()).await.unwrap();
        g.add_edge("b", "weight", "m", share(1)).await.unwrap();
        let weights = async |start: &str, tree: &str| {
            let found = g.v([start]).subtree_out_e(tree, "weight");
            let found = found.edges_with_paths().await.unwrap();
            let shares = found
                .iter()
                .map(|(e, _)| e.properties.len())
                .collect::<Vec<_>>();
            (sourced(found), shares)
        };
        let placed = (vec![at("b", "m", &path(&[1]))], vec![2]);
        let unplaced = (vec![], vec![]);
        assert_eq!(weights("a", "org").await, placed);
        assert_eq!(weights("z", "zones").await, unplaced);

        g.add_edge("z", "covers", "b", none.clone()).await.unwrap();
        assert_eq!(weights("a", "org").await, placed);
        assert_eq!(weights("z", "zones").await, placed);

        g.remove_edge("z", "covers", "b").await.unwrap();
        assert_eq!(weights("a", "org").await, placed);
        assert_eq!(weights("z", "zones").await, unplaced);

        g.add_edge("z", "covers", "b", none).await.unwrap();
        g.remove_edge("b", "weight", "m").await.unwrap();
        assert_eq!(weights("a", "org").await, unplaced);
        assert_eq!(weights("z", "zones").await, unplaced);
    }

    /// Given org and zones both declaring weight edges, b placed in both with b weight m
    /// When org stops declaring weight, so zones indexes it on the out-edge item, and b's
    /// out-edges are re-indexed
    /// Then zones finds the edge once, at b's path there (1): the in-edge item keeps its old
    /// keys, but zones no longer reads that item.
    #[tokio::test]
    async fn a_tree_reads_only_the_edge_item_it_indexes_now() {
        let declared = |edges: &str, weight: bool| Tree {
            edges: Labels::from(Label::parse(edges).unwrap()),
            parent: Parent::Source,
            partition_depth: 0,
            edge_labels: match weight {
                true => Labels::from(Label::parse("weight").unwrap()),
                false => Labels::none(),
            },
        };
        let memory = Memory::new();
        let handle = |org_weight| {
            let trees = [
                (tree("org"), declared("has", org_weight)),
                (tree("zones"), declared("covers", true)),
            ];
            Graph::builder()
                .storage(memory.storage())
                .trees(Trees::parse(trees).unwrap())
                .build()
        };
        let both = handle(true);
        for id in ["a", "b", "z", "m"] {
            both.add_vertex(id, "node", [] as [(&str, Value); 0])
                .await
                .unwrap();
        }
        let none = [] as [(&str, Value); 0];
        both.add_edge("a", "has", "b", none.clone()).await.unwrap();
        both.add_edge("z", "covers", "b", none).await.unwrap();
        both.add_edge("b", "weight", "m", share(1)).await.unwrap();

        let zones_only = handle(false);
        zones_only.reindex_out_edges("b").await.unwrap();

        let found = zones_only.v(["z"]).subtree_out_e("zones", "weight");
        let found = sourced(found.edges_with_paths().await.unwrap());
        assert_eq!(found, [at("b", "m", &path(&[1]))]);
    }

    /// The properties of the i-th weight edge: share i / 4 and a split map.
    fn share(i: usize) -> [(&'static str, Value); 2] {
        let float = |f: f64| Value::Float(Float::parse(f).unwrap());
        let split = BTreeMap::from([("electricity#cooling".to_owned(), float(0.25))]);
        [
            ("share", float(i as f64 / 4.0)),
            ("split", Value::Map(split)),
        ]
    }

    /// Each edge as (source, target, its source's path), sorted.
    fn sourced(
        found: Vec<(EdgeWithProperties, Option<TreePath>)>,
    ) -> Vec<(String, String, Option<String>)> {
        sorted(
            (found.into_iter())
                .map(|(e, path)| {
                    let (s, t) = (e.edge.source.as_str(), e.edge.target.as_str());
                    (
                        s.to_owned(),
                        t.to_owned(),
                        path.map(|p| p.as_str().to_owned()),
                    )
                })
                .collect(),
        )
    }

    fn at(source: &str, target: &str, path: &str) -> (String, String, Option<String>) {
        (source.to_owned(), target.to_owned(), Some(path.to_owned()))
    }

    /// Given the weighted forest
    /// When the weight edges of a's subtree are read, a heading its partition
    /// Then they are a's, c's and e's, each with its source's path (a 1, c 1 1, e 1 1 1),
    /// for the read of a and one index query; adding a declared edge cost one read of its ends
    /// and the write, an undeclared one the write alone.
    #[tokio::test]
    async fn the_declared_edges_of_a_subtree_are_one_index_query() {
        let calls = Arc::new(Calls::default());
        let g = weighted(&calls).await;
        let spent = || (calls.take(), calls.index.swap(0, SeqCst));

        let found = g
            .v_unchecked(["a"])
            .subtree_out_e("org", "weight")
            .edges_with_paths();
        let found = sourced(found.await.unwrap());
        assert_eq!(
            found,
            [
                at("a", "m1", &path(&[1])),
                at("c", "m2", &path(&[1, 1])),
                at("e", "m3", &path(&[1, 1, 1]))
            ]
        );
        assert_eq!(spent(), ([0, 1, 0, 0, 0, 0, 0], 1));
        g.add_edge("b", "weight", "m5", share(0)).await.unwrap();
        assert_eq!(spent(), ([0, 1, 0, 0, 0, 0, 1], 0));
        g.add_edge("b", "feeds", "m5", [] as [(&str, Value); 0])
            .await
            .unwrap();
        assert_eq!(spent(), ([0, 0, 0, 0, 0, 0, 1], 0));
    }

    /// Given the weighted forest
    /// When the weight edges are read from c, below the partition depth, and from the root r,
    /// above it
    /// Then from c they are c's and e's: the part of a's partition under c's path, beside a
    /// guess of the partition c would head; from r they are a's, c's, e's and f's, not r's own
    /// (a root has no path): the guess, r's children and the partitions of a and b.
    #[tokio::test]
    async fn the_declared_edges_of_a_subtree_are_those_of_its_sources_only() {
        let calls = Arc::new(Calls::default());
        let g = weighted(&calls).await;
        let spent = || (calls.take()[1], calls.index.swap(0, SeqCst));

        let below = g.v_unchecked(["c"]).subtree_out_e("org", "weight");
        let below = sourced(below.edges_with_paths().await.unwrap());
        assert_eq!(
            below,
            [
                at("c", "m2", &path(&[1, 1])),
                at("e", "m3", &path(&[1, 1, 1]))
            ]
        );
        assert_eq!(spent(), (1, 2));
        let all = g.v_unchecked(["r"]).subtree_out_e("org", "weight");
        let all = sourced(all.edges_with_paths().await.unwrap());
        let expected = [
            at("a", "m1", &path(&[1])),
            at("c", "m2", &path(&[1, 1])),
            at("e", "m3", &path(&[1, 1, 1])),
            at("f", "m4", &path(&[2, 1])),
        ];
        assert_eq!(all, expected);
        assert_eq!(spent(), (1, 4));
    }

    /// Given the weighted forest
    /// Then x, outside the tree, finds no weight edge by subtree though out_e finds its edge; the
    /// label "feeds" is refused as not declared, and a tree not indexed by path as such; the
    /// edges come with their properties, the split map included, and the step goes on to the
    /// targets.
    #[tokio::test]
    async fn only_declared_edges_from_sources_in_the_tree_are_indexed() {
        let calls = Arc::new(Calls::default());
        let g = weighted(&calls).await;

        let outside = g
            .v_unchecked(["x"])
            .subtree_out_e("org", "weight")
            .edges()
            .await;
        assert_eq!(outside, Ok(Vec::new()));
        let direct = g.v(["x"]).out_e("weight").edges().await.unwrap();
        assert_eq!(direct.len(), 1);
        let feeds = g
            .v_unchecked(["a"])
            .subtree_out_e("org", "feeds")
            .edges()
            .await;
        assert_eq!(
            feeds,
            Err(GraphError::NotEdgeIndexed(Label::parse("feeds").unwrap()))
        );
        let other = g
            .v_unchecked(["a"])
            .subtree_out_e("other", "weight")
            .edges()
            .await;
        assert_eq!(other, Err(GraphError::NotPathIndexed(tree("other"))));

        let found = g
            .v_unchecked(["c"])
            .subtree_out_e("org", "weight")
            .edges()
            .await
            .unwrap();
        let of_c = found.iter().find(|e| e.edge.source == v("c")).unwrap();
        let expected: Properties = keyed(share(1)).unwrap();
        assert_eq!(of_c.properties, expected);
        let targets = g
            .v_unchecked(["c"])
            .subtree_out_e("org", "weight")
            .in_v()
            .ids()
            .await;
        assert_eq!(names(targets.unwrap()), ["m2", "m3"]);
    }

    /// Given the weighted forest
    /// When c (below the partition depth) and the root r start with v, which reads their places
    /// Then no partition is guessed: c's descendants (e) and its weight edges (c's, e's) are one
    /// index query each; r's weight edges are r's children and the partitions of a and b, with
    /// no query of r's own partition.
    #[tokio::test]
    async fn a_start_read_first_needs_no_guessed_partition() {
        let calls = Arc::new(Calls::default());
        let g = weighted(&calls).await;
        let queries = || calls.index.swap(0, SeqCst);

        let below = g.v(["c"]).descendants("org", None).ids().await;
        assert_eq!(names(below.unwrap()), ["e"]);
        assert_eq!(queries(), 1);
        let from_c = g.v(["c"]).subtree_out_e("org", "weight").edges_with_paths();
        let from_c = sourced(from_c.await.unwrap());
        let expected = [
            at("c", "m2", &path(&[1, 1])),
            at("e", "m3", &path(&[1, 1, 1])),
        ];
        assert_eq!(from_c, expected);
        assert_eq!(queries(), 1);
        let from_r = g.v(["r"]).subtree_out_e("org", "weight").edges().await;
        assert_eq!(from_r.unwrap().len(), 4);
        assert_eq!(queries(), 3);
    }

    /// Given the weighted forest
    /// When c's weight edge is removed and its share updated on e's
    /// Then a's subtree has a's and e's weight edges, e's with the new share.
    #[tokio::test]
    async fn a_removed_edge_leaves_the_index_and_an_updated_one_stays() {
        let calls = Arc::new(Calls::default());
        let g = weighted(&calls).await;
        g.remove_edge("c", "weight", "m2").await.unwrap();
        g.update_edge("e", "weight", "m3", [("share", Some(Value::Int(7)))])
            .await
            .unwrap();

        let found = g
            .v_unchecked(["a"])
            .subtree_out_e("org", "weight")
            .edges_with_paths();
        let found = found.await.unwrap();
        let of_e = found.iter().find(|(e, _)| e.edge.source == v("e")).unwrap();
        assert_eq!(of_e.0.properties.get(&key("share")), Some(&Value::Int(7)));
        assert_eq!(
            sourced(found),
            [at("a", "m1", &path(&[1])), at("e", "m3", &path(&[1, 1, 1]))]
        );
    }

    /// Given a weight edge from b computed from a read of b before b was attached under r
    /// When it is written after the attach
    /// Then it conflicts and writes nothing, and read again it is indexed under b's path.
    #[tokio::test]
    async fn an_indexed_edge_whose_source_moved_since_the_read_conflicts() {
        let calls = Arc::new(Calls::default());
        let g = weighted(&calls).await;
        g.add_vertex("y", "node", [] as [(&str, Value); 0])
            .await
            .unwrap();
        let keys = vec![
            crate::keys::vertex_key(&v("y")),
            crate::keys::vertex_key(&v("m1")),
        ];
        let stale = (g.storage.get_vertices)((keys, Read::Strong))
            .await
            .unwrap();
        g.add_edge("r", "has", "y", [] as [(&str, Value); 0])
            .await
            .unwrap();

        let edge = edge("y", "weight", "m1").unwrap();
        let late = logic::add_edge_indexed(
            &edge,
            &Properties::new(),
            &g.trees,
            |_| std::future::ready(Ok(stale)),
            |k| (g.storage.query_edges)((k, Read::Strong)),
            |w| (g.storage.put_edge)(w),
            |w| (g.storage.reindex_edges)(w),
            |k| (g.storage.next_ordinal)(k),
        )
        .await;
        assert_eq!(late, Err(GraphError::Conflict));
        assert_eq!(g.v(["y"]).out_e("weight").count().await, Ok(0));
        g.add_edge("y", "weight", "m1", [] as [(&str, Value); 0])
            .await
            .unwrap();
        let found = g
            .v_unchecked(["y"])
            .subtree_out_e("org", "weight")
            .edges_with_paths();
        assert_eq!(sourced(found.await.unwrap()), [at("y", "m1", &path(&[3]))]);
    }

    /// Given the weighted forest, x outside the tree with a weight edge to m1
    /// When x is attached under a, then detached, then attached under b
    /// Then attached under a its edge is found from a with x's path 1 3 (a's third child), the
    /// attach costing the read of both ends, one strong query of x's weight edges, a's count and
    /// the write; detached it is found from neither, though x still has it; under b it is found
    /// from b with path 2 2 (beside f at 2 1), and no longer from a.
    #[tokio::test]
    async fn the_declared_edges_of_a_source_follow_its_attach_and_detach() {
        let calls = Arc::new(Calls::default());
        let g = weighted(&calls).await;
        let from = async |id: &str| {
            let found = g.v_unchecked([id]).subtree_out_e("org", "weight");
            sourced(found.edges_with_paths().await.unwrap())
        };

        g.add_edge("a", "has", "x", [] as [(&str, Value); 0])
            .await
            .unwrap();
        assert_eq!(calls.take(), [1, 1, 0, 0, 0, 0, 2]);
        let under_a = [
            at("a", "m1", &path(&[1])),
            at("c", "m2", &path(&[1, 1])),
            at("e", "m3", &path(&[1, 1, 1])),
            at("x", "m1", &path(&[1, 3])),
        ];
        assert_eq!(from("a").await, under_a);
        g.remove_edge("a", "has", "x").await.unwrap();
        assert_eq!(from("a").await, under_a[..3]);
        assert_eq!(from("x").await, []);
        assert_eq!(g.v(["x"]).out_e("weight").count().await, Ok(1));
        g.add_edge("b", "has", "x", [] as [(&str, Value); 0])
            .await
            .unwrap();
        assert_eq!(
            from("b").await,
            [at("f", "m4", &path(&[2, 1])), at("x", "m1", &path(&[2, 2]))]
        );
        assert_eq!(from("a").await, under_a[..3]);
    }

    /// Given the weighted forest
    /// When y, a node with no edge, is attached under a
    /// Then the attach reads both ends, takes a's count and writes, with no edge query.
    #[tokio::test]
    async fn attaching_a_vertex_without_edges_queries_none() {
        let calls = Arc::new(Calls::default());
        let g = weighted(&calls).await;
        g.add_vertex("y", "node", [] as [(&str, Value); 0])
            .await
            .unwrap();
        calls.take();

        g.add_edge("a", "has", "y", [] as [(&str, Value); 0])
            .await
            .unwrap();
        assert_eq!(calls.take(), [0, 1, 0, 0, 0, 0, 2]);
    }

    /// Given an attach of x under a computed from a read of x
    /// When x gains a second weight edge after that read
    /// Then the attach conflicts and writes nothing: x's degree is not as read.
    #[tokio::test]
    async fn an_attach_whose_child_gained_an_edge_since_the_read_conflicts() {
        let calls = Arc::new(Calls::default());
        let memory = Memory::new();
        let g = weighted_over(&memory, &calls).await;
        let keys = vec![
            crate::keys::vertex_key(&v("a")),
            crate::keys::vertex_key(&v("x")),
        ];
        let stale = (g.storage.get_vertices)((keys, Read::Strong))
            .await
            .unwrap();
        g.add_edge("x", "weight", "m2", [] as [(&str, Value); 0])
            .await
            .unwrap();

        let late = logic::add_edge_indexed(
            &edge("a", "has", "x").unwrap(),
            &Properties::new(),
            &g.trees,
            |_| std::future::ready(Ok(stale)),
            |k| (g.storage.query_edges)((k, Read::Strong)),
            |w| (g.storage.put_edge)(w),
            |w| (g.storage.reindex_edges)(w),
            |k| (g.storage.next_ordinal)(k),
        )
        .await;
        assert_eq!(late, Err(GraphError::Conflict));
        assert_eq!(position(&memory, "x").await, None);
    }

    /// Adds z, a node outside the tree, with weight edges to the sensors n0..n<count>.
    async fn fanned(g: &Graph, count: usize) {
        let none = [] as [(&str, Value); 0];
        g.add_vertex("z", "node", none.clone()).await.unwrap();
        for i in 0..count {
            let sensor = format!("n{i}");
            g.add_vertex(sensor.as_str(), "sensor", none.clone())
                .await
                .unwrap();
            g.add_edge("z", "weight", sensor, none.clone())
                .await
                .unwrap();
        }
    }

    /// The weight edges found from `id`'s subtree, as (source, target, path), sorted.
    async fn weights_from(g: &Graph, id: &str) -> Vec<(String, String, Option<String>)> {
        let found = g.v_unchecked([id]).subtree_out_e("org", "weight");
        sourced(found.edges_with_paths().await.unwrap())
    }

    /// z's weight edges to n0..n<count>, each at `path`, sorted.
    fn fanned_at(count: usize, path: &str) -> Vec<(String, String, Option<String>)> {
        sorted(
            (0..count)
                .map(|i| at("z", &format!("n{i}"), path))
                .collect(),
        )
    }

    /// Given z, outside the tree, with weight edges to 250 sensors
    /// When z is attached under a, then detached
    /// Then attached, all 250 edges are found from z at z's path 1 3 (a's third child) and from
    /// a beside a's, c's and e's; the attach read both ends, queried z's weight edges once, took
    /// a's count and wrote once with 95 edges, then re-indexed the other 155 in writes of 99 and 56.
    /// Detached, none is found from a or z, for the same calls; z keeps its 250 edges.
    #[tokio::test]
    async fn a_vertex_with_250_declared_edges_attaches_and_detaches() {
        let calls = Arc::new(Calls::default());
        let g = weighted(&calls).await;
        fanned(&g, 250).await;
        let spent = || (calls.take(), calls.reindexed());
        spent();
        let none = [] as [(&str, Value); 0];
        let own = [
            at("a", "m1", &path(&[1])),
            at("c", "m2", &path(&[1, 1])),
            at("e", "m3", &path(&[1, 1, 1])),
        ];

        g.add_edge("a", "has", "z", none.clone()).await.unwrap();
        assert_eq!(spent(), ([1, 1, 0, 0, 0, 0, 2], vec![99, 56]));
        assert_eq!(weights_from(&g, "z").await, fanned_at(250, &path(&[1, 3])));
        let mut under_a = fanned_at(250, &path(&[1, 3]));
        under_a.extend(own.clone());
        assert_eq!(weights_from(&g, "a").await, sorted(under_a));
        spent();
        g.remove_edge("a", "has", "z").await.unwrap();
        assert_eq!(spent(), ([1, 1, 0, 0, 0, 0, 1], vec![99, 56]));
        assert_eq!(weights_from(&g, "a").await, own);
        assert_eq!(weights_from(&g, "z").await, []);
        assert_eq!(g.v(["z"]).out_e("weight").count().await, Ok(250));
    }

    /// Given z with weight edges to 95 sensors, and in another graph to 96
    /// When z is attached under a in each, then detached
    /// Then with 95 every edge goes in the attach's and the detach's transaction (beside its 5
    /// operations) and no re-index write follows; with 96 one follows each, holding the last edge.
    #[tokio::test]
    async fn the_edges_beyond_95_follow_the_transaction() {
        for (count, follow) in [(95, vec![]), (96, vec![1])] {
            let calls = Arc::new(Calls::default());
            let g = weighted(&calls).await;
            fanned(&g, count).await;
            calls.reindexed();
            let none = [] as [(&str, Value); 0];

            g.add_edge("a", "has", "z", none.clone()).await.unwrap();
            assert_eq!(calls.reindexed(), follow);
            assert_eq!(
                weights_from(&g, "z").await,
                fanned_at(count, &path(&[1, 3]))
            );
            g.remove_edge("a", "has", "z").await.unwrap();
            assert_eq!(calls.reindexed(), follow);
            assert_eq!(weights_from(&g, "z").await, []);
        }
    }

    /// Given z with weight edges to 250 sensors, attached under a by a write whose follow-ups
    /// start only after another writer detached z again
    /// When the follow-ups run
    /// Then the attach succeeds, its first follow-up is refused (z moved) and the rest skipped,
    /// so none of z's edges is left at the attach's path 1 3: the detach's own re-index writes
    /// of 99 and 56 edges, then the attach's refused one of 99.
    #[tokio::test]
    async fn a_follow_up_does_not_overwrite_a_source_moved_again() {
        let calls = Arc::new(Calls::default());
        let memory = Memory::new();
        let g = weighted_over(&memory, &calls).await;
        fanned(&g, 250).await;
        calls.reindexed();
        let first = std::sync::atomic::AtomicBool::new(true);
        let reindex = |w| async {
            if first.swap(false, SeqCst) {
                g.remove_edge("a", "has", "z").await.unwrap();
            }
            (g.storage.reindex_edges)(w).await
        };

        let attached = logic::add_edge_indexed(
            &edge("a", "has", "z").unwrap(),
            &Properties::new(),
            &g.trees,
            |k| (g.storage.get_vertices)((k, Read::Strong)),
            |k| (g.storage.query_edges)((k, Read::Strong)),
            |w| (g.storage.put_edge)(w),
            reindex,
            |k| (g.storage.next_ordinal)(k),
        )
        .await;
        assert_eq!(attached, Ok(()));
        assert_eq!(calls.reindexed(), [99, 56, 99]);
        assert_eq!(position(&memory, "z").await, None);
        let own = [
            at("a", "m1", &path(&[1])),
            at("c", "m2", &path(&[1, 1])),
            at("e", "m3", &path(&[1, 1, 1])),
        ];
        assert_eq!(weights_from(&g, "a").await, own);
    }

    /// Given z with weight edges to 250 sensors, attached under a by a write whose first
    /// follow-up first lets another writer remove the first edge it carries
    /// When the follow-ups run
    /// Then the attach succeeds: the chunk of 99 refused for the missing edge is written again
    /// with 98, then the last 56; as an edge went, z's edges are queried and all 249 written
    /// again (99, 99, 51), and found from z at 1 3.
    #[tokio::test]
    async fn an_edge_removed_before_its_follow_up_does_not_fail_the_attach() {
        let calls = Arc::new(Calls::default());
        let g = weighted(&calls).await;
        fanned(&g, 250).await;
        calls.reindexed();
        let gone = std::sync::Mutex::new(None);
        let reindex = |w: crate::keys::EdgeReindex| async {
            let first = gone.lock().unwrap().is_none();
            if first {
                let key = &w.edges[0].0;
                let target = key.sk.rsplit('#').next().unwrap().to_owned();
                g.remove_edge("z", "weight", target.as_str()).await.unwrap();
                *gone.lock().unwrap() = Some(target);
            }
            (g.storage.reindex_edges)(w).await
        };

        let attached = logic::add_edge_indexed(
            &edge("a", "has", "z").unwrap(),
            &Properties::new(),
            &g.trees,
            |k| (g.storage.get_vertices)((k, Read::Strong)),
            |k| (g.storage.query_edges)((k, Read::Strong)),
            |w| (g.storage.put_edge)(w),
            reindex,
            |k| (g.storage.next_ordinal)(k),
        )
        .await;
        assert_eq!(attached, Ok(()));
        assert_eq!(calls.reindexed(), [99, 98, 56, 99, 99, 51]);
        let gone = gone.lock().unwrap().clone().unwrap();
        let expected: Vec<_> = (fanned_at(250, &path(&[1, 3])).into_iter())
            .filter(|(_, target, _)| *target != gone)
            .collect();
        assert_eq!(expected.len(), 249);
        assert_eq!(weights_from(&g, "z").await, expected);
    }

    /// Given z with weight edges to 250 sensors and n250, a sensor without one, and an attach of
    /// z under a computed from reads of z and its edges
    /// When, after those reads, z's last edge in sort order is removed and one to n250 added, so
    /// z's degree is as read
    /// Then the attach succeeds; its follow-ups find the removed edge gone (99, 56 refused, 55),
    /// so they query z's edges again and write all 250 (99, 99, 52): n250's edge is found from z
    /// at 1 3 with the other 249, the removed one not.
    #[tokio::test]
    async fn an_edge_swapped_in_before_the_attach_commits_is_re_indexed() {
        let calls = Arc::new(Calls::default());
        let g = weighted(&calls).await;
        fanned(&g, 250).await;
        let none = [] as [(&str, Value); 0];
        g.add_vertex("n250", "sensor", none.clone()).await.unwrap();
        calls.reindexed();
        let gone = std::sync::Mutex::new(None);
        let query = |k| async {
            let found = (g.storage.query_edges)((k, Read::Strong)).await;
            if gone.lock().unwrap().is_none() {
                let last = found.as_ref().unwrap().last().unwrap();
                let target = last.key.sk.rsplit('#').next().unwrap().to_owned();
                g.remove_edge("z", "weight", target.as_str()).await.unwrap();
                g.add_edge("z", "weight", "n250", none.clone())
                    .await
                    .unwrap();
                *gone.lock().unwrap() = Some(target);
            }
            found
        };

        let attached = logic::add_edge_indexed(
            &edge("a", "has", "z").unwrap(),
            &Properties::new(),
            &g.trees,
            |k| (g.storage.get_vertices)((k, Read::Strong)),
            query,
            |w| (g.storage.put_edge)(w),
            |w| (g.storage.reindex_edges)(w),
            |k| (g.storage.next_ordinal)(k),
        )
        .await;
        assert_eq!(attached, Ok(()));
        assert_eq!(calls.reindexed(), [99, 56, 55, 99, 99, 52]);
        let gone = gone.lock().unwrap().clone().unwrap();
        let mut expected: Vec<_> = (fanned_at(250, &path(&[1, 3])).into_iter())
            .filter(|(_, target, _)| *target != gone)
            .collect();
        expected.push(at("z", "n250", &path(&[1, 3])));
        assert_eq!(weights_from(&g, "z").await, sorted(expected));
    }

    /// Given z with weight edges to 250 sensors, attached under a while the first re-index
    /// write after the attach is cancelled by a concurrent transaction
    /// When the follow-ups run
    /// Then that chunk is sent again and the attach succeeds: writes of 99 and 56 reach storage,
    /// and all 250 edges are found from z at 1 3.
    #[tokio::test]
    async fn a_follow_up_cancelled_by_a_concurrent_transaction_is_sent_again() {
        let calls = Arc::new(Calls::default());
        let g = weighted(&calls).await;
        fanned(&g, 250).await;
        calls.reindexed();
        let first = std::sync::atomic::AtomicBool::new(true);
        let reindex = |w| async {
            match first.swap(false, SeqCst) {
                true => Err(StoreError::Conflict),
                false => (g.storage.reindex_edges)(w).await,
            }
        };

        let attached = logic::add_edge_indexed(
            &edge("a", "has", "z").unwrap(),
            &Properties::new(),
            &g.trees,
            |k| (g.storage.get_vertices)((k, Read::Strong)),
            |k| (g.storage.query_edges)((k, Read::Strong)),
            |w| (g.storage.put_edge)(w),
            reindex,
            |k| (g.storage.next_ordinal)(k),
        )
        .await;
        assert_eq!(attached, Ok(()));
        assert_eq!(calls.reindexed(), [99, 56]);
        assert_eq!(weights_from(&g, "z").await, fanned_at(250, &path(&[1, 3])));
    }

    /// Given z with weight edges to 250 sensors, attached under a while the first re-index
    /// write after the attach is throttled
    /// When the attach returns, and z's out-edges are re-indexed
    /// Then the attach is done but reported as ReindexIncomplete(z, Throttled), with the 95
    /// edges of its transaction at 1 3 and the rest not; the re-index then writes all 250 in
    /// writes of 99, 99 and 52, and all are found.
    #[tokio::test]
    async fn a_failed_follow_up_is_reported_and_repaired_by_a_reindex() {
        let calls = Arc::new(Calls::default());
        let g = weighted(&calls).await;
        fanned(&g, 250).await;

        let attached = logic::add_edge_indexed(
            &edge("a", "has", "z").unwrap(),
            &Properties::new(),
            &g.trees,
            |k| (g.storage.get_vertices)((k, Read::Strong)),
            |k| (g.storage.query_edges)((k, Read::Strong)),
            |w| (g.storage.put_edge)(w),
            |_| std::future::ready(Err(StoreError::Throttled)),
            |k| (g.storage.next_ordinal)(k),
        )
        .await;
        assert_eq!(
            attached,
            Err(GraphError::ReindexIncomplete(
                v("z"),
                Box::new(GraphError::Throttled)
            ))
        );
        assert_eq!(path_of(&g, "z").await, path(&[1, 3]));
        assert_eq!(weights_from(&g, "z").await.len(), 95);
        calls.reindexed();
        g.reindex_out_edges("z").await.unwrap();
        assert_eq!(calls.reindexed(), [99, 99, 52]);
        assert_eq!(weights_from(&g, "z").await, fanned_at(250, &path(&[1, 3])));
    }

    /// Given a tree "part" whose edges "in" point from child to parent, path-indexed with "in"
    /// declared as an edge label
    /// When x is attached in p, then detached
    /// Then attached, the tree edge itself, an out-edge of the child, carries x's new path 1;
    /// detached, the edge goes and nothing is indexed.
    #[tokio::test]
    async fn a_tree_edge_from_its_child_is_indexed_with_the_new_path() {
        let part = Tree {
            edges: Labels::from(Label::parse("in").unwrap()),
            parent: Parent::Target,
            partition_depth: 0,
            edge_labels: Labels::from(Label::parse("in").unwrap()),
        };
        let g = Graph::builder()
            .storage(Memory::new().storage())
            .trees(Trees::parse([(tree("part"), part)]).unwrap())
            .build();
        let none = [] as [(&str, Value); 0];
        for id in ["p", "x"] {
            g.add_vertex(id, "node", none.clone()).await.unwrap();
        }

        g.add_edge("x", "in", "p", none.clone()).await.unwrap();
        let found = g
            .v_unchecked(["p"])
            .subtree_out_e("part", "in")
            .edges_with_paths();
        assert_eq!(sourced(found.await.unwrap()), [at("x", "p", &path(&[1]))]);
        g.remove_edge("x", "in", "p").await.unwrap();
        let found = g
            .v_unchecked(["p"])
            .subtree_out_e("part", "in")
            .count()
            .await;
        assert_eq!(found, Ok(0));
    }

    /// Given x in p, added before the tree "part" was declared, so x is not attached
    /// When the same edge is added again with "part" declared, path-indexed with "in" as an
    /// edge label
    /// Then it is refused as existing and nothing is indexed.
    #[tokio::test]
    async fn re_adding_a_declared_edge_added_before_its_tree_is_refused() {
        let part = Tree {
            edges: Labels::from(Label::parse("in").unwrap()),
            parent: Parent::Target,
            partition_depth: 0,
            edge_labels: Labels::from(Label::parse("in").unwrap()),
        };
        let memory = Memory::new();
        let before = Graph::builder().storage(memory.storage()).build();
        let g = Graph::builder()
            .storage(memory.storage())
            .trees(Trees::parse([(tree("part"), part)]).unwrap())
            .build();
        let none = [] as [(&str, Value); 0];
        for id in ["p", "x"] {
            g.add_vertex(id, "node", none.clone()).await.unwrap();
        }
        before.add_edge("x", "in", "p", none.clone()).await.unwrap();

        let again = g.add_edge("x", "in", "p", none.clone()).await;

        let x_in_p = Edge {
            source: VertexId::parse("x").unwrap(),
            label: Label::parse("in").unwrap(),
            target: VertexId::parse("p").unwrap(),
        };
        assert_eq!(again, Err(GraphError::EdgeExists(x_in_p)));
        let found = g.v_unchecked(["p"]).subtree_out_e("part", "in").count();
        assert_eq!(found.await, Ok(0));
    }

    /// Given an attach of x under a, and later its detach, each computed from reads of x and of
    /// its weight edges
    /// When one weight edge of x is swapped for another after the read, so its degree is as read
    /// Then each conflicts and writes nothing: an edge it would re-index is gone.
    #[tokio::test]
    async fn an_attach_or_detach_whose_child_swapped_an_edge_since_the_read_conflicts() {
        let calls = Arc::new(Calls::default());
        let memory = Memory::new();
        let g = weighted_over(&memory, &calls).await;
        let none = [] as [(&str, Value); 0];
        let stale = async |ids: &[&str]| {
            let keys = ids
                .iter()
                .map(|id| crate::keys::vertex_key(&v(id)))
                .collect();
            let read = (g.storage.get_vertices)((keys, Read::Strong))
                .await
                .unwrap();
            let prefix = crate::keys::edge_prefix(crate::domain::Direction::Out, &v("x"), None);
            let edges = (g.storage.query_edges)((prefix, Read::Strong))
                .await
                .unwrap();
            (read, edges)
        };
        let has = edge("a", "has", "x").unwrap();

        let (read, edges) = stale(&["a", "x"]).await;
        g.remove_edge("x", "weight", "m1").await.unwrap();
        g.add_edge("x", "weight", "m2", none.clone()).await.unwrap();
        let late = logic::add_edge_indexed(
            &has,
            &Properties::new(),
            &g.trees,
            |_| std::future::ready(Ok(read)),
            |_| std::future::ready(Ok(edges.clone())),
            |w| (g.storage.put_edge)(w),
            |w| (g.storage.reindex_edges)(w),
            |k| (g.storage.next_ordinal)(k),
        )
        .await;
        assert_eq!(late, Err(GraphError::Conflict));
        assert_eq!(position(&memory, "x").await, None);

        g.add_edge("a", "has", "x", none.clone()).await.unwrap();
        let (read, edges) = stale(&["x"]).await;
        g.remove_edge("x", "weight", "m2").await.unwrap();
        g.add_edge("x", "weight", "m3", none.clone()).await.unwrap();
        let late = logic::remove_edge_indexed(
            &has,
            &g.trees,
            |_| std::future::ready(Ok(read)),
            |_| std::future::ready(Ok(edges.clone())),
            |w| (g.storage.delete_edge)(w),
            |w| (g.storage.reindex_edges)(w),
        )
        .await;
        assert_eq!(late, Err(GraphError::Conflict));
        assert_eq!(path_of(&g, "x").await, path(&[1, 4]));
    }

    /// Given the weighted forest, a at path 1 heading its partition with a weight edge to m1
    /// When the edge re-index port is given a's edge with a's keys as they are not (none), then
    /// with an edge to m9 that does not exist, then right, removing the edge's keys, then
    /// setting them to E#a#weight and 1 again
    /// Then the first is Moved and the second Missing(a -> m9), each writing nothing; the third
    /// takes a's edge out of a's subtree, the fourth puts it back.
    #[tokio::test]
    async fn the_edge_reindex_port_writes_only_for_an_unmoved_source_and_existing_edges() {
        use crate::keys::{EdgeIndexKeys, EdgeReindex, edge_key};
        let calls = Arc::new(Calls::default());
        let memory = Memory::new();
        let g = weighted_over(&memory, &calls).await;
        let from_a = async || {
            let found = g.v_unchecked(["a"]).subtree_out_e("org", "weight");
            sourced(found.edges_with_paths().await.unwrap())
        };
        let all = [
            at("a", "m1", &path(&[1])),
            at("c", "m2", &path(&[1, 1])),
            at("e", "m3", &path(&[1, 1, 1])),
        ];
        let keys = position(&memory, "a").await;
        let out = |target: &str| {
            edge_key(
                crate::domain::Direction::Out,
                &edge("a", "weight", target).unwrap(),
            )
        };
        let write = |keys, edges| EdgeReindex {
            source: crate::keys::vertex_key(&v("a")),
            tree: "org".into(),
            keys,
            ancestors: vec!["r".into()],
            edges,
        };

        let moved = (g.storage.reindex_edges)(write(None, vec![(out("m1"), None)])).await;
        assert_eq!(moved, Err(StoreError::Moved));
        let both = vec![(out("m1"), None), (out("m9"), None)];
        let missing = (g.storage.reindex_edges)(write(keys.clone(), both)).await;
        assert_eq!(missing, Err(StoreError::Missing(out("m9"))));
        assert_eq!(from_a().await, all);
        let removed = (g.storage.reindex_edges)(write(keys.clone(), vec![(out("m1"), None)]));
        assert_eq!(removed.await, Ok(()));
        assert_eq!(from_a().await, all[1..]);
        let set = EdgeIndexKeys {
            labels: "E#org#a#weight".to_owned(),
            path: TreePath::parse(&path(&[1])).unwrap(),
        };
        let back = (g.storage.reindex_edges)(write(keys, vec![(out("m1"), Some(set))]));
        assert_eq!(back.await, Ok(()));
        assert_eq!(from_a().await, all);
    }

    /// Given the weighted forest with a's weight edge stripped of its index keys (stale), and y
    /// a node without edges
    /// When a's, x's (outside the tree) and y's declared out-edges are re-indexed, and those of
    /// a vertex that does not exist
    /// Then a's subtree has a's edge again at 0, for a read of a, one edge query and one
    /// re-index write; x's edge stays out of the index, for the same; y costs the read alone; the
    /// missing vertex is VertexMissing.
    #[tokio::test]
    async fn reindexing_out_edges_repairs_stale_index_keys() {
        use crate::keys::{EdgeReindex, edge_key};
        let calls = Arc::new(Calls::default());
        let memory = Memory::new();
        let g = weighted_over(&memory, &calls).await;
        let spent = || (calls.take(), calls.reindexed());
        let from = async |id: &str| {
            let found = g.v_unchecked([id]).subtree_out_e("org", "weight");
            sourced(found.edges_with_paths().await.unwrap())
        };
        let out = edge_key(
            crate::domain::Direction::Out,
            &edge("a", "weight", "m1").unwrap(),
        );
        let strip = EdgeReindex {
            source: crate::keys::vertex_key(&v("a")),
            tree: "org".into(),
            keys: position(&memory, "a").await,
            ancestors: vec!["r".into()],
            edges: vec![(out, None)],
        };
        (g.storage.reindex_edges)(strip).await.unwrap();
        g.add_vertex("y", "node", [] as [(&str, Value); 0])
            .await
            .unwrap();
        let all = [
            at("a", "m1", &path(&[1])),
            at("c", "m2", &path(&[1, 1])),
            at("e", "m3", &path(&[1, 1, 1])),
        ];
        assert_eq!(from("a").await, all[1..]);
        spent();

        assert_eq!(g.reindex_out_edges("a").await, Ok(()));
        assert_eq!(spent(), ([1, 0, 0, 0, 0, 1, 0], vec![1]));
        assert_eq!(from("a").await, all);
        spent();
        assert_eq!(g.reindex_out_edges("x").await, Ok(()));
        assert_eq!(spent(), ([1, 0, 0, 0, 0, 1, 0], vec![1]));
        assert_eq!(from("x").await, []);
        spent();
        assert_eq!(g.reindex_out_edges("y").await, Ok(()));
        assert_eq!(spent(), ([0, 0, 0, 0, 0, 1, 0], vec![]));
        let missing = g.reindex_out_edges("nobody").await;
        assert_eq!(missing, Err(GraphError::VertexMissing(v("nobody"))));
    }

    /// Given a re-index of x's out-edges computed from a read of x outside the tree
    /// When x is attached under a after that read
    /// Then the re-index conflicts and leaves x's edge with the keys the attach gave it (0 7).
    #[tokio::test]
    async fn a_reindex_of_a_vertex_moved_since_the_read_conflicts() {
        let calls = Arc::new(Calls::default());
        let g = weighted(&calls).await;
        let key = crate::keys::vertex_key(&v("x"));
        let stale = (g.storage.get_vertex)((key, Read::Strong)).await.unwrap();
        g.add_edge("a", "has", "x", [] as [(&str, Value); 0])
            .await
            .unwrap();

        let late = logic::reindex_out_edges(
            &v("x"),
            &tree("org"),
            &g.trees,
            |_| std::future::ready(Ok(stale)),
            |k| (g.storage.query_edges)((k, Read::Strong)),
            |w| (g.storage.reindex_edges)(w),
        )
        .await;
        assert_eq!(late, Err(GraphError::Conflict));
        let found = g.v_unchecked(["x"]).subtree_out_e("org", "weight");
        let found = sourced(found.edges_with_paths().await.unwrap());
        assert_eq!(found, [at("x", "m1", &path(&[1, 3]))]);
    }

    /// Given the weighted forest and c (under r and a, at 1 1) read as if under s and t at
    /// the same path, as a path repeats across roots
    /// When a weight edge c -> m3 is added, and c's out-edges re-indexed, from that read
    /// Then both conflict, writing nothing: the ancestors as read no longer hold.
    #[tokio::test]
    async fn a_write_from_a_read_at_the_same_path_under_other_ancestors_conflicts() {
        let calls = Arc::new(Calls::default());
        let g = weighted(&calls).await;
        let key = crate::keys::vertex_key(&v("c"));
        let mut stale = (g.storage.get_vertex)((key.clone(), Read::Strong))
            .await
            .unwrap()
            .unwrap();
        let place = stale.trees.get_mut("org").unwrap();
        place.ancestors = vec!["s".into(), "t".into()];

        let read = vec![(key, stale.clone())];
        let added = logic::add_edge_indexed(
            &edge("c", "weight", "m3").unwrap(),
            &Properties::new(),
            &g.trees,
            |_| std::future::ready(Ok(read)),
            |k| (g.storage.query_edges)((k, Read::Strong)),
            |w| (g.storage.put_edge)(w),
            |w| (g.storage.reindex_edges)(w),
            |k| (g.storage.next_ordinal)(k),
        )
        .await;
        assert_eq!(added, Err(GraphError::Conflict));
        let reindexed = logic::reindex_out_edges(
            &v("c"),
            &tree("org"),
            &g.trees,
            |_| std::future::ready(Ok(Some(stale))),
            |k| (g.storage.query_edges)((k, Read::Strong)),
            |w| (g.storage.reindex_edges)(w),
        )
        .await;
        assert_eq!(reindexed, Err(GraphError::Conflict));
        let found = g.v_unchecked(["a"]).subtree_out_e("org", "weight");
        let found = sourced(found.edges_with_paths().await.unwrap());
        let wanted = [
            at("a", "m1", &path(&[1])),
            at("c", "m2", &path(&[1, 1])),
            at("e", "m3", &path(&[1, 1, 1])),
        ];
        assert_eq!(found, wanted);
    }

    /// Storage over `live` whose eventually consistent vertex reads see `behind` instead: a
    /// replica that has not caught up yet.
    fn lagging(live: &Memory, behind: &Memory) -> Storage {
        let (s, old) = (live.storage(), behind.storage());
        let (vertex, old_vertex) = (s.get_vertex, old.get_vertex);
        let (vertices, old_vertices) = (s.get_vertices, old.get_vertices);
        Storage {
            get_vertex: Box::new(move |(k, read)| match read {
                Read::Strong => vertex((k, read)),
                Read::Eventual => old_vertex((k, read)),
            }),
            get_vertices: Box::new(move |(keys, read)| match read {
                Read::Strong => vertices((keys, read)),
                Read::Eventual => old_vertices((keys, read)),
            }),
            ..s
        }
    }

    /// A handle over `storage` with the tree "org" over "has" edges.
    fn org_over(storage: Storage) -> Graph {
        let tree = Tree {
            edges: Labels::from(Label::parse("has").unwrap()),
            parent: Parent::Source,
            partition_depth: 0,
            edge_labels: Labels::none(),
        };
        let org = TreeName::parse("org").unwrap();
        Graph::builder()
            .storage(storage)
            .trees(Trees::parse([(org, tree)]).unwrap())
            .build()
    }

    /// Given hub has s1 in the tree "org", written a moment ago so that eventually consistent
    /// reads still show hub and s1 unjoined, when the edge is removed through the handle, then
    /// s1 is detached: it has no ancestors and hub no descendants.
    #[tokio::test]
    async fn a_tree_edge_written_a_moment_ago_is_detached() {
        let (live, behind) = (Memory::new(), Memory::new());
        let none: [(&str, Value); 0] = [];
        for id in ["hub", "s1"] {
            let old = org_over(behind.storage());
            old.add_vertex(id, "node", none.clone()).await.unwrap();
        }
        let g = org_over(lagging(&live, &behind));
        for id in ["hub", "s1"] {
            g.add_vertex(id, "node", none.clone()).await.unwrap();
        }
        g.add_edge("hub", "has", "s1", none.clone()).await.unwrap();

        g.remove_edge("hub", "has", "s1").await.unwrap();
        let now = org_over(live.storage());
        assert_eq!(now.v(["s1"]).ancestors("org").ids().await, Ok(vec![]));
        let below = now.v(["hub"]).descendants("org", None).ids().await;
        assert_eq!(below, Ok(vec![]));
    }

    /// Given a and b written a moment ago so that eventually consistent reads do not show them
    /// yet, when a has b is added in the tree "org", a updated, the edge removed and b deleted
    /// through the handle, then none is refused as missing: each reads strongly first.
    #[tokio::test]
    async fn writes_read_what_was_written_a_moment_ago() {
        let live = Memory::new();
        let g = org_over(lagging(&live, &Memory::new()));
        let none: [(&str, Value); 0] = [];
        for id in ["a", "b"] {
            g.add_vertex(id, "node", none.clone()).await.unwrap();
        }

        g.add_edge("a", "has", "b", none.clone()).await.unwrap();
        g.update_vertex("a", [("name", Some("A".into()))])
            .await
            .unwrap();
        g.remove_edge("a", "has", "b").await.unwrap();
        g.delete_vertex("b").await.unwrap();
        let now = org_over(live.storage());
        let a = now.get_vertex("a").await.unwrap().unwrap();
        assert_eq!(a.properties, Properties::from([(key("name"), "A".into())]));
        assert_eq!(now.get_vertex("b").await, Ok(None));
    }

    /// `port` letting `other` write through a handle over `memory` first: another writer
    /// acting between a write's read and its write.
    fn after_other<In: Send + 'static>(
        port: Port<In, ()>,
        memory: &Memory,
        other: fn(Graph) -> BoxFuture<'static, ()>,
    ) -> Port<In, ()> {
        let (port, memory) = (Arc::new(port), memory.clone());
        Box::new(move |w| {
            let (port, memory) = (port.clone(), memory.clone());
            Box::pin(async move {
                other(org_over(memory.storage())).await;
                port(w).await
            })
        })
    }

    /// Storage over `memory` whose vertex updates and deletes and edge writes and deletes
    /// first let `other` write.
    fn interleaved(memory: &Memory, other: fn(Graph) -> BoxFuture<'static, ()>) -> Storage {
        let s = memory.storage();
        Storage {
            update_vertex: after_other(s.update_vertex, memory, other),
            delete_vertex: after_other(s.delete_vertex, memory, other),
            put_edge: after_other(s.put_edge, memory, other),
            delete_edge: after_other(s.delete_edge, memory, other),
            ..s
        }
    }

    /// Given hub has s1 added without the tree "org" declared, when the edge is removed through
    /// a handle declaring org while another writer removes it and adds it again with org
    /// declared between the read and the write, then the removal is refused as a conflict and
    /// s1 stays under hub.
    #[tokio::test]
    async fn a_removal_of_an_edge_attached_since_the_read_conflicts() {
        let memory = Memory::new();
        let none: [(&str, Value); 0] = [];
        let plain = Graph::builder().storage(memory.storage()).build();
        for id in ["hub", "s1"] {
            plain.add_vertex(id, "node", none.clone()).await.unwrap();
        }
        plain
            .add_edge("hub", "has", "s1", none.clone())
            .await
            .unwrap();
        let g = org_over(interleaved(&memory, |other| {
            Box::pin(async move {
                let none: [(&str, Value); 0] = [];
                other.remove_edge("hub", "has", "s1").await.unwrap();
                other.add_edge("hub", "has", "s1", none).await.unwrap();
            })
        }));

        assert_eq!(
            g.remove_edge("hub", "has", "s1").await,
            Err(GraphError::Conflict)
        );
        let now = org_over(memory.storage());
        let up = now.v(["s1"]).ancestors("org").ids().await;
        assert_eq!(up, Ok(vec![v("hub")]));
        assert_eq!(now.v(["hub"]).out("has").ids().await, Ok(vec![v("s1")]));
    }

    /// Given hub and s1, a node, when hub has s1 is added through a handle declaring "org"
    /// while another writer deletes s1 and adds it again as a sensor between the read and the
    /// write, then the edge is refused as a conflict and hub has no descendant.
    #[tokio::test]
    async fn an_attach_whose_child_was_added_again_with_another_label_conflicts() {
        let memory = Memory::new();
        let none: [(&str, Value); 0] = [];
        let plain = org_over(memory.storage());
        for id in ["hub", "s1"] {
            plain.add_vertex(id, "node", none.clone()).await.unwrap();
        }
        let g = org_over(interleaved(&memory, |other| {
            Box::pin(async move {
                let none: [(&str, Value); 0] = [];
                other.delete_vertex("s1").await.unwrap();
                other.add_vertex("s1", "sensor", none).await.unwrap();
            })
        }));

        let found = g.add_edge("hub", "has", "s1", none.clone()).await;
        assert_eq!(found, Err(GraphError::Conflict));
        let below = plain.v(["hub"]).descendants("org", None).ids().await;
        assert_eq!(below, Ok(vec![]));
    }

    /// Given hub has s1, a node, in "org", when the edge is removed through the handle while
    /// another writer detaches s1, deletes it, adds it again as a sensor and attaches it under
    /// hub again between the read and the write, then the removal is refused as a conflict and
    /// s1 stays below hub as a sensor.
    #[tokio::test]
    async fn a_detach_whose_child_was_added_again_with_another_label_conflicts() {
        let memory = Memory::new();
        let none: [(&str, Value); 0] = [];
        let plain = org_over(memory.storage());
        for id in ["hub", "s1"] {
            plain.add_vertex(id, "node", none.clone()).await.unwrap();
        }
        plain
            .add_edge("hub", "has", "s1", none.clone())
            .await
            .unwrap();
        let g = org_over(interleaved(&memory, |other| {
            Box::pin(async move {
                let none: [(&str, Value); 0] = [];
                other.remove_edge("hub", "has", "s1").await.unwrap();
                other.delete_vertex("s1").await.unwrap();
                other
                    .add_vertex("s1", "sensor", none.clone())
                    .await
                    .unwrap();
                other.add_edge("hub", "has", "s1", none).await.unwrap();
            })
        }));

        assert_eq!(
            g.remove_edge("hub", "has", "s1").await,
            Err(GraphError::Conflict)
        );
        let sensors = plain.v(["hub"]).descendants("org", "sensor").ids().await;
        assert_eq!(sensors, Ok(vec![v("s1")]));
    }

    /// Given s1 named A, when s1 is updated through the handle while another writer deletes it
    /// and adds it again named B between the read and the write, then the update is refused as
    /// a conflict and s1 stays named B; when it is deleted while another writer does the same
    /// with C, then the delete is refused too and s1 stays named C.
    #[tokio::test]
    async fn a_write_to_a_vertex_added_again_since_the_read_conflicts() {
        let memory = Memory::new();
        let plain = org_over(memory.storage());
        plain
            .add_vertex("s1", "node", [("name", "A".into())])
            .await
            .unwrap();
        let g = org_over(interleaved(&memory, |other| {
            Box::pin(async move {
                other.delete_vertex("s1").await.unwrap();
                let named = [("name", "B".into())];
                other.add_vertex("s1", "node", named).await.unwrap();
            })
        }));
        let update = g.update_vertex("s1", [("name", Some("D".into()))]).await;
        assert_eq!(update, Err(GraphError::Conflict));
        let name = async || plain.v(["s1"]).values("name").await;
        assert_eq!(name().await, Ok(vec!["B".into()]));

        let g = org_over(interleaved(&memory, |other| {
            Box::pin(async move {
                other.delete_vertex("s1").await.unwrap();
                let named = [("name", "C".into())];
                other.add_vertex("s1", "node", named).await.unwrap();
            })
        }));
        assert_eq!(g.delete_vertex("s1").await, Err(GraphError::Conflict));
        assert_eq!(name().await, Ok(vec!["C".into()]));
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
    /// Runs `$terminal` of the core on `$traversal` over the handle's storage, as a future.
    macro_rules! core {
        ($terminal:path, $g:expr, $traversal:expr $(, $key:expr)?) => {
            async {
                let (traversal, s) = ($traversal.indexed(&$g.trees), &$g.storage);
                $terminal(
                    &traversal,
                    $($key,)?
                    |k| (s.query_edges)((k, Read::Eventual)),
                    |keys| (s.get_vertices)((keys, Read::Eventual)),
                    |keys| (s.get_edges)(keys),
                    |k| (s.query_prefix)(k),
                    |q| (s.query_index)(q),
                    |r| (s.query_range)(r),
                )
                .await
            }
        };
    }

    fn label(l: &str) -> Label {
        Label::parse(l).unwrap()
    }

    fn tree(name: &str) -> TreeName {
        TreeName::parse(name).unwrap()
    }

    fn sorted<T: Ord>(mut items: Vec<T>) -> Vec<T> {
        items.sort();
        items
    }

    fn names(ids: Vec<VertexId>) -> Vec<String> {
        sorted(ids.iter().map(|id| id.as_str().to_owned()).collect())
    }

    /// The fixture, written through a handle over counted memory, the counts set back to 0.
    ///
    /// People alice (Alice, 42), bob (Bob, 30), carol (Carol, 42) and robot dave (no
    /// properties); alice knows bob (since 2019) and carol (since 2021), bob and carol know
    /// dave. Nodes hub (Hub) and room (Room), sensors s1 (S-b), s2 (S-a), s3 (S-c), s4 (S-d):
    /// hub has room, s1 and s2, room has s3 and s4, in the tree "org" (parent: source).
    /// "name" is declared for equality, "age" for ranges.
    async fn fixture(calls: &Arc<Calls>) -> Graph {
        let has = Labels::from(label("has"));
        let g = Graph::builder()
            .storage(counted(&Memory::new(), calls))
            .indexes(Indexes::from([
                (key("name"), IndexKind::Equality),
                (key("age"), IndexKind::Range),
            ]))
            .trees(
                Trees::parse([(
                    tree("org"),
                    Tree {
                        edges: has,
                        parent: Parent::Source,
                        partition_depth: 0,
                        edge_labels: Labels::none(),
                    },
                )])
                .unwrap(),
            )
            .build();
        let people = [
            ("alice", "Alice", 42),
            ("bob", "Bob", 30),
            ("carol", "Carol", 42),
        ];
        for (id, name, age) in people {
            let properties = [("name", name.into()), ("age", age.into())];
            g.add_vertex(id, "person", properties).await.unwrap();
        }
        g.add_vertex("dave", "robot", [] as [(&str, Value); 0])
            .await
            .unwrap();
        let things = [
            ("hub", "node", "Hub"),
            ("room", "node", "Room"),
            ("s1", "sensor", "S-b"),
            ("s2", "sensor", "S-a"),
            ("s3", "sensor", "S-c"),
            ("s4", "sensor", "S-d"),
        ];
        for (id, label, name) in things {
            g.add_vertex(id, label, [("name", name.into())])
                .await
                .unwrap();
        }
        let knows = [
            ("alice", "bob", 2019),
            ("alice", "carol", 2021),
            ("bob", "dave", 2022),
            ("carol", "dave", 2020),
        ];
        for (source, target, since) in knows {
            g.add_edge(source, "knows", target, [("since", since.into())])
                .await
                .unwrap();
        }
        // Top-down: only a leaf attaches.
        for (source, target) in [
            ("hub", "room"),
            ("hub", "s1"),
            ("hub", "s2"),
            ("room", "s3"),
            ("room", "s4"),
        ] {
            let none: [(&str, Value); 0] = [];
            g.add_edge(source, "has", target, none).await.unwrap();
        }
        calls.take();
        g
    }

    /// Awaits `front`, then `core`, checking that they make the same storage calls.
    async fn both<T>(
        calls: &Calls,
        front: impl Future<Output = Result<T, GraphError>>,
        core: impl Future<Output = Result<T, GraphError>>,
    ) -> (T, T) {
        let front = front.await.unwrap();
        let front_calls = calls.take();
        let core = core.await.unwrap();
        assert_eq!(front_calls, calls.take());
        (front, core)
    }

    /// The ids of `front` and of `core`, by name, with the same calls; returns them.
    async fn same_ids(
        calls: &Calls,
        front: impl Future<Output = Result<Vec<VertexId>, GraphError>>,
        core: impl Future<Output = Result<Vec<VertexId>, GraphError>>,
    ) -> Vec<String> {
        let (front, core) = both(calls, front, core).await;
        assert_eq!(names(front.clone()), names(core));
        names(front)
    }

    /// Given the fixture, when Alice's friends aged 42 give their names, then it is Carol.
    #[tokio::test]
    async fn names_of_people_alice_knows_who_are_42() {
        let g = fixture(&Arc::default()).await;
        let names = g
            .v(["alice"])
            .out("knows")
            .has("age", 42)
            .values("name")
            .await;
        assert_eq!(names, Ok(vec![Value::from("Carol")]));
    }

    /// Given the fixture, when the people who know Dave, and those who know Carol (found by
    /// name), are counted once each, then they are 2 and 1.
    #[tokio::test]
    async fn distinct_people_who_know_dave_are_counted() {
        let g = fixture(&Arc::default()).await;
        let n = g.v(["dave"]).in_("knows").dedup().count().await;
        assert_eq!(n, Ok(2));
        let n = g.v_has("name", "Carol").in_("knows").dedup().count().await;
        assert_eq!(n, Ok(1));
    }

    /// Given the fixture, when hub's sensors at any depth are ordered by name and the first 3
    /// read, then they are s2 (S-a), s1 (S-b) and s3 (S-c), in that order.
    #[tokio::test]
    async fn the_first_three_sensors_below_a_node_by_name() {
        let g = fixture(&Arc::default()).await;
        let top = g
            .v(["hub"])
            .descendants("org", "sensor")
            .order("name", Order::Asc)
            .limit(3);
        let top = top.vertices().await.unwrap();
        let ids: Vec<&str> = top.iter().map(|v| v.id.as_str()).collect();
        assert_eq!(ids, ["s2", "s1", "s3"]);
    }

    /// Given the fixture, then each start reaches the core start with the same result and calls:
    /// ids (alice, nobody), unchecked ids, the equality index (Bob) and the range index (42).
    #[tokio::test]
    async fn starts_reach_the_core() {
        let calls = Arc::new(Calls::default());
        let g = fixture(&calls).await;
        let ids = g.v(["alice", "nobody"]).ids();
        let core = core!(traversal::ids, g, Traversal::v([v("alice"), v("nobody")]));
        assert_eq!(same_ids(&calls, ids, core).await, ["alice"]);
        let ids = g.v_unchecked(["nobody"]).ids();
        let core = core!(traversal::ids, g, Traversal::v_unchecked([v("nobody")]));
        assert_eq!(same_ids(&calls, ids, core).await, ["nobody"]);
        let ids = g.v_has("name", "Bob").ids();
        let bob = Traversal::v_has(&g.indexes, key("name"), "Bob".into()).unwrap();
        assert_eq!(
            same_ids(&calls, ids, core!(traversal::ids, g, bob)).await,
            ["bob"]
        );
        let ids = g.v_has_where("age", gte(40)).ids();
        let old = Traversal::v_has_where(&g.indexes, key("age"), Predicate::Gte(40.into()));
        let core = core!(traversal::ids, g, old.unwrap());
        assert_eq!(same_ids(&calls, ids, core).await, ["alice", "carol"]);
    }

    /// Given the fixture, then the hops in each direction, onto edges and back, reach the core
    /// hops with the same results and calls, and `to` with each direction is its shorthand.
    #[tokio::test]
    async fn hops_reach_the_core() {
        let calls = Arc::new(Calls::default());
        let g = fixture(&calls).await;
        let start = || Traversal::v([v("bob")]);
        let cases = [
            (
                g.v(["bob"]).out("knows"),
                start().out(label("knows")),
                vec!["dave"],
            ),
            (
                g.v(["bob"]).in_("knows"),
                start().in_(label("knows")),
                vec!["alice"],
            ),
            (
                g.v(["bob"]).both(None),
                start().both(None),
                vec!["alice", "dave"],
            ),
            (
                g.v(["bob"]).out_e("knows").in_v(),
                start().out_e(label("knows")).in_v(),
                vec!["dave"],
            ),
            (
                g.v(["bob"]).in_e("knows").out_v(),
                start().in_e(label("knows")).out_v(),
                vec!["alice"],
            ),
            (
                g.v(["bob"]).both_e(None).other_v(),
                start().both_e(None).other_v(),
                vec!["alice", "dave"],
            ),
            (
                g.v(["bob"]).out_e("knows").both_v(),
                start().out_e(label("knows")).both_v(),
                vec!["bob", "dave"],
            ),
        ];
        for (front, core, expected) in cases {
            assert_eq!(
                same_ids(&calls, front.ids(), core!(traversal::ids, g, core)).await,
                expected
            );
        }
        for (direction, shorthand) in [
            (Direction::Out, g.v(["bob"]).out("knows")),
            (Direction::In, g.v(["bob"]).in_("knows")),
            (Direction::Both, g.v(["bob"]).both("knows")),
        ] {
            let to = g.v(["bob"]).to(direction, "knows").paths();
            assert_eq!(
                both(&calls, to, shorthand.paths()).await.0.len(),
                match direction {
                    Direction::Both => 2,
                    _ => 1,
                }
            );
        }
        for (direction, shorthand) in [
            (Direction::Out, g.v(["bob"]).out_e("knows")),
            (Direction::In, g.v(["bob"]).in_e("knows")),
            (Direction::Both, g.v(["bob"]).both_e("knows")),
        ] {
            let (to, short) = both(
                &calls,
                g.v(["bob"]).to_e(direction, "knows").paths(),
                shorthand.paths(),
            )
            .await;
            assert_eq!(sorted(to), sorted(short));
        }
    }

    /// Given the fixture, then the hops by key reach the core with the same results and calls.
    #[tokio::test]
    async fn hops_by_key_reach_the_core() {
        let calls = Arc::new(Calls::default());
        let g = fixture(&calls).await;
        let start = || Traversal::v_unchecked([v("bob")]);
        let knows = || [label("knows")];
        let cases = [
            (
                g.v_unchecked(["bob"]).out_to(["knows"], ["dave", "carol"]),
                start().out_to(knows(), [v("dave"), v("carol")]),
                vec!["dave"],
            ),
            (
                g.v_unchecked(["bob"]).in_from(["knows"], ["alice"]),
                start().in_from(knows(), [v("alice")]),
                vec!["alice"],
            ),
            (
                g.v_unchecked(["bob"])
                    .both_with(["knows"], ["alice", "dave"]),
                start().both_with(knows(), [v("alice"), v("dave")]),
                vec!["alice", "dave"],
            ),
            (
                g.v_unchecked(["bob"]).out_e_to(["knows"], ["dave"]).in_v(),
                start().out_e_to(knows(), [v("dave")]).in_v(),
                vec!["dave"],
            ),
            (
                g.v_unchecked(["bob"])
                    .in_e_from(["knows"], ["alice"])
                    .out_v(),
                start().in_e_from(knows(), [v("alice")]).out_v(),
                vec!["alice"],
            ),
            (
                g.v_unchecked(["bob"])
                    .both_e_with(["knows"], ["dave"])
                    .other_v(),
                start().both_e_with(knows(), [v("dave")]).other_v(),
                vec!["dave"],
            ),
        ];
        for (front, core, expected) in cases {
            assert_eq!(
                same_ids(&calls, front.ids(), core!(traversal::ids, g, core)).await,
                expected
            );
        }
    }

    /// Given the people, then each filter reaches the core filter with the same results and
    /// calls; `has` with a predicate is `has_where`.
    #[tokio::test]
    async fn filters_reach_the_core() {
        let calls = Arc::new(Calls::default());
        let g = fixture(&calls).await;
        let all = ["alice", "bob", "carol", "dave"];
        let people = || g.v(all);
        let start = || Traversal::v(all.map(v));
        let cases = [
            (
                people().has_label("robot"),
                start().has_label(label("robot")),
                vec!["dave"],
            ),
            (
                people().has("age", 30),
                start().has(key("age"), 30.into()),
                vec!["bob"],
            ),
            (
                people().has("age", gt(30)),
                start().has_where(key("age"), Predicate::Gt(30.into())),
                vec!["alice", "carol"],
            ),
            (
                people().has_where("age", between(30, 42)),
                start().has_where(key("age"), Predicate::Between(30.into(), 42.into())),
                vec!["bob"],
            ),
            (
                people().has_where("name", neq("Bob")),
                start().has_where(key("name"), Predicate::Neq("Bob".into())),
                vec!["alice", "carol"],
            ),
            (
                people().has_key("age"),
                start().has_key(key("age")),
                vec!["alice", "bob", "carol"],
            ),
            (
                people().has_not("age"),
                start().has_not(key("age")),
                vec!["dave"],
            ),
            (
                people().has_id(["bob", "eve"]),
                start().has_id([v("bob"), v("eve")]),
                vec!["bob"],
            ),
            (
                people().where_(out("knows")),
                start().where_(|b| b.out(label("knows"))),
                vec!["alice", "bob", "carol"],
            ),
            (
                people().not(in_e("knows")),
                start().not(|b| b.in_e(label("knows"))),
                vec!["alice"],
            ),
            (
                g.v(["alice"]).out(None).out(None).dedup(),
                Traversal::v([v("alice")]).out(None).out(None).dedup(),
                vec!["dave"],
            ),
            (
                g.v(["alice"]).both(None).both(None).simple_path(),
                Traversal::v([v("alice")])
                    .both(None)
                    .both(None)
                    .simple_path(),
                vec!["dave", "dave"],
            ),
        ];
        for (front, core, expected) in cases {
            let found = same_ids(&calls, front.ids(), core!(traversal::ids, g, core)).await;
            assert_eq!(found, expected);
        }
        let limited = people().limit(3).count();
        let core = core!(traversal::count, g, start().limit(3));
        assert_eq!(both(&calls, limited, core).await, (3, 3));
        let front = people()
            .has_key("age")
            .order("name", Order::Desc)
            .values("name");
        let core = start().has_key(key("age")).order(key("name"), Order::Desc);
        let (front, core) = both(
            &calls,
            front,
            core!(traversal::values, g, core, &key("name")),
        )
        .await;
        assert_eq!(front, ["Carol", "Bob", "Alice"].map(Value::from));
        assert_eq!(front, core);
    }

    /// Given hub, then a union and the tree steps reach the core with the same results and calls.
    #[tokio::test]
    async fn union_and_tree_steps_reach_the_core() {
        let calls = Arc::new(Calls::default());
        let g = fixture(&calls).await;
        let org = || tree("org");
        let start = |id: &str| Traversal::v([v(id)]);
        let cases = [
            (
                g.v(["hub"])
                    .union([identity(), out("has").has_label("node")]),
                start("hub").union(|u| {
                    u.branch(|b| b)
                        .branch(|b| b.out(label("has")).has_label(label("node")))
                }),
                vec!["hub", "room"],
            ),
            (
                g.v(["s3"]).ancestors("org"),
                start("s3").ancestors(org()),
                vec!["hub", "room"],
            ),
            (
                g.v(["hub"]).descendants("org", None),
                start("hub").descendants(org(), None),
                vec!["room", "s1", "s2", "s3", "s4"],
            ),
            (
                g.v(["room"]).descendants("org", "sensor"),
                start("room").descendants(org(), Some(label("sensor"))),
                vec!["s3", "s4"],
            ),
            (
                g.v(["s3", "s1"]).nearest("org", has("name", "Room")),
                start("s3").nearest(org(), |b| b.has(key("name"), "Room".into())),
                vec!["room"],
            ),
        ];
        for (front, core, expected) in cases {
            assert_eq!(
                same_ids(&calls, front.ids(), core!(traversal::ids, g, core)).await,
                expected
            );
        }
    }

    /// Given Alice's "knows" edges, then every terminal reaches the core terminal with the same
    /// result and calls.
    #[tokio::test]
    async fn terminals_reach_the_core() {
        let calls = Arc::new(Calls::default());
        let g = fixture(&calls).await;
        let front = || g.v(["alice"]).out("knows");
        let core = || Traversal::v([v("alice")]).out(label("knows"));
        let edges = || g.v(["alice"]).out_e("knows");
        let core_edges = || Traversal::v([v("alice")]).out_e(label("knows"));

        let (a, b) = both(
            &calls,
            front().vertices(),
            core!(traversal::vertices, g, core()),
        )
        .await;
        let ids = |vs: Vec<Vertex>| sorted(vs.into_iter().map(|v| v.id).collect::<Vec<_>>());
        assert_eq!(ids(a), ids(b));
        let (a, b) = both(
            &calls,
            edges().edges(),
            core!(traversal::edges, g, core_edges()),
        )
        .await;
        let since = |es: Vec<EdgeWithProperties>| {
            sorted(
                es.into_iter()
                    .map(|e| e.properties[&key("since")].clone())
                    .collect::<Vec<_>>(),
            )
        };
        assert_eq!(since(a.clone()), [2019, 2021].map(Value::from));
        assert_eq!(since(a), since(b));
        let (a, b) = both(
            &calls,
            edges().paths(),
            core!(traversal::paths, g, core_edges()),
        )
        .await;
        assert_eq!(sorted(a), sorted(b));
        let (a, b) = both(&calls, front().count(), core!(traversal::count, g, core())).await;
        assert_eq!((a, b), (2, 2));
        let (a, b) = both(
            &calls,
            front().values("age"),
            core!(traversal::values, g, core(), &key("age")),
        )
        .await;
        assert_eq!((sorted(a.clone()), a.len()), (sorted(b), 2));
        let keys = [key("name"), key("nick")];
        let (a, b) = both(
            &calls,
            front().value_rows(["name", "nick"]),
            core!(traversal::value_rows, g, core(), &keys),
        )
        .await;
        assert_eq!(sorted(a.clone()), sorted(b));
        assert_eq!(
            sorted(a),
            [[Some("Bob".into()), None], [Some("Carol".into()), None]]
        );
        let (a, b) = both(
            &calls,
            edges().group_count(),
            core!(traversal::group_count, g, core_edges()),
        )
        .await;
        assert_eq!((a.len(), a), (2, b));
        let (a, b) = both(
            &calls,
            front().group_count_by_label(),
            core!(traversal::group_count_by_label, g, core()),
        )
        .await;
        assert_eq!((a.clone(), a), (BTreeMap::from([(label("person"), 2)]), b));
        let (a, b) = both(
            &calls,
            front().group_count_by("age"),
            core!(traversal::group_count_by, g, core(), &key("age")),
        )
        .await;
        assert_eq!(
            (a.clone(), a),
            (BTreeMap::from([(30.into(), 1), (42.into(), 1)]), b)
        );
    }

    /// Given steps with invalid arguments, then the terminal returns the first error, naming
    /// the argument, before any storage call; a start the indexes cannot answer likewise.
    #[tokio::test]
    async fn the_first_argument_error_is_returned_by_the_terminal() {
        let calls = Arc::new(Calls::default());
        let g = fixture(&calls).await;
        fn invalid<T>(e: ParseError) -> Result<T, GraphError> {
            Err(GraphError::Invalid(e))
        }
        let nan = || ParseError::NotFinite(f64::NAN.to_string());

        let two = g
            .v(["alice"])
            .out("kn#ows")
            .has("age", f64::NAN)
            .values("name")
            .await;
        assert_eq!(
            two,
            invalid(ParseError::ContainsSeparator("label", "kn#ows".into()))
        );
        assert_eq!(
            g.v(["alice"]).has("age", gt(f64::NAN)).count().await,
            invalid(nan())
        );
        assert_eq!(
            g.v(["alice", ""]).count().await,
            invalid(ParseError::Empty("vertex id"))
        );
        let inside = g.v(["alice"]).where_(out("").out("#")).count().await;
        assert_eq!(inside, invalid(ParseError::Empty("label")));
        let branch = g
            .v(["alice"])
            .union([identity(), has_key("a#")])
            .ids()
            .await;
        assert_eq!(
            branch,
            invalid(ParseError::ContainsSeparator("property key", "a#".into()))
        );
        let tree = g.v(["s1"]).nearest("", identity()).ids().await;
        assert_eq!(tree, invalid(ParseError::Empty("tree name")));
        assert_eq!(
            g.v(["alice"]).values("").await,
            invalid(ParseError::Empty("property key"))
        );
        assert_eq!(
            g.v_has("age", 42).count().await,
            Err(GraphError::NotIndexed(key("age")))
        );
        let between = g.v_has_where("age", between(1, f64::NAN)).count().await;
        assert_eq!(between, invalid(nan()));
        assert_eq!(calls.take(), [0; 7]);
    }

    /// Given a handle over the memory storage, whose ports return `Send` futures, when any
    /// write or terminal is called, then its future is `Send`; the handle itself is `Send` and
    /// `Sync`, so an `Arc<Graph>` serves tasks spawned on a multi-threaded runtime.
    #[test]
    fn every_future_of_the_handle_is_send() {
        fn assert_send<T: Send>(_: T) {}
        fn shared<T: Send + Sync>() {}
        shared::<Graph>();
        shared::<Storage>();
        let g = Graph::builder().storage(Memory::new().storage()).build();
        let none: [(&str, Value); 0] = [];
        let unset: [(&str, Option<Value>); 0] = [];
        assert_send(g.add_vertex("a", "person", none.clone()));
        assert_send(g.get_vertex("a"));
        assert_send(g.update_vertex("a", unset.clone()));
        assert_send(g.delete_vertex("a"));
        assert_send(g.add_edge("a", "knows", "b", none));
        assert_send(g.update_edge("a", "knows", "b", unset));
        assert_send(g.remove_edge("a", "knows", "b"));
        assert_send(g.reindex_out_edges("a"));
        let on_vertices = || g.v(["a"]).out("knows");
        let on_edges = || g.v(["a"]).out_e("knows");
        assert_send(on_vertices().ids());
        assert_send(on_vertices().vertices());
        assert_send(on_edges().edges());
        assert_send(g.v(["a"]).subtree_out_e("t", "w").edges_with_paths());
        assert_send(on_vertices().paths());
        assert_send(on_edges().paths());
        assert_send(on_vertices().count());
        assert_send(on_edges().count());
        assert_send(on_vertices().values("name"));
        assert_send(on_edges().values("since"));
        assert_send(on_vertices().value_rows(["name"]));
        assert_send(on_edges().value_rows(["since"]));
        assert_send(on_vertices().group_count());
        assert_send(on_edges().group_count());
        assert_send(on_vertices().group_count_by_label());
        assert_send(on_edges().group_count_by_label());
        assert_send(on_vertices().group_count_by("name"));
        assert_send(on_edges().group_count_by("since"));
    }

    /// Given the fixture shared as an `Arc<Graph>`, when four queries run at once in tasks
    /// spawned on a multi-threaded runtime, then each finds what it finds alone: alice knows bob
    /// and carol, dave is known by bob and carol, hub has the sensors s1 to s4 below it, and two
    /// rounds of "knows" from alice reach dave twice.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn queries_run_in_spawned_tasks() {
        let g = Arc::new(fixture(&Arc::default()).await);
        let spawn = |query: fn(&Graph) -> Query<'_>| {
            let g = g.clone();
            tokio::spawn(async move { query(&g).ids().await })
        };
        let tasks = [
            spawn(|g| g.v(["alice"]).out("knows")),
            spawn(|g| g.v(["dave"]).in_("knows")),
            spawn(|g| g.v(["hub"]).descendants("org", "sensor")),
            spawn(|g| g.v(["alice"]).repeat(|b| b.out("knows")).times(2)),
        ];
        let mut found = Vec::new();
        for task in tasks {
            found.push(names(task.await.unwrap().unwrap()));
        }
        let expected = [
            vec!["bob", "carol"],
            vec!["bob", "carol"],
            vec!["s1", "s2", "s3", "s4"],
            vec!["dave", "dave"],
        ];
        assert_eq!(found, expected);
    }

    /// Given the fixture, then each repeat form reaches the core form with the same results
    /// and calls: two rounds from alice end on dave twice; emitted, every round; emitted first,
    /// alice too; visited once, each person once; down from hub until a sensor, the four
    /// sensors; until a name above "S-b", only room's sensors.
    #[tokio::test]
    async fn repeat_forms_reach_the_core() {
        let calls = Arc::new(Calls::default());
        let g = fixture(&calls).await;
        let alice = || g.v(["alice"]);
        let hub = || g.v(["hub"]);
        let core_alice = || Traversal::v([v("alice")]);
        let core_hub = || Traversal::v([v("hub")]);
        let knows = |b: Sub| b.out("knows");
        let core_knows = |b: Body| b.out(label("knows"));
        let cases = [
            (
                alice().repeat(knows).times(2),
                core_alice().repeat_with(core_knows, Repeat::times(2)),
                vec!["dave", "dave"],
            ),
            (
                alice().repeat(knows).emit().times(2),
                core_alice().repeat_with(core_knows, Repeat::emit(2)),
                vec!["bob", "carol", "dave", "dave"],
            ),
            (
                alice().emit().repeat(knows).times(2),
                core_alice().repeat_with(core_knows, Repeat::emit_first(2)),
                vec!["alice", "bob", "carol", "dave", "dave"],
            ),
            (
                alice().emit().repeat(knows).visit_once().times(5),
                core_alice().repeat_with(core_knows, Repeat::emit_first(5).visit_once()),
                vec!["alice", "bob", "carol", "dave"],
            ),
            (
                hub()
                    .repeat(|b| b.out("has"))
                    .until(|c| c.has_label("sensor"))
                    .times(9),
                core_hub().repeat_with(
                    |b| b.out(label("has")),
                    Repeat::until(|c| c.has_label(label("sensor")), 9),
                ),
                vec!["s1", "s2", "s3", "s4"],
            ),
            (
                hub()
                    .repeat(|b| b.out("has"))
                    .until(|c| c.has("name", gt("S-b")))
                    .visit_once()
                    .times(9),
                core_hub().repeat_with(
                    |b| b.out(label("has")),
                    Repeat::until(|c| c.has_where(key("name"), Predicate::Gt("S-b".into())), 9)
                        .visit_once(),
                ),
                vec!["s3", "s4"],
            ),
        ];
        for (front, core, expected) in cases {
            assert_eq!(
                same_ids(&calls, front.ids(), core!(traversal::ids, g, core)).await,
                expected
            );
        }
    }

    /// Given a repeat with an invalid argument in its body or its condition, then the terminal
    /// returns it before any storage call.
    #[tokio::test]
    async fn repeat_argument_errors_are_returned_by_the_terminal() {
        let calls = Arc::new(Calls::default());
        let g = fixture(&calls).await;
        let body = g
            .v(["alice"])
            .repeat(|b| b.out(""))
            .emit()
            .times(2)
            .count()
            .await;
        assert_eq!(body, Err(GraphError::Invalid(ParseError::Empty("label"))));
        let until = g
            .v(["hub"])
            .repeat(|b| b.out(None))
            .until(|c| c.has_key("#"))
            .times(2);
        let until = until.count().await;
        let separator = ParseError::ContainsSeparator("property key", "#".into());
        assert_eq!(until, Err(GraphError::Invalid(separator)));
        assert_eq!(calls.take(), [0; 7]);
    }

    /// Given hub with 150 edges, when it is deleted with its edges, then they all go and so
    /// does hub: more than one transaction could hold.
    #[tokio::test]
    async fn a_cascade_removes_more_edges_than_one_transaction_holds() {
        let g = Graph::builder().storage(Memory::new().storage()).build();
        g.add_vertex("hub", "node", Properties::new())
            .await
            .unwrap();
        for i in 0..150 {
            let leaf = format!("leaf{i}");
            g.add_vertex(leaf.as_str(), "node", Properties::new())
                .await
                .unwrap();
            g.add_edge("hub", "links", leaf.as_str(), Properties::new())
                .await
                .unwrap();
        }

        g.delete_vertex_cascade("hub").await.unwrap();

        assert_eq!(g.get_vertex("hub").await.unwrap(), None);
        assert_eq!(g.v(["leaf0", "leaf149"]).both(None).count().await, Ok(0));
    }

    /// The new handle operations are `Send`, so a multi-threaded runtime can spawn them.
    #[test]
    fn the_cascade_reindex_and_split_writes_are_send() {
        fn is_send<T: Send>(_: T) {}
        let g = Graph::builder()
            .storage(Memory::new().storage())
            .writes(Writes::Split)
            .build();
        is_send(g.delete_vertex_cascade("a"));
        is_send(g.reindex_vertex("a"));
        is_send(g.add_vertex("a", "x", Properties::new()));
        is_send(g.update_vertex("a", [("k", None)]));
        is_send(g.delete_vertex("a"));
    }
}
