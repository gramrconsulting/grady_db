//! The Gremlin-like front end: a graph handle `g` holding the storage and the declarations,
//! traversals started from it and run with async terminals. A thin layer over `logic` and
//! `traversal`: it parses plain arguments and passes the storage closures on, nothing more.

use futures_util::future::BoxFuture;
use typed_builder::TypedBuilder;

use crate::keys::{
    EdgeDelete, EdgeItem, EdgeUpdate, EdgeWrite, Key, KeyRange, Record, VertexDelete, VertexUpdate,
    VertexWrite,
};
use crate::logic::StoreError;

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
