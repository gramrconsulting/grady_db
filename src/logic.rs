//! Graph operations. Pure: storage is passed in as closures, so tests run on an in-memory set.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use crate::domain::{
    Direction, Edge, EdgeWithProperties, Indexes, Label, Parent, ParseError, PathIndex, Predicate,
    Properties, PropertyKey, TreeName, Trees, Value, Vertex, VertexId,
};

use crate::keys::{
    Attach, Detach, END, EdgeDelete, EdgeIndexKeys, EdgeItem, EdgeReindex, EdgeUpdate, EdgeWrite,
    IndexItem, IndexKeys, Indexed, IndexedEdge, Key, MAX_PATH, Position, Record, Reindex, Stay,
    TreePath, Ulid, VertexDelete, VertexUpdate, VertexWrite, children_partition, children_sort,
    closure_key, edge_from_key, edge_key, edge_partition, edge_prefix, head_of_subtree, index_key,
    label_partition, range_key, subtree_partition, vertex_from_key, vertex_key,
};

/// What a storage closure can report.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StoreError {
    #[error("an item with that key already exists")]
    AlreadyExists,
    #[error("the vertex still has edge items")]
    HasEdges,
    /// Another write got there first; nothing was written.
    #[error("a concurrent write conflicted")]
    Conflict,
    /// DynamoDB refused the request for capacity; nothing was written. Retry after a pause.
    #[error("storage is throttling requests")]
    Throttled,
    #[error("required item {0:?} does not exist")]
    Missing(Key),
    /// The vertex no longer has the place in the path-indexed tree the write was made for.
    #[error("the vertex moved in the path-indexed tree")]
    Moved,
    #[error("storage: {0}")]
    Other(String),
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum GraphError {
    #[error("vertex {0:?} already exists")]
    VertexExists(VertexId),
    #[error("the stored item of vertex {0:?} is not a valid vertex")]
    CorruptVertex(VertexId),
    #[error("vertex {0:?} does not exist")]
    VertexMissing(VertexId),
    #[error("property key {0:?} is not indexed")]
    NotIndexed(PropertyKey),
    #[error("predicate {0:?} cannot be answered from the range index")]
    NotRangeIndexable(Predicate),
    #[error("value {0:?} is a list or a map, which are not indexed")]
    NotIndexable(Value),
    #[error("the stored item of edge {0:?} has an invalid property key")]
    CorruptEdge(Edge),
    #[error("edge {0:?} already exists")]
    EdgeExists(Edge),
    #[error("edge {0:?} does not exist")]
    EdgeMissing(Edge),
    #[error("vertex {0:?} still has edges; remove them first")]
    VertexHasEdges(VertexId),
    #[error(
        "the text of range-indexed property {0:?} contains NUL, which ends a range index value"
    )]
    NulInRangeText(PropertyKey),
    #[error("item {0:?} is not a valid key of its kind")]
    CorruptKey(Key),
    /// Another writer changed an item this write depends on; nothing was written. Retry.
    #[error("a concurrent write conflicted; read again and retry")]
    Conflict,
    /// Storage refused the request for capacity; nothing was written. Retry after a pause.
    #[error("storage is throttling requests; retry after a pause")]
    Throttled,
    #[error("the write may need {0} operations; a DynamoDB transaction holds at most 100")]
    TransactionTooLarge(usize),
    /// The write is done, but some out-edges of the vertex kept stale keys in the labels index.
    /// Run `reindex_out_edges` on it; retrying the write itself is refused.
    #[error("the write is done, but out-edges of {0:?} were not all re-indexed: {1}")]
    ReindexIncomplete(VertexId, Box<GraphError>),
    #[error("vertex {1:?} already has a parent in tree {0:?}")]
    TreeParentExists(TreeName, VertexId),
    #[error("vertex {1:?} has children in tree {0:?}; only a leaf is attached or detached")]
    TreeHasChildren(TreeName, VertexId),
    #[error(
        "the path of the new child would be {0} bytes; a DynamoDB sort key holds at most 1,024"
    )]
    PathTooLong(usize),
    #[error("tree {0:?} is not the path-indexed tree, which alone answers this step")]
    NotPathIndexed(TreeName),
    #[error("edge label {0:?} is not one the path index declares, so its edges are not indexed")]
    NotEdgeIndexed(Label),
    #[error("an edge from vertex {1:?} to itself cannot be an edge of tree {0:?}")]
    TreeLoop(TreeName, VertexId),
    #[error("storage: {0}")]
    Storage(String),
    /// A plain argument of the graph handle did not parse; nothing was read or written.
    #[error("invalid argument: {0}")]
    Invalid(ParseError),
}

/// The most operations DynamoDB allows in one transaction.
const MAX_TRANSACTION: usize = 100;

/// The most out-edges re-indexed in one transaction after an attach or detach, beside the
/// check of their source.
const REINDEX_CHUNK: usize = MAX_TRANSACTION - 1;

/// How often a re-index chunk cancelled by a concurrent transaction is sent again at once: any
/// edge write on its source cancels it, and the caller cannot repeat a write already done.
const CONFLICT_RETRIES: usize = 2;

pub(crate) fn storage(e: StoreError) -> GraphError {
    match e {
        StoreError::Other(msg) => GraphError::Storage(msg),
        StoreError::Conflict => GraphError::Conflict,
        StoreError::Throttled => GraphError::Throttled,
        e => GraphError::Storage(e.to_string()),
    }
}

/// Adds `vertex`, findable afterwards by each of its properties whose key `indexes` declares.
/// `put_vertex_fn` must apply the write atomically and fail with `StoreError::AlreadyExists`,
/// writing nothing, if the vertex key exists. More than 99 index items do not fit one
/// transaction ([`GraphError::TransactionTooLarge`]).
///
/// The index only knows vertices added with the key declared: there is no backfill.
/// A range index covers integer, float and text values; a bool under a range-declared key gets no
/// range item, and a list or map no index item at all. Text under a range-declared key may not contain NUL ([`GraphError::NulInRangeText`]).
pub async fn add_vertex<F, Fut>(
    vertex: &Vertex,
    indexes: &Indexes,
    put_vertex_fn: F,
) -> Result<(), GraphError>
where
    F: FnOnce(VertexWrite) -> Fut,
    Fut: Future<Output = Result<(), StoreError>>,
{
    let mut index = Vec::new();
    for (key, value) in &vertex.properties {
        check_range_text(indexes, key, value)?;
        index.extend(index_items(indexes, &vertex.id, key, value));
    }
    let operations = 1 + index.len();
    if operations > MAX_TRANSACTION {
        return Err(GraphError::TransactionTooLarge(operations));
    }
    let write = VertexWrite {
        key: vertex_key(&vertex.id),
        label: vertex.label.as_str().to_owned(),
        properties: stored(&vertex.properties),
        index,
    };
    put_vertex_fn(write).await.map_err(|e| match e {
        StoreError::AlreadyExists => GraphError::VertexExists(vertex.id.clone()),
        e => storage(e),
    })
}

/// Sets (`Some`) or removes (`None`) properties of vertex `id`; its label stays. Reads the vertex
/// with `get_vertex_fn`, strongly consistent (a stale read refuses a vertex just added as
/// missing), then `update_vertex_fn` must apply the write atomically, writing nothing
/// and failing with `StoreError::Missing` if the vertex is gone or `StoreError::Conflict` if its
/// revision or creation stamp differ from the read. Only properties whose value changes get new index items.
///
/// An update that changes no value writes nothing. One that would leave the vertex with more
/// than 99 index items is refused
/// ([`GraphError::TransactionTooLarge`]), so it can still be deleted in one transaction.
///
/// Index items follow `indexes` as passed now: one that differs from the declaration the vertex
/// was written with leaves items orphaned or missing.
pub async fn update_vertex<G, GF, W, WF>(
    id: &VertexId,
    changes: &BTreeMap<PropertyKey, Option<Value>>,
    indexes: &Indexes,
    get_vertex_fn: G,
    update_vertex_fn: W,
) -> Result<(), GraphError>
where
    G: FnOnce(Key) -> GF,
    GF: Future<Output = Result<Option<Record>, StoreError>>,
    W: FnOnce(VertexUpdate) -> WF,
    WF: Future<Output = Result<(), StoreError>>,
{
    // An upper bound, known before the read: each changed key may delete and write one item
    // per index kind declared, plus the vertex update.
    let kinds = |key| {
        indexes
            .get(key)
            .map_or(0, |k| k.equality() as usize + k.range() as usize)
    };
    let operations = 1 + changes.keys().map(|key| 2 * kinds(key)).sum::<usize>();
    if operations > MAX_TRANSACTION {
        return Err(GraphError::TransactionTooLarge(operations));
    }
    for (key, value) in changes {
        if let Some(value) = value {
            check_range_text(indexes, key, value)?;
        }
    }
    let key = vertex_key(id);
    let Some(record) = get_vertex_fn(key.clone()).await.map_err(storage)? else {
        return Err(GraphError::VertexMissing(id.clone()));
    };
    let (revision, born) = (record.revision, record.born.clone());
    let properties = parse_vertex(id, record)?.properties;
    let (mut delete, mut put, mut changed) = (Vec::new(), Vec::new(), BTreeMap::new());
    for (k, new) in changes {
        let old = properties.get(k);
        if old != new.as_ref() {
            delete.extend(old.iter().flat_map(|v| index_items(indexes, id, k, v)));
            put.extend(new.iter().flat_map(|v| index_items(indexes, id, k, v)));
            changed.insert(k.as_str().to_owned(), new.clone());
        }
    }
    // Nothing to write: a revision bump alone would only make concurrent writers conflict.
    if changed.is_empty() {
        return Ok(());
    }
    // The vertex must stay deletable in one transaction; an update that shrinks it may pass.
    let held: usize = (properties.iter())
        .map(|(k, v)| index_items(indexes, id, k, v).len())
        .sum();
    let operations = 1 + held - delete.len() + put.len();
    if operations > MAX_TRANSACTION && put.len() > delete.len() {
        return Err(GraphError::TransactionTooLarge(operations));
    }
    let write = VertexUpdate {
        key,
        revision,
        born,
        changes: changed,
        delete,
        put,
    };
    update_vertex_fn(write).await.map_err(|e| match e {
        StoreError::Missing(_) => GraphError::VertexMissing(id.clone()),
        e => storage(e),
    })
}

/// Deletes vertex `id` and its index items. Reads the vertex with `get_vertex_fn`, strongly
/// consistent as in [`update_vertex`], then
/// `delete_vertex_fn` must apply the delete atomically, writing nothing and failing with
/// `StoreError::Missing` if the vertex is gone, `StoreError::Conflict` if its revision or
/// creation stamp differ from the read,
/// else `StoreError::HasEdges` if it counts edge items. Edges are not removed with it: more than
/// 100 items cannot go in one transaction.
///
/// Index items follow `indexes` as passed now, as in [`update_vertex`]; more than 99 of them
/// are refused after the read ([`GraphError::TransactionTooLarge`]).
pub async fn delete_vertex<G, GF, D, DF>(
    id: &VertexId,
    indexes: &Indexes,
    get_vertex_fn: G,
    delete_vertex_fn: D,
) -> Result<(), GraphError>
where
    G: FnOnce(Key) -> GF,
    GF: Future<Output = Result<Option<Record>, StoreError>>,
    D: FnOnce(VertexDelete) -> DF,
    DF: Future<Output = Result<(), StoreError>>,
{
    let key = vertex_key(id);
    let Some(record) = get_vertex_fn(key.clone()).await.map_err(storage)? else {
        return Err(GraphError::VertexMissing(id.clone()));
    };
    let (revision, born) = (record.revision, record.born.clone());
    let vertex = parse_vertex(id, record)?;
    let index: Vec<Key> = (vertex.properties.iter())
        .flat_map(|(k, value)| index_items(indexes, id, k, value))
        .collect();
    let operations = 1 + index.len();
    if operations > MAX_TRANSACTION {
        return Err(GraphError::TransactionTooLarge(operations));
    }
    let write = VertexDelete {
        key,
        revision,
        born,
        index,
    };
    delete_vertex_fn(write).await.map_err(|e| match e {
        StoreError::Missing(_) => GraphError::VertexMissing(id.clone()),
        StoreError::HasEdges => GraphError::VertexHasEdges(id.clone()),
        e => storage(e),
    })
}

/// The vertex with `id`, if there is one.
pub async fn get_vertex<F, Fut>(
    id: &VertexId,
    get_vertex_fn: F,
) -> Result<Option<Vertex>, GraphError>
where
    F: FnOnce(Key) -> Fut,
    Fut: Future<Output = Result<Option<Record>, StoreError>>,
{
    let record = get_vertex_fn(vertex_key(id)).await.map_err(storage)?;
    record.map(|r| parse_vertex(id, r)).transpose()
}

/// A vertex's ancestors, root-most first, in each tree where it has a parent.
pub(crate) type Ancestry = BTreeMap<TreeName, Vec<VertexId>>;

/// A vertex as read from its item, with where it stands in the trees.
pub(crate) struct Placed {
    pub vertex: Vertex,
    pub ancestry: Ancestry,
    /// Its path in the path-indexed tree; none for a root or a vertex outside it.
    pub path: Option<TreePath>,
}

/// The vertex an index item holds, with its path.
pub(crate) fn indexed_vertex(item: IndexItem) -> Result<(Vertex, TreePath), GraphError> {
    let corrupt = || GraphError::CorruptKey(item.key.clone());
    let id = vertex_from_key(&item.key).ok_or_else(corrupt)?;
    let record = Record {
        label: item.label.ok_or_else(corrupt)?,
        properties: item.properties,
        degree: 0,
        revision: 0,
        born: String::new(),
        trees: BTreeMap::new(),
        position: Position::default(),
    };
    Ok((parse_vertex(&id, record)?, item.path))
}

/// The vertices of `ids`, distinct, with their ancestry, read in one call; `None` for an id
/// with no vertex.
pub(crate) async fn get_vertices<F, Fut>(
    ids: &[&VertexId],
    get_vertices_fn: F,
) -> Result<Vec<(VertexId, Option<Placed>)>, GraphError>
where
    F: FnOnce(Vec<Key>) -> Fut,
    Fut: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
{
    let keys = ids.iter().map(|id| vertex_key(id)).collect();
    let found = get_vertices_fn(keys).await.map_err(storage)?;
    let mut found: HashMap<Key, Record> = found.into_iter().collect();
    let read = |id: &VertexId, record: Record| {
        let mut ancestry = Ancestry::new();
        for tree in record.trees.keys() {
            let corrupt = |_| GraphError::CorruptVertex(id.clone());
            let tree = TreeName::parse(tree).map_err(corrupt)?;
            let ancestors = ancestors_in(id, &record, &tree)?;
            if !ancestors.is_empty() {
                ancestry.insert(tree, ancestors);
            }
        }
        let path = record.position.keys.as_ref().map(|k| k.path.clone());
        Ok(Placed {
            vertex: parse_vertex(id, record)?,
            ancestry,
            path,
        })
    };
    ids.iter()
        .map(|id| {
            let record = found.remove(&vertex_key(id));
            Ok(((*id).clone(), record.map(|r| read(id, r)).transpose()?))
        })
        .collect()
}

fn parse_vertex(id: &VertexId, record: Record) -> Result<Vertex, GraphError> {
    let corrupt = |_| GraphError::CorruptVertex(id.clone());
    Ok(Vertex {
        id: id.clone(),
        label: Label::parse(&record.label).map_err(corrupt)?,
        properties: record
            .properties
            .into_iter()
            .map(|(k, v)| Ok((PropertyKey::parse(&k).map_err(corrupt)?, v)))
            .collect::<Result<_, GraphError>>()?,
    })
}

fn stored(properties: &Properties) -> BTreeMap<String, Value> {
    properties
        .iter()
        .map(|(k, v)| (k.as_str().to_owned(), v.clone()))
        .collect()
}

/// The index items `indexes` asks for to make `id` findable by `key = value`.
fn index_items(indexes: &Indexes, id: &VertexId, key: &PropertyKey, value: &Value) -> Vec<Key> {
    let Some(kind) = indexes.get(key) else {
        return Vec::new();
    };
    let equality = kind.equality().then(|| index_key(key, value, id)).flatten();
    let range = kind.range().then(|| range_key(key, value, id)).flatten();
    equality.into_iter().chain(range).collect()
}

/// Refuses text containing NUL under a range-declared key: NUL ends a range index value.
fn check_range_text(indexes: &Indexes, key: &PropertyKey, value: &Value) -> Result<(), GraphError> {
    let range = indexes.get(key).is_some_and(|kind| kind.range());
    if range && matches!(value, Value::Str(s) if s.contains(END)) {
        return Err(GraphError::NulInRangeText(key.clone()));
    }
    Ok(())
}

/// Adds `edge` with `properties` between two existing vertices, counting it in their degrees.
/// Both edge items carry the properties. `put_edge_fn` must apply the write atomically:
/// `StoreError::Missing` if a `degree` key is absent, else `StoreError::Conflict` if an
/// `attach` or `indexed` no longer holds, else `StoreError::AlreadyExists` if a `put` key exists; nothing
/// is written in any case.
///
/// An edge of a tree that `trees` declares attaches its child end under its parent end there,
/// in the same transaction: first both vertices are read with `get_vertices_fn` (only then),
/// strongly consistent: a stale read refuses what it does not see yet.
/// The child must have no parent ([`GraphError::TreeParentExists`]) and no children
/// ([`GraphError::TreeHasChildren`]) in that tree, and differ from the parent
/// ([`GraphError::TreeLoop`], refused before any storage call). The write holds only if what
/// was read still holds, else [`GraphError::Conflict`]: read again and retry. A vertex may be at
/// most 96 levels below its root ([`GraphError::TransactionTooLarge`], refused after the read).
/// There is no backfill: an edge added without its tree declared is not in the tree.
pub async fn add_edge<G, GF, F, Fut>(
    edge: &Edge,
    properties: &Properties,
    trees: &Trees,
    get_vertices_fn: G,
    put_edge_fn: F,
) -> Result<(), GraphError>
where
    G: FnOnce(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
    F: FnOnce(EdgeWrite) -> Fut,
    Fut: Future<Output = Result<(), StoreError>>,
{
    let no_edges = |_| std::future::ready(Ok(Vec::new()));
    let no_reindex = |_| std::future::ready(Ok(()));
    let no_ulid = || unreachable!("only an attach in the path-indexed tree takes a ULID");
    add_edge_indexed(
        edge,
        properties,
        trees,
        None,
        get_vertices_fn,
        no_edges,
        put_edge_fn,
        no_reindex,
        no_ulid,
    )
    .await
}

/// [`add_edge`] where the tree `index` names is indexed by path: an attach there writes no
/// closure item, so it is 4 operations at any depth. The child's path is the parent's as read
/// plus a ULID from `ulid_fn`, so siblings attached at once do not conflict; a parent moved
/// since the read is a [`GraphError::Conflict`]. A path over 1,024 bytes is refused
/// ([`GraphError::PathTooLong`], after the read).
///
/// An edge of a label `index` declares in its `edge_labels` reads its source first, strongly
/// consistent, and its out-edge item carries the source's place in the path-indexed tree (none
/// for a source outside it, a root included); the write holds only if the source is still where
/// it was read, else [`GraphError::Conflict`].
///
/// When `index` declares edge labels, an attach also gives the child's out-edges of those labels
/// their keys: they are read with `query_edges_fn` (strongly consistent, one query per label
/// prefix, none when the child has no edge), and the write holds only if the child's degree is
/// as read and each of them still exists. The edges that fit go in the attach's transaction (96
/// beside the 4 operations of the edge); the rest follow once it is done, with
/// `reindex_edges_fn`, as in [`reindex_out_edges`], and keep their old keys until then. An
/// edge removed in between is left out, and then all the child's declared out-edges are queried
/// and written again (one may have been added in its place before the commit); a child moved
/// again in between is left to that move. If a follow-up fails, the attach stays and [`GraphError::ReindexIncomplete`] names the
/// child: run [`reindex_out_edges`] on it.
#[allow(clippy::too_many_arguments)]
pub async fn add_edge_indexed<G, GF, E, EF, F, Fut, R, RF, U>(
    edge: &Edge,
    properties: &Properties,
    trees: &Trees,
    index: Option<&PathIndex>,
    get_vertices_fn: G,
    query_edges_fn: E,
    put_edge_fn: F,
    reindex_edges_fn: R,
    ulid_fn: U,
) -> Result<(), GraphError>
where
    G: FnOnce(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    F: FnOnce(EdgeWrite) -> Fut,
    Fut: Future<Output = Result<(), StoreError>>,
    R: Fn(EdgeReindex) -> RF,
    RF: Future<Output = Result<(), StoreError>>,
    // Fn, not FnOnce, only to be called in a loop: one tree at most is indexed by path.
    U: Fn() -> Ulid,
{
    let source = vertex_key(&edge.source);
    let roles = tree_roles(edge, trees);
    if let Some((tree, ..)) = roles.first().filter(|_| edge.source == edge.target) {
        return Err(GraphError::TreeLoop((*tree).clone(), edge.source.clone()));
    }
    let declared = index.is_some_and(|i| i.edge_labels.contains(&edge.label));
    let read = match (roles.is_empty(), declared) {
        (true, false) => HashMap::new(),
        // Outside any tree only the source's place is needed.
        (source_only, _) => read_ends(edge, source_only, get_vertices_fn).await?,
    };
    let mut attach = match roles.is_empty() {
        true => Vec::new(),
        false => attaching(edge, &roles, index, &read, &query_edges_fn, &ulid_fn).await?,
    };
    let indexed = match declared {
        true => Some(indexed_edge(edge, &read, &attach)?),
        false => None,
    };
    // The two edge items and two vertex updates, plus one closure item per ancestor; the
    // child's out-edges given keys fill the rest, and those beyond it follow.
    let operations = 4 + attach.iter().map(|a| a.closure.len()).sum::<usize>();
    if !attach.is_empty() && operations > MAX_TRANSACTION {
        return Err(GraphError::TransactionTooLarge(operations));
    }
    let room = MAX_TRANSACTION - operations;
    let later: Vec<EdgeReindex> = (attach.iter_mut())
        .filter_map(|a| {
            let keys = a.index.as_ref().map(|i| &i.keys);
            (a.reindex.as_mut()).map(|r| overflow(r, &a.child, keys, room))
        })
        .collect();
    let write = EdgeWrite {
        put: edge_keys(edge),
        properties: stored(properties),
        degree: degree_changes(edge),
        attach,
        indexed,
    };
    put_edge_fn(write).await.map_err(|e| match e {
        StoreError::AlreadyExists => GraphError::EdgeExists(edge.clone()),
        StoreError::Missing(key) if key == source => GraphError::VertexMissing(edge.source.clone()),
        StoreError::Missing(_) => GraphError::VertexMissing(edge.target.clone()),
        e => storage(e),
    })?;
    followed(edge, index, later, &query_edges_fn, &reindex_edges_fn).await
}

/// Removes `edge`, uncounting it from its vertices' degrees. `delete_edge_fn` must apply the
/// write atomically: `StoreError::Missing` if a `delete` key is absent, else
/// `StoreError::Conflict` if a `detach` no longer holds, writing nothing.
///
/// An edge of a tree that `trees` declares, through which its child end hangs under its parent
/// end there, detaches the child in the same transaction: first the child is read with
/// `get_vertices_fn` (only then), strongly consistent: a stale read that does not show the
/// child attached yet is refused as a conflict. Only a leaf is detached ([`GraphError::TreeHasChildren`]);
/// its ancestors and closure items go and the parent counts one child less. The write holds
/// only if what was read still holds, else [`GraphError::Conflict`]: read again and retry.
pub async fn remove_edge<G, GF, F, Fut>(
    edge: &Edge,
    trees: &Trees,
    get_vertices_fn: G,
    delete_edge_fn: F,
) -> Result<(), GraphError>
where
    G: FnOnce(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
    F: FnOnce(EdgeDelete) -> Fut,
    Fut: Future<Output = Result<(), StoreError>>,
{
    let no_edges = |_| std::future::ready(Ok(Vec::new()));
    let no_reindex = |_| std::future::ready(Ok(()));
    let get = get_vertices_fn;
    remove_edge_indexed(edge, trees, None, get, no_edges, delete_edge_fn, no_reindex).await
}

/// [`remove_edge`] where the tree `index` names is indexed by path: a detach there removes the
/// child's index keys with its ancestors. When `index` declares edge labels, the child's out-edges of those
/// labels lose their keys, read, guarded and split between the transaction and follow-ups with
/// `reindex_edges_fn` as in [`add_edge_indexed`].
pub async fn remove_edge_indexed<G, GF, E, EF, F, Fut, R, RF>(
    edge: &Edge,
    trees: &Trees,
    index: Option<&PathIndex>,
    get_vertices_fn: G,
    query_edges_fn: E,
    delete_edge_fn: F,
    reindex_edges_fn: R,
) -> Result<(), GraphError>
where
    G: FnOnce(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    F: FnOnce(EdgeDelete) -> Fut,
    Fut: Future<Output = Result<(), StoreError>>,
    R: Fn(EdgeReindex) -> RF,
    RF: Future<Output = Result<(), StoreError>>,
{
    let delete = edge_keys(edge);
    let roles = tree_roles(edge, trees);
    let (mut detach, stay) = match roles.is_empty() {
        true => (Vec::new(), Vec::new()),
        false => detaching(edge, &roles, index, get_vertices_fn, &query_edges_fn).await?,
    };
    // As in an attach; a detach deletes no closure item beyond those the attach wrote.
    let operations = 4 + detach.iter().map(|d| d.closure.len()).sum::<usize>();
    if operations > MAX_TRANSACTION {
        return Err(GraphError::TransactionTooLarge(operations));
    }
    let room = MAX_TRANSACTION - operations;
    let later: Vec<EdgeReindex> = (detach.iter_mut())
        .filter_map(|d| (d.reindex.as_mut()).map(|r| overflow(r, &d.child, None, room)))
        .collect();
    let write = EdgeDelete {
        delete: delete.clone(),
        degree: degree_changes(edge),
        detach,
        stay,
    };
    delete_edge_fn(write).await.map_err(|e| match e {
        StoreError::Missing(key) if delete.contains(&key) => GraphError::EdgeMissing(edge.clone()),
        e => storage(e),
    })?;
    followed(edge, index, later, &query_edges_fn, &reindex_edges_fn).await
}

/// Sets (`Some`) or removes (`None`) properties of `edge` on both its items. There is no read:
/// each property is written on its own, so concurrent updates of different properties all
/// survive. `update_edge_fn` must apply the write atomically: `StoreError::Missing` if a key
/// is absent, writing nothing. Vertex degrees and revisions are untouched.
pub async fn update_edge<F, Fut>(
    edge: &Edge,
    changes: &BTreeMap<PropertyKey, Option<Value>>,
    update_edge_fn: F,
) -> Result<(), GraphError>
where
    F: FnOnce(EdgeUpdate) -> Fut,
    Fut: Future<Output = Result<(), StoreError>>,
{
    let keys = edge_keys(edge);
    let write = EdgeUpdate {
        keys: keys.clone(),
        changes: (changes.iter())
            .map(|(k, value)| (k.as_str().to_owned(), value.clone()))
            .collect(),
    };
    update_edge_fn(write).await.map_err(|e| match e {
        StoreError::Missing(key) if keys.contains(&key) => GraphError::EdgeMissing(edge.clone()),
        e => storage(e),
    })
}

fn edge_keys(edge: &Edge) -> [Key; 2] {
    [
        edge_key(Direction::Out, edge),
        edge_key(Direction::In, edge),
    ]
}

/// How much `edge` counts in each of its vertices' degrees.
fn degree_changes(edge: &Edge) -> Vec<(Key, u64)> {
    let source = vertex_key(&edge.source);
    let target = vertex_key(&edge.target);
    // A self-loop counts twice in one update; DynamoDB refuses two operations on one item.
    if source == target {
        vec![(source, 2)]
    } else {
        vec![(source, 1), (target, 1)]
    }
}

/// The declared trees `edge` belongs to, each with its parent and its child end.
fn tree_roles<'a>(
    edge: &'a Edge,
    trees: &'a Trees,
) -> Vec<(&'a TreeName, &'a VertexId, &'a VertexId)> {
    (trees.iter())
        .filter(|(_, tree)| tree.edges.contains(&edge.label))
        .map(|(name, tree)| match tree.parent {
            Parent::Source => (name, &edge.source, &edge.target),
            Parent::Target => (name, &edge.target, &edge.source),
        })
        .collect()
}

/// The ancestors of `id` in `tree` as stored, root-most first.
fn ancestors_in(
    id: &VertexId,
    record: &Record,
    tree: &TreeName,
) -> Result<Vec<VertexId>, GraphError> {
    let place = record.trees.get(tree.as_str());
    (place.into_iter().flat_map(|p| &p.ancestors))
        .map(|a| VertexId::parse(a).map_err(|_| GraphError::CorruptVertex(id.clone())))
        .collect()
}

/// Both ends of `edge` that exist, or its source alone, read in one call (a self-loop's
/// vertex once).
async fn read_ends<G, GF>(
    edge: &Edge,
    source_only: bool,
    get_vertices_fn: G,
) -> Result<HashMap<Key, Record>, GraphError>
where
    G: FnOnce(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
{
    let mut keys = vec![vertex_key(&edge.source)];
    if !source_only && edge.target != edge.source {
        keys.push(vertex_key(&edge.target));
    }
    Ok(get_vertices_fn(keys)
        .await
        .map_err(storage)?
        .into_iter()
        .collect())
}

/// The index part of a write of `edge`, whose label the path index declares: its source's keys
/// as `read`, and the edge's keys from them, or from an `attach` that places the source now.
fn indexed_edge(
    edge: &Edge,
    read: &HashMap<Key, Record>,
    attach: &[Attach],
) -> Result<IndexedEdge, GraphError> {
    let source = vertex_key(&edge.source);
    let record = (read.get(&source)).ok_or(GraphError::VertexMissing(edge.source.clone()))?;
    let placed = (attach.iter().filter(|a| a.child == source)).find_map(|a| a.index.as_ref());
    let keys = placed.map(|i| &i.keys).or(record.position.keys.as_ref());
    Ok(IndexedEdge {
        keys: keys.map(|k| edge_index_keys(k, edge)).transpose()?,
        source,
        read: record.position.keys.clone(),
    })
}

/// `edge`'s keys in the labels index, its source having `keys`.
fn edge_index_keys(keys: &IndexKeys, edge: &Edge) -> Result<EdgeIndexKeys, GraphError> {
    let corrupt = || GraphError::CorruptVertex(edge.source.clone());
    let head = head_of_subtree(&keys.subtree).ok_or_else(corrupt)?;
    Ok(EdgeIndexKeys {
        labels: edge_partition(&head, &edge.label),
        path: keys.path.clone(),
    })
}

/// The attachments of `edge`'s child end under its parent end, one per tree in `roles`, from
/// the `read` of both vertices; refused if a child has a parent or children there.
async fn attaching<E, EF, U>(
    edge: &Edge,
    roles: &[(&TreeName, &VertexId, &VertexId)],
    index: Option<&PathIndex>,
    read: &HashMap<Key, Record>,
    query_edges_fn: &E,
    ulid_fn: &U,
) -> Result<Vec<Attach>, GraphError>
where
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    U: Fn() -> Ulid,
{
    let record = |id: &VertexId| {
        read.get(&vertex_key(id))
            .ok_or(GraphError::VertexMissing(id.clone()))
    };
    record(&edge.source)?;
    record(&edge.target)?;
    let mut attach = Vec::new();
    for (tree, parent, child) in roles {
        let (child_record, tree) = (record(child)?, *tree);
        if !ancestors_in(child, child_record, tree)?.is_empty() {
            return Err(GraphError::TreeParentExists(tree.clone(), (*child).clone()));
        }
        if child_record
            .trees
            .get(tree.as_str())
            .is_some_and(|p| p.children > 0)
        {
            return Err(GraphError::TreeHasChildren(tree.clone(), (*child).clone()));
        }
        let label = Label::parse(&child_record.label)
            .map_err(|_| GraphError::CorruptVertex((*child).clone()))?;
        let mut ancestors = ancestors_in(parent, record(parent)?, tree)?;
        ancestors.push((*parent).clone());
        let (index, reindex) = match index.filter(|i| i.tree == *tree) {
            Some(i) => {
                let indexed = indexed(i, record(parent)?, &ancestors, &label, child, ulid_fn())?;
                let keys = Some(&indexed.keys);
                // The edge added here gets its keys from its put; re-indexing it too would be
                // a second operation on its item when it already exists.
                let added = edge_key(Direction::Out, edge);
                let reindex =
                    reindexing(i, child, child_record, keys, Some(&added), query_edges_fn);
                let reindex = reindex.await?;
                (Some(indexed), reindex)
            }
            None => (None, None),
        };
        let closure = match index {
            Some(_) => Vec::new(),
            None => closure_items(tree, &ancestors, &label, child),
        };
        attach.push(Attach {
            tree: tree.as_str().to_owned(),
            parent: vertex_key(parent),
            child: vertex_key(child),
            label: label.as_str().to_owned(),
            ancestors: ancestors.iter().map(|a| a.as_str().to_owned()).collect(),
            closure,
            index,
            reindex,
        });
    }
    Ok(attach)
}

/// The index keys of `child`, labelled `label`, with the path component `ulid` under the
/// vertex `parent` as read, the last of `ancestors`.
fn indexed(
    index: &PathIndex,
    parent: &Record,
    ancestors: &[VertexId],
    label: &Label,
    child: &VertexId,
    ulid: Ulid,
) -> Result<Indexed, GraphError> {
    let above = &ancestors[ancestors.len() - 1];
    let parent_path = parent.position.keys.as_ref().map(|k| &k.path);
    let path = TreePath::below(parent_path, ulid);
    if path.as_str().len() > MAX_PATH {
        return Err(GraphError::PathTooLong(path.as_str().len()));
    }
    // The ancestor at the partition depth heads the child's partition; at or above that depth
    // the child heads its own.
    let head = ancestors.get(index.partition_depth).unwrap_or(child);
    Ok(Indexed {
        above: parent_path.cloned(),
        keys: IndexKeys {
            path,
            subtree: subtree_partition(head),
            labels: label_partition(head, label),
            children: children_partition(above),
            sibling: children_sort(label, child),
        },
    })
}

/// The out-edges of `child`, as `record`ed, of the labels `index` declares, but `skip`, each
/// with the keys it gets from the child's `keys` (`None`: it loses them); `None` when the
/// index declares no edge label. Read strongly, one query per label prefix, none when the child
/// has no edge item.
// shortcut: the child's degree as read guards against edges added or removed since, but not
// against one added and another removed; give edge writes a revision if that ever matters.
async fn reindexing<E, EF>(
    index: &PathIndex,
    child: &VertexId,
    record: &Record,
    keys: Option<&IndexKeys>,
    skip: Option<&Key>,
    query_edges_fn: &E,
) -> Result<Option<Reindex>, GraphError>
where
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
{
    if index.edge_labels.is_none() {
        return Ok(None);
    }
    let edges = match record.degree {
        0 => Vec::new(),
        _ => declared_out_edges(index, child, keys, skip, query_edges_fn).await?,
    };
    Ok(Some(Reindex {
        degree: record.degree,
        edges,
    }))
}

/// The out-edges of `child` of the labels `index` declares, but `skip`, each with the keys it
/// gets from the child's `keys` (`None`: it loses them). Read strongly, one query per label
/// prefix.
async fn declared_out_edges<E, EF>(
    index: &PathIndex,
    child: &VertexId,
    keys: Option<&IndexKeys>,
    skip: Option<&Key>,
    query_edges_fn: &E,
) -> Result<Vec<(Key, Option<EdgeIndexKeys>)>, GraphError>
where
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
{
    let labels = &index.edge_labels;
    let prefixes = labels.prefixes(Direction::Out, child);
    let found = futures_util::future::try_join_all(prefixes.into_iter().map(query_edges_fn));
    let mut edges = Vec::new();
    for item in found.await.map_err(storage)?.into_iter().flatten() {
        let edge = edge_of(Direction::Out, item.key.clone())?;
        if labels.contains(&edge.label) && Some(&item.key) != skip {
            let keys = keys.map(|k| edge_index_keys(k, &edge)).transpose()?;
            edges.push((item.key, keys));
        }
    }
    Ok(edges)
}

/// Gives `vertex`'s out-edges of the labels `index` declares the keys in the labels index that
/// its place in the path-indexed tree gives them now, or takes them away when it has none: the
/// repair after [`GraphError::ReindexIncomplete`]. The vertex is read with `get_vertex_fn` and
/// its edges with `query_edges_fn` (one query per label prefix, none without edges), both
/// strongly consistent; the edges are written with `reindex_edges_fn` in chunks of 99, each
/// holding only if the vertex is still where it was read, else [`GraphError::Conflict`]: read
/// again and retry. An edge removed since the read is left out.
pub async fn reindex_out_edges<G, GF, E, EF, R, RF>(
    vertex: &VertexId,
    index: &PathIndex,
    get_vertex_fn: G,
    query_edges_fn: E,
    reindex_edges_fn: R,
) -> Result<(), GraphError>
where
    G: FnOnce(Key) -> GF,
    GF: Future<Output = Result<Option<Record>, StoreError>>,
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    R: Fn(EdgeReindex) -> RF,
    RF: Future<Output = Result<(), StoreError>>,
{
    let source = vertex_key(vertex);
    let record = get_vertex_fn(source.clone()).await.map_err(storage)?;
    let record = record.ok_or_else(|| GraphError::VertexMissing(vertex.clone()))?;
    let keys = record.position.keys.as_ref();
    let found = reindexing(index, vertex, &record, keys, None, &query_edges_fn).await?;
    let write = EdgeReindex {
        source,
        keys: keys.cloned(),
        edges: found.map(|r| r.edges).unwrap_or_default(),
    };
    in_chunks(&write, &reindex_edges_fn)
        .await
        .map(|_| ())
        .map_err(|e| match e {
            StoreError::Moved => GraphError::Conflict,
            e => storage(e),
        })
}

/// Applies `write` in chunks of 99 edges, each holding only while its source is still at
/// `write.keys` (`StoreError::Moved` once it is not). An edge gone since is left out, and
/// then the result is `true`; a chunk cancelled by a concurrent transaction is sent again, at
/// most twice. One chunk after another: DynamoDB cancels transactions that run
/// at once on one item, and every chunk checks the source.
async fn in_chunks<R, RF>(write: &EdgeReindex, reindex_edges_fn: &R) -> Result<bool, StoreError>
where
    R: Fn(EdgeReindex) -> RF,
    RF: Future<Output = Result<(), StoreError>>,
{
    let mut left_out = false;
    for chunk in write.edges.chunks(REINDEX_CHUNK) {
        let (mut chunk, mut conflicts) = (chunk.to_vec(), 0);
        while !chunk.is_empty() {
            let part = EdgeReindex {
                edges: chunk.clone(),
                ..write.clone()
            };
            match reindex_edges_fn(part).await {
                Ok(()) => break,
                Err(StoreError::Missing(gone)) if chunk.iter().any(|(k, _)| *k == gone) => {
                    chunk.retain(|(k, _)| *k != gone);
                    left_out = true;
                }
                Err(StoreError::Conflict) if conflicts < CONFLICT_RETRIES => conflicts += 1,
                Err(e) => return Err(e),
            }
        }
    }
    Ok(left_out)
}

/// Leaves in `reindex` the edges that fit in `room` operations and returns the rest, out-edges
/// of `source` getting the keys of its place `keys`, as a write of their own.
fn overflow(
    reindex: &mut Reindex,
    source: &Key,
    keys: Option<&IndexKeys>,
    room: usize,
) -> EdgeReindex {
    let rest = reindex.edges.split_off(room.min(reindex.edges.len()));
    EdgeReindex {
        source: source.clone(),
        keys: keys.cloned(),
        edges: rest,
    }
}

/// Re-indexes the out-edges the transaction of `edge`'s attach or detach had no room for, once
/// it is done. An edge gone since the read may have been swapped for one the degree guard did
/// not catch, so then all the child's declared out-edges are queried and written again. A
/// source moved again since is left to that move, which re-indexes all its edges.
async fn followed<E, EF, R, RF>(
    edge: &Edge,
    index: Option<&PathIndex>,
    later: Vec<EdgeReindex>,
    query_edges_fn: &E,
    reindex_edges_fn: &R,
) -> Result<(), GraphError>
where
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    R: Fn(EdgeReindex) -> RF,
    RF: Future<Output = Result<(), StoreError>>,
{
    let Some(index) = index else {
        return Ok(());
    };
    for write in later {
        let source = vertex_key(&edge.source) == write.source;
        let child = if source { &edge.source } else { &edge.target };
        let again = async || {
            let keys = write.keys.as_ref();
            let edges = declared_out_edges(index, child, keys, None, query_edges_fn).await?;
            let all = EdgeReindex {
                edges,
                ..write.clone()
            };
            settled(in_chunks(&all, reindex_edges_fn).await)
        };
        let done = match in_chunks(&write, reindex_edges_fn).await {
            Ok(true) => again().await,
            first => settled(first),
        };
        if let Err(e) = done {
            return Err(GraphError::ReindexIncomplete(child.clone(), Box::new(e)));
        }
    }
    Ok(())
}

/// A follow-up's outcome: done, or stopped by a later move of its source, or failed.
fn settled(result: Result<bool, StoreError>) -> Result<(), GraphError> {
    match result {
        Ok(_) | Err(StoreError::Moved) => Ok(()),
        Err(e) => Err(storage(e)),
    }
}

/// The closure items recording `child`, labelled `label`, below each of its `ancestors`.
fn closure_items(
    tree: &TreeName,
    ancestors: &[VertexId],
    label: &Label,
    child: &VertexId,
) -> Vec<Key> {
    let depth = ancestors.len();
    (ancestors.iter().enumerate())
        .map(|(i, ancestor)| closure_key(tree, ancestor, label, depth - i, child))
        .collect()
}

/// The detachments of the children in `roles` that hang under their parent through this edge,
/// and the stays of those that do not, from one read of the children; refused if a child to
/// detach has children.
async fn detaching<G, GF, E, EF>(
    edge: &Edge,
    roles: &[(&TreeName, &VertexId, &VertexId)],
    index: Option<&PathIndex>,
    get_vertices_fn: G,
    query_edges_fn: &E,
) -> Result<(Vec<Detach>, Vec<Stay>), GraphError>
where
    G: FnOnce(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
{
    let children: BTreeSet<&VertexId> = roles.iter().map(|(_, _, child)| *child).collect();
    let keys = children.iter().map(|id| vertex_key(id)).collect();
    let read: HashMap<Key, Record> = get_vertices_fn(keys)
        .await
        .map_err(storage)?
        .into_iter()
        .collect();
    let (mut detach, mut stay) = (Vec::new(), Vec::new());
    for (tree, parent, child) in roles {
        let record = read.get(&vertex_key(child));
        let ancestors = match record {
            Some(record) => ancestors_in(child, record, tree)?,
            None => Vec::new(),
        };
        // An edge added without this tree declared is not in it, nor is a missing child's (the
        // delete reports it missing); the write checks the child has not been attached since.
        let Some(record) = record.filter(|_| ancestors.last() == Some(*parent)) else {
            stay.push(Stay {
                tree: tree.as_str().to_owned(),
                child: vertex_key(child),
                ancestors: ancestors.iter().map(|a| a.as_str().to_owned()).collect(),
            });
            continue;
        };
        if record
            .trees
            .get(tree.as_str())
            .is_some_and(|p| p.children > 0)
        {
            return Err(GraphError::TreeHasChildren(
                (*tree).clone(),
                (*child).clone(),
            ));
        }
        let label =
            Label::parse(&record.label).map_err(|_| GraphError::CorruptVertex((*child).clone()))?;
        let path_index = index.filter(|i| i.tree == **tree);
        // The edge removed here is not given keys: it goes.
        let removed = edge_key(Direction::Out, edge);
        let reindex = match path_index {
            Some(i) => reindexing(i, child, record, None, Some(&removed), query_edges_fn).await?,
            None => None,
        };
        let indexed = path_index.is_some();
        detach.push(Detach {
            tree: tree.as_str().to_owned(),
            parent: vertex_key(parent),
            child: vertex_key(child),
            label: label.as_str().to_owned(),
            closure: match indexed {
                true => Vec::new(),
                false => closure_items(tree, &ancestors, &label, child),
            },
            ancestors: ancestors.iter().map(|a| a.as_str().to_owned()).collect(),
            indexed,
            reindex,
        });
    }
    Ok((detach, stay))
}

/// `vertex`'s edges in `direction`, of one label or all, with their properties.
/// `query_edges_fn` returns every edge item in the partition whose sort key starts with the prefix.
pub async fn edges<F, Fut>(
    direction: Direction,
    vertex: &VertexId,
    label: Option<&Label>,
    query_edges_fn: F,
) -> Result<Vec<EdgeWithProperties>, GraphError>
where
    F: FnOnce(Key) -> Fut,
    Fut: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
{
    edges_under(
        direction,
        edge_prefix(direction, vertex, label),
        query_edges_fn,
    )
    .await
}

/// The edges in `direction` whose items lie under `prefix`, one query.
pub(crate) async fn edges_under<F, Fut>(
    direction: Direction,
    prefix: Key,
    query_edges_fn: F,
) -> Result<Vec<EdgeWithProperties>, GraphError>
where
    F: FnOnce(Key) -> Fut,
    Fut: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
{
    query_edges_fn(prefix)
        .await
        .map_err(storage)?
        .into_iter()
        .map(|item| edge_with_properties(direction, item))
        .collect()
}

/// The edge an item read in `direction` stands for, with its properties.
pub(crate) fn edge_with_properties(
    direction: Direction,
    item: EdgeItem,
) -> Result<EdgeWithProperties, GraphError> {
    let edge = edge_of(direction, item.key)?;
    let corrupt = |_| GraphError::CorruptEdge(edge.clone());
    let properties = (item.properties.into_iter())
        .map(|(k, v)| Ok((PropertyKey::parse(&k).map_err(corrupt)?, v)))
        .collect::<Result<_, GraphError>>()?;
    Ok(EdgeWithProperties { edge, properties })
}

fn edge_of(direction: Direction, key: Key) -> Result<Edge, GraphError> {
    edge_from_key(direction, &key).ok_or(GraphError::CorruptKey(key))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicU64, Ordering};

    use crate::domain::{IndexKind, Labels, Tree};
    use crate::keys::KeyRange;
    use crate::traversal::{Traversal, ids};

    fn changes_of(changes: &[(&str, Option<Value>)]) -> BTreeMap<PropertyKey, Option<Value>> {
        changes
            .iter()
            .map(|(k, v)| (PropertyKey::parse(k).unwrap(), v.clone()))
            .collect()
    }

    fn key(k: &str) -> PropertyKey {
        PropertyKey::parse(k).unwrap()
    }

    /// An item as the fake stores it.
    // Test-sized stores: a vertex item's size does not matter here.
    #[allow(clippy::large_enum_variant)]
    #[derive(Debug, Clone, PartialEq, Eq)]
    enum Item {
        Vertex(Record),
        Edge(BTreeMap<String, Value>),
        Index,
        Closure,
    }

    /// A creation stamp no earlier write was given, as storage makes one.
    fn stamp() -> String {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        NEXT.fetch_add(1, Ordering::Relaxed).to_string()
    }

    /// Items by key.
    #[derive(Default)]
    struct Store(RefCell<BTreeMap<Key, Item>>);

    impl Store {
        async fn put_vertex(&self, write: VertexWrite) -> Result<(), StoreError> {
            let mut items = self.0.borrow_mut();
            if items.contains_key(&write.key) {
                return Err(StoreError::AlreadyExists);
            }
            let (key, record, index) = write.record(stamp());
            items.insert(key, Item::Vertex(record));
            items.extend(index.into_iter().map(|k| (k, Item::Index)));
            Ok(())
        }

        async fn update_vertex(&self, write: VertexUpdate) -> Result<(), StoreError> {
            let mut items = self.0.borrow_mut();
            let Some(Item::Vertex(record)) = items.get_mut(&write.key) else {
                return Err(StoreError::Missing(write.key));
            };
            if record.revision != write.revision || record.born != write.born {
                return Err(StoreError::Conflict);
            }
            for (name, value) in write.changes {
                match value {
                    Some(value) => record.properties.insert(name, value),
                    None => record.properties.remove(&name),
                };
            }
            record.revision += 1;
            for k in write.delete {
                items.remove(&k);
            }
            items.extend(write.put.into_iter().map(|k| (k, Item::Index)));
            Ok(())
        }

        async fn delete_vertex(&self, write: VertexDelete) -> Result<(), StoreError> {
            let mut items = self.0.borrow_mut();
            let Some(Item::Vertex(record)) = items.get(&write.key) else {
                return Err(StoreError::Missing(write.key));
            };
            if record.revision != write.revision || record.born != write.born {
                return Err(StoreError::Conflict);
            }
            if record.degree != 0 {
                return Err(StoreError::HasEdges);
            }
            items.remove(&write.key);
            for k in write.index {
                items.remove(&k);
            }
            Ok(())
        }

        async fn delete(&self, id: &str, indexes: &Indexes) -> Result<(), GraphError> {
            let get = |k| self.get_vertex(k);
            delete_vertex(&v(id), indexes, get, |w| self.delete_vertex(w)).await
        }

        async fn get_vertex(&self, key: Key) -> Result<Option<Record>, StoreError> {
            Ok(match self.0.borrow().get(&key) {
                Some(Item::Vertex(record)) => Some(record.clone()),
                _ => None,
            })
        }

        async fn get_vertices(&self, keys: Vec<Key>) -> Result<Vec<(Key, Record)>, StoreError> {
            let items = self.0.borrow();
            let vertex = |key: Key| match items.get(&key) {
                Some(Item::Vertex(record)) => Some((key, record.clone())),
                _ => None,
            };
            Ok(keys.into_iter().filter_map(vertex).collect())
        }

        async fn get_edges(&self, keys: Vec<Key>) -> Result<Vec<EdgeItem>, StoreError> {
            let items = self.0.borrow();
            let edge = |key: Key| match items.get(&key) {
                Some(Item::Edge(properties)) => Some(EdgeItem {
                    key,
                    properties: properties.clone(),
                }),
                _ => None,
            };
            Ok(keys.into_iter().filter_map(edge).collect())
        }

        async fn put_edge(&self, write: EdgeWrite) -> Result<(), StoreError> {
            let mut items = self.0.borrow_mut();
            let vertex = |k| matches!(items.get(k), Some(Item::Vertex(_)));
            if let Some((missing, _)) = write.degree.iter().find(|(k, _)| !vertex(k)) {
                return Err(StoreError::Missing(missing.clone()));
            }
            for a in &write.attach {
                let (child, parent) = (
                    place(&items, &a.child, &a.tree),
                    place(&items, &a.parent, &a.tree),
                );
                let above = &a.ancestors[..a.ancestors.len() - 1];
                if !child.ancestors.is_empty() || child.children > 0 || parent.ancestors != above {
                    return Err(StoreError::Conflict);
                }
                if label(&items, &a.child) != a.label {
                    return Err(StoreError::Conflict);
                }
            }
            if write.put.iter().any(|k| items.contains_key(k)) {
                return Err(StoreError::AlreadyExists);
            }
            for (k, n) in write.degree {
                record(items.get_mut(&k)).degree += n;
            }
            items.extend(write.put.map(|k| (k, Item::Edge(write.properties.clone()))));
            for a in write.attach {
                let child = &mut record(items.get_mut(&a.child)).trees;
                child.entry(a.tree.clone()).or_default().ancestors = a.ancestors;
                let parent = &mut record(items.get_mut(&a.parent)).trees;
                parent.entry(a.tree).or_default().children += 1;
                items.extend(a.closure.into_iter().map(|k| (k, Item::Closure)));
            }
            Ok(())
        }

        async fn update_edge(&self, write: EdgeUpdate) -> Result<(), StoreError> {
            let mut items = self.0.borrow_mut();
            let edge = |k| matches!(items.get(k), Some(Item::Edge(_)));
            if let Some(missing) = write.keys.iter().find(|k| !edge(k)) {
                return Err(StoreError::Missing(missing.clone()));
            }
            for k in &write.keys {
                let Some(Item::Edge(properties)) = items.get_mut(k) else {
                    unreachable!("checked above")
                };
                for (name, value) in &write.changes {
                    match value {
                        Some(value) => properties.insert(name.clone(), value.clone()),
                        None => properties.remove(name),
                    };
                }
            }
            Ok(())
        }

        async fn delete_edge(&self, write: EdgeDelete) -> Result<(), StoreError> {
            let mut items = self.0.borrow_mut();
            if let Some(missing) = write.delete.iter().find(|k| !items.contains_key(k)) {
                return Err(StoreError::Missing(missing.clone()));
            }
            let vertex = |k| matches!(items.get(k), Some(Item::Vertex(_)));
            if let Some((missing, _)) = write.degree.iter().find(|(k, _)| !vertex(k)) {
                return Err(StoreError::Missing(missing.clone()));
            }
            for d in &write.detach {
                let child = place(&items, &d.child, &d.tree);
                if child.ancestors != d.ancestors || child.children > 0 {
                    return Err(StoreError::Conflict);
                }
                if label(&items, &d.child) != d.label {
                    return Err(StoreError::Conflict);
                }
            }
            for s in &write.stay {
                if place(&items, &s.child, &s.tree).ancestors != s.ancestors {
                    return Err(StoreError::Conflict);
                }
            }
            for (k, n) in write.degree {
                record(items.get_mut(&k)).degree -= n;
            }
            for k in write.delete {
                items.remove(&k);
            }
            for d in write.detach {
                let child = &mut record(items.get_mut(&d.child)).trees;
                child.entry(d.tree.clone()).or_default().ancestors.clear();
                let parent = &mut record(items.get_mut(&d.parent)).trees;
                parent.entry(d.tree).or_default().children -= 1;
                for k in d.closure {
                    items.remove(&k);
                }
            }
            Ok(())
        }

        async fn query_prefix(&self, prefix: Key) -> Result<Vec<Key>, StoreError> {
            let items = self.0.borrow();
            Ok(items
                .keys()
                .filter(|k| k.pk == prefix.pk && k.sk.starts_with(&prefix.sk))
                .cloned()
                .collect())
        }

        async fn query_edges(&self, prefix: Key) -> Result<Vec<EdgeItem>, StoreError> {
            let items = self.0.borrow();
            let edge = |(key, item): (&Key, &Item)| match item {
                Item::Edge(properties) => Some(EdgeItem {
                    key: key.clone(),
                    properties: properties.clone(),
                }),
                _ => None,
            };
            Ok(items
                .iter()
                .filter(|(k, _)| k.pk == prefix.pk && k.sk.starts_with(&prefix.sk))
                .filter_map(edge)
                .collect())
        }

        async fn query_range(&self, range: KeyRange) -> Result<Vec<Key>, StoreError> {
            let items = self.0.borrow();
            Ok(items
                .keys()
                .filter(|k| k.pk == range.pk)
                .filter(|k| range.from.as_ref().is_none_or(|from| k.sk >= *from))
                .filter(|k| range.to.as_ref().is_none_or(|to| k.sk <= *to))
                .cloned()
                .collect())
        }

        /// The ids a traversal ends on, sorted: result order is unspecified.
        async fn found(&self, traversal: Result<Traversal, GraphError>) -> Vec<VertexId> {
            let edges = |k| self.query_edges(k);
            let get = |keys| self.get_vertices(keys);
            let query = |k| self.query_prefix(k);
            let range = |r| self.query_range(r);
            let edge_items = |keys| self.get_edges(keys);
            let found = ids(
                &traversal.unwrap(),
                edges,
                get,
                edge_items,
                query,
                crate::traversal::no_tree_index,
                range,
            )
            .await;
            let mut found = found.unwrap();
            found.sort();
            found
        }

        async fn update(
            &self,
            id: &str,
            changes: &[(&str, Option<Value>)],
            indexes: &Indexes,
        ) -> Result<(), GraphError> {
            update_vertex(
                &v(id),
                &changes_of(changes),
                indexes,
                |k| self.get_vertex(k),
                |w| self.update_vertex(w),
            )
            .await
        }

        async fn add_vertex(&self, vertex: &Vertex) -> Result<(), GraphError> {
            self.add_indexed(vertex, &[]).await
        }

        async fn add_indexed(&self, vertex: &Vertex, indexed: &[&str]) -> Result<(), GraphError> {
            let indexed = indexed
                .iter()
                .map(|k| (PropertyKey::parse(k).unwrap(), IndexKind::Equality))
                .collect();
            self.add_declared(vertex, &indexed).await
        }

        async fn add_declared(&self, vertex: &Vertex, indexes: &Indexes) -> Result<(), GraphError> {
            add_vertex(vertex, indexes, |write| self.put_vertex(write)).await
        }

        fn has_item(&self, pk: &str, sk: &str) -> bool {
            let key = Key {
                pk: pk.into(),
                sk: sk.into(),
            };
            self.0.borrow().contains_key(&key)
        }

        fn degree(&self, id: &str) -> u64 {
            let mut items = self.0.borrow_mut();
            record(items.get_mut(&vertex_key(&v(id)))).degree
        }

        async fn vertex(&self, id: &str) -> Option<Vertex> {
            get_vertex(&v(id), |k| self.get_vertex(k)).await.unwrap()
        }

        async fn add(&self, source: &str, label: &str, target: &str) -> Result<(), GraphError> {
            self.add_with(source, label, target, &[]).await
        }

        async fn add_with(
            &self,
            source: &str,
            label: &str,
            target: &str,
            properties: &[(&str, Value)],
        ) -> Result<(), GraphError> {
            self.add_in(
                &Trees::new(),
                &edge(source, label, target),
                &props(properties),
            )
            .await
        }

        async fn add_in(
            &self,
            trees: &Trees,
            e: &Edge,
            properties: &Properties,
        ) -> Result<(), GraphError> {
            let get = |keys| self.get_vertices(keys);
            add_edge(e, properties, trees, get, |write| self.put_edge(write)).await
        }

        /// Adds the edge with the trees of [`trees`] declared.
        async fn attach(&self, source: &str, label: &str, target: &str) -> Result<(), GraphError> {
            self.add_in(&trees(), &edge(source, label, target), &Properties::new())
                .await
        }

        /// The place of `id` in `tree`: its ancestors, root-most first, and its child count.
        fn place(&self, id: &str, tree: &str) -> (Vec<String>, u64) {
            let p = place(&self.0.borrow(), &vertex_key(&v(id)), tree);
            (p.ancestors, p.children)
        }

        /// Every closure item, as "tree ancestor: sort key", sorted.
        fn closure(&self) -> Vec<String> {
            let items = self.0.borrow();
            let closure = items.iter().filter(|(_, item)| **item == Item::Closure);
            closure
                .map(|(k, _)| format!("{}: {}", &k.pk[2..], k.sk))
                .collect()
        }

        async fn update_e(
            &self,
            source: &str,
            label: &str,
            target: &str,
            changes: &[(&str, Option<Value>)],
        ) -> Result<(), GraphError> {
            let e = edge(source, label, target);
            update_edge(&e, &changes_of(changes), |w| self.update_edge(w)).await
        }

        async fn remove(&self, source: &str, label: &str, target: &str) -> Result<(), GraphError> {
            self.remove_in(&Trees::new(), source, label, target).await
        }

        async fn remove_in(
            &self,
            trees: &Trees,
            source: &str,
            label: &str,
            target: &str,
        ) -> Result<(), GraphError> {
            let get = |keys| self.get_vertices(keys);
            remove_edge(&edge(source, label, target), trees, get, |write| {
                self.delete_edge(write)
            })
            .await
        }

        /// Removes the edge with the trees of [`trees`] declared.
        async fn detach(&self, source: &str, label: &str, target: &str) -> Result<(), GraphError> {
            self.remove_in(&trees(), source, label, target).await
        }

        async fn edges(
            &self,
            direction: Direction,
            vertex: &str,
            label: Option<&str>,
        ) -> Vec<Edge> {
            let found = self.edges_with(direction, vertex, label).await;
            found.into_iter().map(|e| e.edge).collect()
        }

        /// A vertex's edges with their properties, sorted by edge: result order is unspecified.
        async fn edges_with(
            &self,
            direction: Direction,
            vertex: &str,
            label: Option<&str>,
        ) -> Vec<EdgeWithProperties> {
            let label = label.map(|l| Label::parse(l).unwrap());
            let mut found = edges(direction, &v(vertex), label.as_ref(), |p| {
                self.query_edges(p)
            })
            .await
            .unwrap();
            found.sort_by(|a, b| a.edge.cmp(&b.edge));
            found
        }
    }

    /// The place of the vertex at `key` in `tree`, as the fake stores it.
    fn place(items: &BTreeMap<Key, Item>, key: &Key, tree: &str) -> crate::keys::Place {
        match items.get(key) {
            Some(Item::Vertex(record)) => record.trees.get(tree).cloned().unwrap_or_default(),
            other => panic!("not a vertex item: {other:?}"),
        }
    }

    /// The label of a vertex item the test knows exists.
    fn label<'a>(items: &'a BTreeMap<Key, Item>, key: &Key) -> &'a str {
        match items.get(key) {
            Some(Item::Vertex(record)) => &record.label,
            other => panic!("not a vertex item: {other:?}"),
        }
    }

    /// The record of a vertex item the test knows exists.
    fn record(item: Option<&mut Item>) -> &mut Record {
        match item {
            Some(Item::Vertex(record)) => record,
            other => panic!("not a vertex item: {other:?}"),
        }
    }

    fn v(id: &str) -> VertexId {
        VertexId::parse(id).unwrap()
    }

    fn props(properties: &[(&str, Value)]) -> Properties {
        properties
            .iter()
            .map(|(k, value)| (key(k), value.clone()))
            .collect()
    }

    fn vertex(id: &str, label: &str, properties: &[(&str, Value)]) -> Vertex {
        Vertex {
            id: v(id),
            label: Label::parse(label).unwrap(),
            properties: properties
                .iter()
                .map(|(k, value)| (PropertyKey::parse(k).unwrap(), value.clone()))
                .collect(),
        }
    }

    /// Given a person alice with a name, an age and a flag, when she is read, then she comes back unchanged.
    #[tokio::test]
    async fn a_vertex_is_read_back_with_its_label_and_properties() {
        let store = Store::default();
        let alice = vertex(
            "alice",
            "person",
            &[
                ("name", Value::Str("Alice".into())),
                ("age", Value::Int(42)),
                ("admin", Value::Bool(true)),
            ],
        );
        store.add_vertex(&alice).await.unwrap();

        assert_eq!(store.vertex("alice").await, Some(alice));
    }

    /// Given a new vertex, then it is written with no edge items counted, at revision 0.
    #[tokio::test]
    async fn a_new_vertex_starts_at_degree_and_revision_0() {
        let alice = vertex("alice", "person", &[("age", Value::Int(42))]);
        add_vertex(&alice, &Indexes::new(), |write| async move {
            let (_, record, _) = write.record("s".into());
            assert_eq!((record.degree, record.revision), (0, 0));
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_vertex_that_was_never_added_is_absent() {
        assert_eq!(Store::default().vertex("nobody").await, None);
    }

    /// Given alice exists, when a vertex with her id is added, then it is refused and she is unchanged.
    #[tokio::test]
    async fn adding_an_existing_vertex_is_refused() {
        let store = Store::default();
        let alice = vertex("alice", "person", &[("age", Value::Int(42))]);
        store.add_vertex(&alice).await.unwrap();

        assert_eq!(
            store.add_vertex(&vertex("alice", "robot", &[])).await,
            Err(GraphError::VertexExists(v("alice")))
        );
        assert_eq!(store.vertex("alice").await, Some(alice));
    }

    /// Given age is indexed and name is not, when alice (age 42, name Alice) is added,
    /// then there is an index item for her age and none for her name.
    #[tokio::test]
    async fn a_vertex_is_indexed_by_its_declared_properties_only() {
        let store = Store::default();
        let alice = vertex(
            "alice",
            "person",
            &[
                ("age", Value::Int(42)),
                ("name", Value::Str("Alice".into())),
            ],
        );
        store.add_indexed(&alice, &["age", "height"]).await.unwrap();

        assert!(store.has_item("P#age#I#42", "V#alice"));
        assert_eq!(store.0.borrow().len(), 2);
        assert_eq!(store.vertex("alice").await, Some(alice));
    }

    /// Given alice exists at age 42, when another alice aged 30 is refused,
    /// then no index item for 30 is left behind.
    #[tokio::test]
    async fn a_refused_vertex_leaves_no_index_item() {
        let store = Store::default();
        let alice = vertex("alice", "person", &[("age", Value::Int(42))]);
        store.add_indexed(&alice, &["age"]).await.unwrap();

        let other = vertex("alice", "person", &[("age", Value::Int(30))]);
        assert_eq!(
            store.add_indexed(&other, &["age"]).await,
            Err(GraphError::VertexExists(v("alice")))
        );
        assert!(!store.has_item("P#age#I#30", "V#alice"));
        assert!(store.has_item("P#age#I#42", "V#alice"));
    }

    fn declare(keys: &[(&str, IndexKind)]) -> Indexes {
        keys.iter()
            .map(|(k, kind)| (PropertyKey::parse(k).unwrap(), *kind))
            .collect()
    }

    /// Given age has a range index, name both indexes, height an equality index and admin a
    /// range index, when alice (age 42, name Al, admin true, no height) is added, then she has
    /// an equality item for her name and range items for her age and name; her bool gets none.
    #[tokio::test]
    async fn a_vertex_writes_the_index_items_its_declaration_asks_for() {
        let store = Store::default();
        let alice = vertex(
            "alice",
            "person",
            &[
                ("age", Value::Int(42)),
                ("name", Value::Str("Al".into())),
                ("admin", Value::Bool(true)),
            ],
        );
        let indexes = declare(&[
            ("age", IndexKind::Range),
            ("name", IndexKind::Both),
            ("height", IndexKind::Equality),
            ("admin", IndexKind::Range),
        ]);
        store.add_declared(&alice, &indexes).await.unwrap();

        assert!(store.has_item("P#name#S#Al", "V#alice"));
        assert!(store.has_item("R#age#I", "800000000000002a\0alice"));
        assert!(store.has_item("R#name#S", "Al\0alice"));
        assert_eq!(store.0.borrow().len(), 4);
    }

    /// Given alice exists at age 42 with a range index on age, when another alice aged 30
    /// is refused, then no range item for 30 is left behind.
    #[tokio::test]
    async fn a_refused_vertex_leaves_no_range_item() {
        let store = Store::default();
        let indexes = declare(&[("age", IndexKind::Range)]);
        let alice = vertex("alice", "person", &[("age", Value::Int(42))]);
        store.add_declared(&alice, &indexes).await.unwrap();

        let other = vertex("alice", "person", &[("age", Value::Int(30))]);
        assert_eq!(
            store.add_declared(&other, &indexes).await,
            Err(GraphError::VertexExists(v("alice")))
        );
        assert!(!store.has_item("R#age#I", "800000000000001e\0alice"));
        assert!(store.has_item("R#age#I", "800000000000002a\0alice"));
    }

    /// Given name has a range index, when a vertex whose name contains NUL is added,
    /// then it is refused and nothing is written; with an equality index only, it is accepted.
    #[tokio::test]
    async fn range_indexed_text_may_not_contain_nul() {
        let store = Store::default();
        let odd = vertex("odd", "person", &[("name", Value::Str("a\0b".into()))]);
        for kind in [IndexKind::Range, IndexKind::Both] {
            assert_eq!(
                store.add_declared(&odd, &declare(&[("name", kind)])).await,
                Err(GraphError::NulInRangeText(
                    PropertyKey::parse("name").unwrap()
                ))
            );
            assert!(store.0.borrow().is_empty());
        }
        store.add_indexed(&odd, &["name"]).await.unwrap();
        assert_eq!(store.vertex("odd").await, Some(odd));
    }

    /// Given alice exists with no edges, when her edges are read, then there are none.
    #[tokio::test]
    async fn a_vertex_item_is_not_an_edge() {
        let store = Store::default();
        store
            .add_vertex(&vertex("alice", "person", &[]))
            .await
            .unwrap();

        assert_eq!(store.edges(Direction::Out, "alice", None).await, []);
        assert_eq!(store.edges(Direction::In, "alice", None).await, []);
    }

    #[tokio::test]
    async fn a_stored_vertex_with_an_invalid_label_or_property_key_is_reported() {
        for (label, key) in [("", "age"), ("person", "a#b")] {
            let record = Record {
                label: label.into(),
                properties: [(key.to_owned(), Value::Int(1))].into(),
                degree: 0,
                revision: 0,
                born: String::new(),
                trees: BTreeMap::new(),
                position: crate::keys::Position::default(),
            };
            let got = get_vertex(&v("alice"), |_| async { Ok(Some(record)) }).await;
            assert_eq!(got, Err(GraphError::CorruptVertex(v("alice"))));
        }
    }

    /// A store holding the vertices alice, bob, carol and dave.
    fn people() -> Store {
        let store = Store::default();
        for id in ["alice", "bob", "carol", "dave"] {
            let record = Record {
                label: "person".into(),
                properties: BTreeMap::new(),
                degree: 0,
                revision: 0,
                born: String::new(),
                trees: BTreeMap::new(),
                position: crate::keys::Position::default(),
            };
            store
                .0
                .borrow_mut()
                .insert(vertex_key(&v(id)), Item::Vertex(record));
        }
        store
    }

    fn edge(source: &str, label: &str, target: &str) -> Edge {
        Edge {
            source: v(source),
            label: Label::parse(label).unwrap(),
            target: v(target),
        }
    }

    /// Given alice knows bob, when either end is asked, then the edge is seen from both ends
    /// and only in its own direction.
    #[tokio::test]
    async fn an_edge_is_readable_from_both_ends() {
        let store = people();
        store.add("alice", "knows", "bob").await.unwrap();

        let e = vec![edge("alice", "knows", "bob")];
        assert_eq!(store.edges(Direction::Out, "alice", None).await, e);
        assert_eq!(store.edges(Direction::In, "bob", None).await, e);
        assert_eq!(store.edges(Direction::In, "alice", None).await, []);
        assert_eq!(store.edges(Direction::Out, "bob", None).await, []);
    }

    /// Given edges of labels knows and knowsx, when knows is asked for, then knowsx is not returned.
    #[tokio::test]
    async fn a_label_filter_matches_the_whole_label() {
        let store = people();
        store.add("alice", "knows", "bob").await.unwrap();
        store.add("alice", "knowsx", "carol").await.unwrap();

        assert_eq!(
            store.edges(Direction::Out, "alice", Some("knows")).await,
            [edge("alice", "knows", "bob")]
        );
    }

    /// Given edges of two labels into bob, when in-edges are asked without a label, then both come back.
    #[tokio::test]
    async fn in_edges_without_a_label_cover_every_label() {
        let store = people();
        store.add("alice", "knows", "bob").await.unwrap();
        store.add("carol", "likes", "bob").await.unwrap();
        store.add("bob", "likes", "dave").await.unwrap();

        assert_eq!(
            store.edges(Direction::In, "bob", None).await,
            [edge("alice", "knows", "bob"), edge("carol", "likes", "bob")]
        );
    }

    /// Given alice knows bob, when the same edge is added again, then it is refused and nothing changes.
    #[tokio::test]
    async fn adding_an_existing_edge_is_refused() {
        let store = people();
        store.add("alice", "knows", "bob").await.unwrap();
        let before = store.0.borrow().clone();

        assert_eq!(
            store.add("alice", "knows", "bob").await,
            Err(GraphError::EdgeExists(edge("alice", "knows", "bob")))
        );
        assert_eq!(*store.0.borrow(), before);
    }

    /// Given alice knows bob, when alice likes bob is added, then both edges exist.
    #[tokio::test]
    async fn the_same_pair_may_be_joined_by_different_labels() {
        let store = people();
        store.add("alice", "knows", "bob").await.unwrap();
        store.add("alice", "likes", "bob").await.unwrap();

        assert_eq!(store.edges(Direction::Out, "alice", None).await.len(), 2);
    }

    /// Given bob exists and zed does not, when an edge from or to zed is added,
    /// then it is refused naming zed, and nothing is written.
    #[tokio::test]
    async fn an_edge_needs_both_its_vertices() {
        let store = people();
        let before = store.0.borrow().clone();

        assert_eq!(
            store.add("zed", "knows", "bob").await,
            Err(GraphError::VertexMissing(v("zed")))
        );
        assert_eq!(
            store.add("bob", "knows", "zed").await,
            Err(GraphError::VertexMissing(v("zed")))
        );
        assert_eq!(*store.0.borrow(), before);
    }

    /// Given alice exists, when alice knows alice is added, then her degree is updated once,
    /// by two, and the edge is readable in both directions.
    #[tokio::test]
    async fn a_vertex_may_have_an_edge_to_itself() {
        let store = people();
        let loop_edge = edge("alice", "knows", "alice");
        let read = |keys| store.get_vertices(keys);
        add_edge(
            &loop_edge,
            &Properties::new(),
            &Trees::new(),
            read,
            |write| {
                assert_eq!(write.degree, [(vertex_key(&v("alice")), 2)]);
                store.put_edge(write)
            },
        )
        .await
        .unwrap();

        let expected = vec![loop_edge];
        assert_eq!(store.edges(Direction::Out, "alice", None).await, expected);
        assert_eq!(store.edges(Direction::In, "alice", None).await, expected);
    }

    /// Given alice knows and likes bob, bob knows carol and alice knows alice, then each vertex
    /// counts its edge items: alice 2 + 2 for the loop, bob 3, carol 1, dave 0; no property shows it.
    #[tokio::test]
    async fn a_vertex_counts_its_edge_items() {
        let store = people();
        for (source, label, target) in [
            ("alice", "knows", "bob"),
            ("alice", "likes", "bob"),
            ("bob", "knows", "carol"),
            ("alice", "knows", "alice"),
        ] {
            store.add(source, label, target).await.unwrap();
        }

        let degrees = ["alice", "bob", "carol", "dave"].map(|id| store.degree(id));
        assert_eq!(degrees, [4, 3, 1, 0]);
        assert_eq!(
            store.vertex("alice").await,
            Some(vertex("alice", "person", &[]))
        );
    }

    /// Given alice knows bob, likes bob and knows alice, when knows bob and the loop are removed,
    /// then only likes bob is left, from both ends, and alice and bob count 1 edge item each.
    #[tokio::test]
    async fn a_removed_edge_is_gone_from_both_ends_and_both_degrees() {
        let store = people();
        for (source, label, target) in [
            ("alice", "knows", "bob"),
            ("alice", "likes", "bob"),
            ("alice", "knows", "alice"),
        ] {
            store.add(source, label, target).await.unwrap();
        }

        store.remove("alice", "knows", "bob").await.unwrap();
        store.remove("alice", "knows", "alice").await.unwrap();

        let likes = vec![edge("alice", "likes", "bob")];
        assert_eq!(store.edges(Direction::Out, "alice", None).await, likes);
        assert_eq!(store.edges(Direction::In, "bob", None).await, likes);
        assert_eq!(store.edges(Direction::In, "alice", None).await, []);
        assert_eq!([store.degree("alice"), store.degree("bob")], [1, 1]);
    }

    /// Given alice knows bob, when bob knows alice, alice likes bob or alice knows zed is
    /// removed, then each is refused naming that edge, and nothing changes.
    #[tokio::test]
    async fn removing_an_edge_that_does_not_exist_is_refused() {
        let store = people();
        store.add("alice", "knows", "bob").await.unwrap();
        let before = store.0.borrow().clone();

        for (source, label, target) in [
            ("bob", "knows", "alice"),
            ("alice", "likes", "bob"),
            ("alice", "knows", "zed"),
        ] {
            assert_eq!(
                store.remove(source, label, target).await,
                Err(GraphError::EdgeMissing(edge(source, label, target)))
            );
        }
        assert_eq!(*store.0.borrow(), before);
    }

    /// The properties stored on the item at `pk`, `sk`, which must be an edge item.
    fn stored_on(store: &Store, pk: &str, sk: &str) -> BTreeMap<String, Value> {
        let key = Key {
            pk: pk.into(),
            sk: sk.into(),
        };
        match store.0.borrow().get(&key) {
            Some(Item::Edge(properties)) => properties.clone(),
            other => panic!("not an edge item: {other:?}"),
        }
    }

    /// Given alice and bob, when alice knows bob is added with since 2020 and close true,
    /// then the out-edge and the in-edge item both carry both properties.
    #[tokio::test]
    async fn both_edge_items_carry_the_properties() {
        let store = people();
        let given = [("since", Value::Int(2020)), ("close", Value::Bool(true))];
        store
            .add_with("alice", "knows", "bob", &given)
            .await
            .unwrap();

        let expected = BTreeMap::from([
            ("close".to_owned(), Value::Bool(true)),
            ("since".to_owned(), Value::Int(2020)),
        ]);
        assert_eq!(stored_on(&store, "V#alice", "O#knows#bob"), expected);
        assert_eq!(stored_on(&store, "V#bob", "I#knows#alice"), expected);
    }

    fn with(e: Edge, properties: &[(&str, Value)]) -> EdgeWithProperties {
        EdgeWithProperties {
            edge: e,
            properties: props(properties),
        }
    }

    /// Given alice knows bob since 2020 and alice likes carol with no properties, when each
    /// end is asked, then knows comes back with since 2020 from both ends and likes with none.
    #[tokio::test]
    async fn edge_properties_are_read_from_both_ends() {
        let store = people();
        let since = [("since", Value::Int(2020))];
        store
            .add_with("alice", "knows", "bob", &since)
            .await
            .unwrap();
        store.add("alice", "likes", "carol").await.unwrap();

        let knows = with(edge("alice", "knows", "bob"), &since);
        let likes = with(edge("alice", "likes", "carol"), &[]);
        assert_eq!(
            store.edges_with(Direction::Out, "alice", None).await,
            [knows.clone(), likes.clone()]
        );
        assert_eq!(store.edges_with(Direction::In, "bob", None).await, [knows]);
        assert_eq!(
            store.edges_with(Direction::In, "carol", None).await,
            [likes]
        );
    }

    /// Given alice knows bob since 2020 and close, when it is removed and added again with
    /// weight 3 only, then both ends see weight 3 and nothing of the old properties.
    #[tokio::test]
    async fn a_re_added_edge_has_only_its_new_properties() {
        let store = people();
        let old = [("since", Value::Int(2020)), ("close", Value::Bool(true))];
        store.add_with("alice", "knows", "bob", &old).await.unwrap();
        store.remove("alice", "knows", "bob").await.unwrap();
        let new = [("weight", Value::Int(3))];
        store.add_with("alice", "knows", "bob", &new).await.unwrap();

        let expected = [with(edge("alice", "knows", "bob"), &new)];
        assert_eq!(
            store.edges_with(Direction::Out, "alice", None).await,
            expected
        );
        assert_eq!(store.edges_with(Direction::In, "bob", None).await, expected);
    }

    /// Given alice knows bob since 2020, when it is added again since 1999, or an edge with
    /// properties to the missing zed is added, then both are refused and no property is written.
    #[tokio::test]
    async fn a_refused_edge_leaves_no_properties_behind() {
        let store = people();
        let since = |year| [("since", Value::Int(year))];
        store
            .add_with("alice", "knows", "bob", &since(2020))
            .await
            .unwrap();
        let before = store.0.borrow().clone();

        assert_eq!(
            store.add_with("alice", "knows", "bob", &since(1999)).await,
            Err(GraphError::EdgeExists(edge("alice", "knows", "bob")))
        );
        assert_eq!(
            store.add_with("alice", "knows", "zed", &since(1999)).await,
            Err(GraphError::VertexMissing(v("zed")))
        );
        assert_eq!(*store.0.borrow(), before);
        let expected = BTreeMap::from([("since".to_owned(), Value::Int(2020))]);
        assert_eq!(stored_on(&store, "V#bob", "I#knows#alice"), expected);
    }

    /// Given alice knows bob (since 2020, close true), when since becomes 2021, weight 3 is set
    /// and close is removed, then both ends see since 2021 and weight 3, and neither vertex's
    /// degree or revision moves.
    #[tokio::test]
    async fn an_edge_update_sets_overwrites_and_removes_on_both_ends() {
        let store = people();
        let given = [("since", Value::Int(2020)), ("close", Value::Bool(true))];
        store
            .add_with("alice", "knows", "bob", &given)
            .await
            .unwrap();
        let records = || {
            let mut items = store.0.borrow_mut();
            ["alice", "bob"].map(|id| record(items.get_mut(&vertex_key(&v(id)))).clone())
        };
        let before = records();

        let changes = [
            ("since", Some(Value::Int(2021))),
            ("weight", Some(Value::Int(3))),
            ("close", None),
        ];
        store
            .update_e("alice", "knows", "bob", &changes)
            .await
            .unwrap();

        let now = [("since", Value::Int(2021)), ("weight", Value::Int(3))];
        let expected = [with(edge("alice", "knows", "bob"), &now)];
        assert_eq!(
            store.edges_with(Direction::Out, "alice", None).await,
            expected
        );
        assert_eq!(store.edges_with(Direction::In, "bob", None).await, expected);
        assert_eq!(records(), before);
    }

    /// Given alice knows bob since 2020, when two updates are prepared from that same state,
    /// one setting weight 3 and one setting close true, and both are applied, then the edge
    /// keeps since and has both new properties: neither update overwrote the other.
    #[tokio::test]
    async fn updates_of_different_edge_properties_both_survive() {
        let store = people();
        let since = [("since", Value::Int(2020))];
        store
            .add_with("alice", "knows", "bob", &since)
            .await
            .unwrap();
        let e = edge("alice", "knows", "bob");
        let prepared = RefCell::new(Vec::new());
        for change in [
            ("weight", Some(Value::Int(3))),
            ("close", Some(Value::Bool(true))),
        ] {
            update_edge(&e, &changes_of(&[change]), |w| async {
                prepared.borrow_mut().push(w);
                Ok(())
            })
            .await
            .unwrap();
        }

        for write in prepared.into_inner() {
            store.update_edge(write).await.unwrap();
        }

        let all = [
            ("since", Value::Int(2020)),
            ("weight", Value::Int(3)),
            ("close", Value::Bool(true)),
        ];
        assert_eq!(
            store.edges_with(Direction::In, "bob", None).await,
            [with(e, &all)]
        );
    }

    /// Given alice knows bob, when bob knows alice or alice knows zed is updated, then each is
    /// refused naming that edge, and nothing is written.
    #[tokio::test]
    async fn updating_a_missing_edge_is_refused() {
        let store = people();
        store.add("alice", "knows", "bob").await.unwrap();
        let before = store.0.borrow().clone();

        for (source, target) in [("bob", "alice"), ("alice", "zed")] {
            assert_eq!(
                store
                    .update_e(source, "knows", target, &[("weight", Some(Value::Int(3)))])
                    .await,
                Err(GraphError::EdgeMissing(edge(source, "knows", target)))
            );
        }
        assert_eq!(*store.0.borrow(), before);
    }

    /// Given alice (age 42, name Al) and bob (age 30), with name equality-indexed and age
    /// range-indexed, when alice becomes 50 and Alice, then the index finds her by the new
    /// values only, and bob is still found by his.
    #[tokio::test]
    async fn an_update_moves_equality_and_range_index_entries() {
        let store = Store::default();
        let indexes = declare(&[("name", IndexKind::Equality), ("age", IndexKind::Range)]);
        let alice = vertex(
            "alice",
            "person",
            &[("age", Value::Int(42)), ("name", Value::Str("Al".into()))],
        );
        store.add_declared(&alice, &indexes).await.unwrap();
        let bob = vertex("bob", "person", &[("age", Value::Int(30))]);
        store.add_declared(&bob, &indexes).await.unwrap();

        let changes = [
            ("age", Some(Value::Int(50))),
            ("name", Some(Value::Str("Alice".into()))),
        ];
        store.update("alice", &changes, &indexes).await.unwrap();

        let named = |n: &str| Traversal::v_has(&indexes, key("name"), Value::Str(n.into()));
        let aged = |p| Traversal::v_has_where(&indexes, key("age"), p);
        assert_eq!(store.found(named("Al")).await, []);
        assert_eq!(store.found(named("Alice")).await, [v("alice")]);
        assert_eq!(store.found(aged(Predicate::Eq(Value::Int(42)))).await, []);
        assert_eq!(
            store.found(aged(Predicate::Gte(Value::Int(50)))).await,
            [v("alice")]
        );
        assert_eq!(
            store.found(aged(Predicate::Lt(Value::Int(50)))).await,
            [v("bob")]
        );
        let expected = vertex("alice", "person", &changes.map(|(k, v)| (k, v.unwrap())));
        assert_eq!(store.vertex("alice").await, Some(expected));
    }

    /// Given alice named Al, with name both-indexed, when her name is removed, then her vertex
    /// has no name and no index item for it is left.
    #[tokio::test]
    async fn removing_a_property_removes_its_index_items() {
        let store = Store::default();
        let indexes = declare(&[("name", IndexKind::Both)]);
        let alice = vertex("alice", "person", &[("name", Value::Str("Al".into()))]);
        store.add_declared(&alice, &indexes).await.unwrap();

        store
            .update("alice", &[("name", None)], &indexes)
            .await
            .unwrap();

        assert_eq!(
            store.vertex("alice").await,
            Some(vertex("alice", "person", &[]))
        );
        assert_eq!(store.0.borrow().len(), 1);
    }

    /// Given alice (age 42, name Al), both equality-indexed, when age is set to 42 again and
    /// name to Bo, then the write changes and replaces the name items only and keeps her age.
    #[tokio::test]
    async fn an_unchanged_property_keeps_its_index_items() {
        let store = Store::default();
        let indexes = declare(&[("name", IndexKind::Equality), ("age", IndexKind::Equality)]);
        let alice = vertex(
            "alice",
            "person",
            &[("age", Value::Int(42)), ("name", Value::Str("Al".into()))],
        );
        store.add_declared(&alice, &indexes).await.unwrap();
        let changes = changes_of(&[
            ("age", Some(Value::Int(42))),
            ("name", Some(Value::Str("Bo".into()))),
        ]);

        let get = |k| store.get_vertex(k);
        update_vertex(&v("alice"), &changes, &indexes, get, |write| {
            let name =
                |n: &str| index_key(&key("name"), &Value::Str(n.into()), &v("alice")).unwrap();
            assert_eq!(
                (write.delete.clone(), write.put.clone()),
                (vec![name("Al")], vec![name("Bo")])
            );
            let changed = write.changes.keys().collect::<Vec<_>>();
            assert_eq!(changed, ["name"]);
            store.update_vertex(write)
        })
        .await
        .unwrap();
        assert!(store.has_item("P#age#I#42", "V#alice"));
    }

    /// Given alice aged 42, when her age is set to 42 again, then nothing is written.
    #[tokio::test]
    async fn an_update_that_changes_nothing_writes_nothing() {
        let store = Store::default();
        let indexes = declare(&[("age", IndexKind::Equality)]);
        let alice = vertex("alice", "person", &[("age", Value::Int(42))]);
        store.add_declared(&alice, &indexes).await.unwrap();
        let writes = std::cell::Cell::new(0);

        let get = |k| store.get_vertex(k);
        let same = changes_of(&[("age", Some(Value::Int(42)))]);
        update_vertex(&v("alice"), &same, &indexes, get, |_| {
            writes.set(writes.get() + 1);
            async { Ok(()) }
        })
        .await
        .unwrap();

        assert_eq!(writes.get(), 0);
    }

    /// Given alice is read for an update, when someone else sets her age before the write,
    /// then the write is refused as a conflict and nothing of it is written.
    #[tokio::test]
    async fn an_update_based_on_a_stale_read_is_refused() {
        let store = Store::default();
        let indexes = declare(&[("age", IndexKind::Equality)]);
        let alice = vertex("alice", "person", &[("age", Value::Int(42))]);
        store.add_declared(&alice, &indexes).await.unwrap();
        let mine = changes_of(&[("age", Some(Value::Int(50)))]);
        let theirs = [("age", Some(Value::Int(43)))];
        let before = RefCell::new(BTreeMap::new());

        let got = update_vertex(
            &v("alice"),
            &mine,
            &indexes,
            |k| store.get_vertex(k),
            |write| async {
                store.update("alice", &theirs, &indexes).await.unwrap();
                *before.borrow_mut() = store.0.borrow().clone();
                store.update_vertex(write).await
            },
        )
        .await;

        assert_eq!(got, Err(GraphError::Conflict));
        assert_eq!(*store.0.borrow(), before.into_inner());
        assert!(store.has_item("P#age#I#43", "V#alice"));
    }

    /// Given alice aged 42 (indexed) read for an update to 50, when she is deleted and added
    /// again aged 30 before the write (revision 0 again), then the write is refused as a
    /// conflict and writes nothing: she is found by 30 only.
    #[tokio::test]
    async fn an_update_of_a_vertex_added_again_since_the_read_is_refused() {
        let store = Store::default();
        let indexes = declare(&[("age", IndexKind::Equality)]);
        let aged = |age| vertex("alice", "person", &[("age", Value::Int(age))]);
        store.add_declared(&aged(42), &indexes).await.unwrap();
        let mine = changes_of(&[("age", Some(Value::Int(50)))]);
        let before = RefCell::new(BTreeMap::new());

        let got = update_vertex(
            &v("alice"),
            &mine,
            &indexes,
            |k| store.get_vertex(k),
            |write| async {
                store.delete("alice", &indexes).await.unwrap();
                store.add_declared(&aged(30), &indexes).await.unwrap();
                *before.borrow_mut() = store.0.borrow().clone();
                store.update_vertex(write).await
            },
        )
        .await;

        assert_eq!(got, Err(GraphError::Conflict));
        assert_eq!(*store.0.borrow(), before.into_inner());
        let found = |age| Traversal::v_has(&indexes, key("age"), Value::Int(age));
        assert_eq!(store.found(found(30)).await, [v("alice")]);
        assert_eq!(store.found(found(50)).await, []);
    }

    /// Given alice aged 42 (indexed) read for an update to 50 and then for a delete, when each
    /// time she is deleted and added again with the same properties before the write (revision
    /// 0 again), then each write is refused as a conflict and writes nothing: her new item has a
    /// new creation stamp.
    #[tokio::test]
    async fn a_stale_write_to_a_vertex_added_again_alike_is_refused() {
        let store = Store::default();
        let indexes = declare(&[("age", IndexKind::Equality)]);
        let alice = vertex("alice", "person", &[("age", Value::Int(42))]);
        store.add_declared(&alice, &indexes).await.unwrap();
        let again = async || {
            store.delete("alice", &indexes).await.unwrap();
            store.add_declared(&alice, &indexes).await.unwrap();
            store.0.borrow().clone()
        };
        let mine = changes_of(&[("age", Some(Value::Int(50)))]);

        let before = RefCell::new(BTreeMap::new());
        let got = update_vertex(
            &v("alice"),
            &mine,
            &indexes,
            |k| store.get_vertex(k),
            |write| async {
                *before.borrow_mut() = again().await;
                store.update_vertex(write).await
            },
        )
        .await;
        assert_eq!(got, Err(GraphError::Conflict));
        assert_eq!(*store.0.borrow(), before.take());

        let got = delete_vertex(
            &v("alice"),
            &indexes,
            |k| store.get_vertex(k),
            |write| async {
                *before.borrow_mut() = again().await;
                store.delete_vertex(write).await
            },
        )
        .await;
        assert_eq!(got, Err(GraphError::Conflict));
        assert_eq!(*store.0.borrow(), before.take());
        assert_eq!(store.vertex("alice").await, Some(alice));
    }

    /// Given alice aged 42 (indexed) read for a delete, when she is deleted and added again
    /// aged 30 before the write, then the delete is refused as a conflict and writes nothing:
    /// she stays, found by 30.
    #[tokio::test]
    async fn a_delete_of_a_vertex_added_again_since_the_read_is_refused() {
        let store = Store::default();
        let indexes = declare(&[("age", IndexKind::Equality)]);
        let aged = |age| vertex("alice", "person", &[("age", Value::Int(age))]);
        store.add_declared(&aged(42), &indexes).await.unwrap();
        let before = RefCell::new(BTreeMap::new());

        let got = delete_vertex(
            &v("alice"),
            &indexes,
            |k| store.get_vertex(k),
            |write| async {
                store.delete("alice", &indexes).await.unwrap();
                store.add_declared(&aged(30), &indexes).await.unwrap();
                *before.borrow_mut() = store.0.borrow().clone();
                store.delete_vertex(write).await
            },
        )
        .await;

        assert_eq!(got, Err(GraphError::Conflict));
        assert_eq!(*store.0.borrow(), before.into_inner());
        assert!(store.has_item("P#age#I#30", "V#alice"));
    }

    /// Given alice knows bob, when an edge is added between the read and the write of an
    /// update, then the update still applies and both edges stay counted.
    #[tokio::test]
    async fn an_edge_write_does_not_conflict_with_an_update() {
        let store = people();
        store.add("alice", "knows", "bob").await.unwrap();
        let changes = changes_of(&[("age", Some(Value::Int(42)))]);

        update_vertex(
            &v("alice"),
            &changes,
            &Indexes::new(),
            |k| store.get_vertex(k),
            |write| async {
                store.add("alice", "likes", "bob").await.unwrap();
                store.update_vertex(write).await
            },
        )
        .await
        .unwrap();

        assert_eq!(store.degree("alice"), 2);
        let expected = vertex("alice", "person", &[("age", Value::Int(42))]);
        assert_eq!(store.vertex("alice").await, Some(expected));
    }

    /// Given no vertex zed, when zed is updated, then it is refused as missing.
    #[tokio::test]
    async fn updating_a_missing_vertex_is_refused() {
        let store = people();
        let before = store.0.borrow().clone();
        assert_eq!(
            store
                .update("zed", &[("age", Some(Value::Int(1)))], &Indexes::new())
                .await,
            Err(GraphError::VertexMissing(v("zed")))
        );
        assert_eq!(*store.0.borrow(), before);
    }

    /// Given name has a range index, when alice's name is set to text containing NUL,
    /// then it is refused and nothing is written.
    #[tokio::test]
    async fn an_update_may_not_put_nul_in_range_indexed_text() {
        let store = people();
        let before = store.0.borrow().clone();
        let indexes = declare(&[("name", IndexKind::Range)]);
        assert_eq!(
            store
                .update(
                    "alice",
                    &[("name", Some(Value::Str("a\0b".into())))],
                    &indexes
                )
                .await,
            Err(GraphError::NulInRangeText(key("name")))
        );
        assert_eq!(*store.0.borrow(), before);
    }

    /// Given 50 both-indexed keys, when a vertex with all of them is added, then it needs
    /// 1 + 50 * 2 = 101 operations and is refused with no storage call; with 49 of them and one
    /// equality-indexed key (1 + 99 = 100 operations) it is added.
    #[tokio::test]
    async fn an_add_that_exceeds_one_transaction_is_refused() {
        let store = Store::default();
        let keys: Vec<String> = (0..50).map(|i| format!("k{i}")).collect();
        let indexes: Indexes = (keys.iter().enumerate())
            .map(|(i, k)| {
                (
                    key(k),
                    if i < 49 {
                        IndexKind::Both
                    } else {
                        IndexKind::Equality
                    },
                )
            })
            .collect();
        let both: Indexes = keys.iter().map(|k| (key(k), IndexKind::Both)).collect();
        let props: Vec<(&str, Value)> = keys.iter().map(|k| (k.as_str(), Value::Int(1))).collect();
        let alice = vertex("alice", "person", &props);
        let calls = std::cell::Cell::new(0);

        let got = add_vertex(&alice, &both, |_| {
            calls.set(calls.get() + 1);
            async { Ok(()) }
        })
        .await;

        assert_eq!(got, Err(GraphError::TransactionTooLarge(101)));
        assert_eq!(calls.get(), 0);
        store.add_declared(&alice, &indexes).await.unwrap();
        assert!(store.has_item("P#k49#I#1", "V#alice"));
    }

    /// Given alice with 49 both-indexed keys (98 index items), when a 50th both-indexed key is
    /// set, then she would need 1 + 100 = 101 operations to delete and the update is refused with
    /// no write; set as equality-indexed (99 items) it is written.
    #[tokio::test]
    async fn an_update_that_leaves_a_vertex_undeletable_is_refused() {
        let store = Store::default();
        let keys: Vec<String> = (0..50).map(|i| format!("k{i}")).collect();
        let both: Indexes = keys.iter().map(|k| (key(k), IndexKind::Both)).collect();
        let props: Vec<(&str, Value)> = (keys[..49].iter())
            .map(|k| (k.as_str(), Value::Int(1)))
            .collect();
        store
            .add_declared(&vertex("alice", "person", &props), &both)
            .await
            .unwrap();
        let set = changes_of(&[("k49", Some(Value::Int(1)))]);
        let writes = std::cell::Cell::new(0);

        let get = |k| store.get_vertex(k);
        let got = update_vertex(&v("alice"), &set, &both, get, |_| {
            writes.set(writes.get() + 1);
            async { Ok(()) }
        })
        .await;

        assert_eq!(got, Err(GraphError::TransactionTooLarge(101)));
        assert_eq!(writes.get(), 0);
        let mut equality: Indexes = (keys[..49].iter())
            .map(|k| (key(k), IndexKind::Both))
            .collect();
        equality.extend([(key("k49"), IndexKind::Equality)]);
        store
            .update("alice", &[("k49", Some(Value::Int(1)))], &equality)
            .await
            .unwrap();
        assert!(store.has_item("P#k49#I#1", "V#alice"));
    }

    /// Given alice added with 50 equality-indexed keys, when she is deleted with all 50 declared
    /// both-indexed, then the delete needs 1 + 100 = 101 operations and is refused with no write.
    #[tokio::test]
    async fn a_delete_that_exceeds_one_transaction_is_refused() {
        let store = Store::default();
        let keys: Vec<String> = (0..50).map(|i| format!("k{i}")).collect();
        let declared = |kind| -> Indexes { keys.iter().map(|k| (key(k), kind)).collect() };
        let props: Vec<(&str, Value)> = keys.iter().map(|k| (k.as_str(), Value::Int(1))).collect();
        store
            .add_declared(
                &vertex("alice", "person", &props),
                &declared(IndexKind::Equality),
            )
            .await
            .unwrap();
        let writes = std::cell::Cell::new(0);

        let get = |k| store.get_vertex(k);
        let got = delete_vertex(&v("alice"), &declared(IndexKind::Both), get, |_| {
            writes.set(writes.get() + 1);
            async { Ok(()) }
        })
        .await;

        assert_eq!(got, Err(GraphError::TransactionTooLarge(101)));
        assert_eq!(writes.get(), 0);
    }

    /// Given alice with 51 both-indexed keys (102 index items, declared after she was added),
    /// when one of them is removed, then the update is written, though 100 items remain.
    #[tokio::test]
    async fn an_update_that_shrinks_an_oversized_vertex_is_written() {
        let store = Store::default();
        let keys: Vec<String> = (0..51).map(|i| format!("k{i}")).collect();
        let declared = |kind| -> Indexes { keys.iter().map(|k| (key(k), kind)).collect() };
        let props: Vec<(&str, Value)> = keys.iter().map(|k| (k.as_str(), Value::Int(1))).collect();
        store
            .add_declared(
                &vertex("alice", "person", &props),
                &declared(IndexKind::Equality),
            )
            .await
            .unwrap();

        store
            .update("alice", &[("k0", None)], &declared(IndexKind::Both))
            .await
            .unwrap();

        assert!(!store.has_item("P#k0#I#1", "V#alice"));
    }

    /// Given 25 both-indexed keys, when all are changed, then the update may need
    /// 1 + 25 * 4 = 101 operations and is refused with no storage call; 49 equality-indexed
    /// keys (1 + 49 * 2 = 99 operations) are allowed.
    #[tokio::test]
    async fn an_update_that_may_exceed_one_transaction_is_refused() {
        let store = people();
        let keys: Vec<String> = (0..49).map(|i| format!("k{i}")).collect();
        let all = |kind, n| {
            keys[..n]
                .iter()
                .map(|k| (key(k), kind))
                .collect::<Indexes>()
        };
        let set = |n| -> Vec<(&str, Option<Value>)> {
            keys[..n]
                .iter()
                .map(|k| (k.as_str(), Some(Value::Int(1))))
                .collect()
        };
        let calls = std::cell::Cell::new(0);
        let count = |_| {
            calls.set(calls.get() + 1);
            async { Ok(None) }
        };

        let got = update_vertex(
            &v("alice"),
            &changes_of(&set(25)),
            &all(IndexKind::Both, 25),
            count,
            |_| async { Ok(()) },
        )
        .await;

        assert_eq!(got, Err(GraphError::TransactionTooLarge(101)));
        assert_eq!(calls.get(), 0);
        store
            .update("alice", &set(49), &all(IndexKind::Equality, 49))
            .await
            .unwrap();
        assert!(store.has_item("P#k48#I#1", "V#alice"));
    }

    /// Given alice, named Al with name indexed, knows bob, when she is deleted, then it is
    /// refused and nothing changes; once the edge is removed, she and her index item are gone.
    #[tokio::test]
    async fn a_vertex_is_deleted_only_once_its_edges_are_removed() {
        let store = Store::default();
        let indexes = declare(&[("name", IndexKind::Both)]);
        let alice = vertex("alice", "person", &[("name", Value::Str("Al".into()))]);
        store.add_declared(&alice, &indexes).await.unwrap();
        store
            .add_vertex(&vertex("bob", "person", &[]))
            .await
            .unwrap();
        store.add("alice", "knows", "bob").await.unwrap();
        let before = store.0.borrow().clone();

        assert_eq!(
            store.delete("alice", &indexes).await,
            Err(GraphError::VertexHasEdges(v("alice")))
        );
        assert_eq!(*store.0.borrow(), before);

        store.remove("alice", "knows", "bob").await.unwrap();
        store.delete("alice", &indexes).await.unwrap();

        assert_eq!(store.vertex("alice").await, None);
        let named = Traversal::v_has(&indexes, key("name"), Value::Str("Al".into()));
        assert_eq!(store.found(named).await, []);
        let ranged = Traversal::v_has_where(
            &indexes,
            key("name"),
            Predicate::Gte(Value::Str("A".into())),
        );
        assert_eq!(store.found(ranged).await, []);
        assert_eq!(
            store.0.borrow().keys().cloned().collect::<Vec<_>>(),
            [vertex_key(&v("bob"))]
        );
    }

    /// Given alice with only a self-loop, when she is deleted, then it is refused.
    #[tokio::test]
    async fn a_self_loop_keeps_its_vertex() {
        let store = people();
        store.add("alice", "knows", "alice").await.unwrap();
        assert_eq!(
            store.delete("alice", &Indexes::new()).await,
            Err(GraphError::VertexHasEdges(v("alice")))
        );
    }

    /// Given no vertex zed, when zed is deleted, then it is refused as missing.
    #[tokio::test]
    async fn deleting_a_missing_vertex_is_refused() {
        assert_eq!(
            Store::default().delete("zed", &Indexes::new()).await,
            Err(GraphError::VertexMissing(v("zed")))
        );
    }

    /// Given alice is read for a delete, when someone else sets her age before the write,
    /// then the delete is refused as a conflict and nothing is written.
    #[tokio::test]
    async fn a_delete_based_on_a_stale_read_is_refused() {
        let store = people();
        let theirs = [("age", Some(Value::Int(43)))];
        let none = Indexes::new();
        let before = RefCell::new(BTreeMap::new());

        let got = delete_vertex(
            &v("alice"),
            &none,
            |k| store.get_vertex(k),
            |write| async {
                store.update("alice", &theirs, &none).await.unwrap();
                *before.borrow_mut() = store.0.borrow().clone();
                store.delete_vertex(write).await
            },
        )
        .await;

        assert_eq!(got, Err(GraphError::Conflict));
        assert_eq!(*store.0.borrow(), before.into_inner());
    }

    /// Given alice (age 42, indexed) was deleted, when an edge to her is added, then it is
    /// refused; when she is added again aged 30, then she is back, found by 30 only, with edges.
    #[tokio::test]
    async fn a_deleted_vertex_can_be_added_again() {
        let store = people();
        let indexes = declare(&[("age", IndexKind::Equality)]);
        store
            .update("alice", &[("age", Some(Value::Int(42)))], &indexes)
            .await
            .unwrap();
        store.delete("alice", &indexes).await.unwrap();

        assert_eq!(
            store.add("bob", "knows", "alice").await,
            Err(GraphError::VertexMissing(v("alice")))
        );

        let again = vertex("alice", "person", &[("age", Value::Int(30))]);
        store.add_declared(&again, &indexes).await.unwrap();
        store.add("bob", "knows", "alice").await.unwrap();
        assert_eq!(store.vertex("alice").await, Some(again));
        let aged = |age| Traversal::v_has(&indexes, key("age"), Value::Int(age));
        assert_eq!(store.found(aged(30)).await, [v("alice")]);
        assert_eq!(store.found(aged(42)).await, []);
        assert_eq!(store.degree("alice"), 1);
    }

    #[tokio::test]
    async fn a_stored_key_that_is_not_an_edge_is_reported() {
        let bad = Key {
            pk: "V#alice".into(),
            sk: "O#knows".into(),
        };
        let item = EdgeItem {
            key: bad.clone(),
            properties: BTreeMap::new(),
        };
        let got = edges(Direction::Out, &v("alice"), None, |_| async {
            Ok(vec![item])
        })
        .await;
        assert_eq!(got, Err(GraphError::CorruptKey(bad.clone())));
    }

    #[tokio::test]
    async fn a_stored_edge_with_an_invalid_property_key_is_reported() {
        let e = edge("alice", "knows", "bob");
        let item = EdgeItem {
            key: edge_key(Direction::Out, &e),
            properties: [("a#b".to_owned(), Value::Int(1))].into(),
        };
        let got = edges(Direction::Out, &v("alice"), None, |_| async {
            Ok(vec![item])
        })
        .await;
        assert_eq!(got, Err(GraphError::CorruptEdge(e)));
    }

    /// Two trees over the same vertices: `org`, every `has_` edge, parent at the source;
    /// `meters`, `sub_meter_of` edges, parent at the target (child -> parent).
    /// Given things whose ids hold `#`, `%` and NUL or look like keys, with name indexed both
    /// ways, when edges join them in both directions (one a self-loop), an edge and a vertex
    /// are updated, and one is deleted, then every read gives back exactly the ids written.
    #[tokio::test]
    async fn ids_with_key_characters_survive_every_operation() {
        let store = Store::default();
        let indexes = declare(&[("name", IndexKind::Both)]);
        let named = |n: &str| ("name", Value::Str(n.into()));
        for id in ["a", "a#b", "a#", "%23", "O#x#y", "V", "a\0b"] {
            let thing = vertex(id, "thing", &[named("n")]);
            store.add_declared(&thing, &indexes).await.unwrap();
        }
        store
            .add_with("a", "knows", "a#b", &[("w", Value::Int(1))])
            .await
            .unwrap();
        store.add("O#x#y", "knows", "a").await.unwrap();
        store.add("a#", "knows", "a").await.unwrap();
        store.add("%23", "knows", "%23").await.unwrap();
        store
            .update_e("a", "knows", "a#b", &[("w", Some(Value::Int(2)))])
            .await
            .unwrap();
        store
            .update("a#b", &[("name", Some(Value::Str("m".into())))], &indexes)
            .await
            .unwrap();

        let out = store.edges_with(Direction::Out, "a", None).await;
        let expected = EdgeWithProperties {
            edge: edge("a", "knows", "a#b"),
            properties: props(&[("w", Value::Int(2))]),
        };
        assert_eq!(out, [expected]);
        assert_eq!(
            store.edges(Direction::In, "a", None).await,
            [edge("O#x#y", "knows", "a"), edge("a#", "knows", "a")]
        );
        assert_eq!(
            store.edges(Direction::In, "a#b", Some("knows")).await,
            [edge("a", "knows", "a#b")]
        );
        assert_eq!(
            store.edges(Direction::Out, "%23", None).await,
            [edge("%23", "knows", "%23")]
        );
        assert_eq!(
            store.edges(Direction::Out, "a#", None).await,
            [edge("a#", "knows", "a")]
        );
        assert_eq!(
            store.vertex("a#b").await,
            Some(vertex("a#b", "thing", &[named("m")]))
        );
        let by_name = |n: &str| Traversal::v_has(&indexes, key("name"), Value::Str(n.into()));
        let from = |n: &str| {
            Traversal::v_has_where(&indexes, key("name"), Predicate::Gte(Value::Str(n.into())))
        };
        assert_eq!(
            store.found(by_name("n")).await,
            ["%23", "O#x#y", "V", "a", "a\0b", "a#"].map(v)
        );
        assert_eq!(store.found(by_name("m")).await, [v("a#b")]);
        assert_eq!(store.found(from("m")).await.len(), 7);

        store.remove("a#", "knows", "a").await.unwrap();
        store.delete("a#", &indexes).await.unwrap();
        assert_eq!(store.vertex("a#").await, None);
        assert_eq!(
            store.edges(Direction::In, "a", None).await,
            [edge("O#x#y", "knows", "a")]
        );
        assert_eq!(store.found(by_name("n")).await.len(), 5);
    }

    /// Given acme#1, north%, h#a#l#l and m# in the org tree, when acme#1 has_site north%,
    /// north% has_building h#a#l#l and h#a#l#l has_sensor m# are attached, then the ancestors and
    /// closure items hold the ids, escaped in the keys; detaching m# removes its items again.
    #[tokio::test]
    async fn ids_with_key_characters_attach_and_detach_in_a_tree() {
        let store = Store::default();
        let things = [
            ("acme#1", "company"),
            ("north%", "site"),
            ("h#a#l#l", "building"),
            ("m#", "sensor"),
        ];
        for (id, kind) in things {
            store.add_vertex(&vertex(id, kind, &[])).await.unwrap();
        }
        store.attach("acme#1", "has_site", "north%").await.unwrap();
        store
            .attach("north%", "has_building", "h#a#l#l")
            .await
            .unwrap();
        store.attach("h#a#l#l", "has_sensor", "m#").await.unwrap();

        assert_eq!(
            store.place("m#", "org"),
            (names(&["acme#1", "north%", "h#a#l#l"]), 0)
        );
        assert_eq!(store.place("north%", "org"), (names(&["acme#1"]), 1));
        assert_eq!(
            store.closure(),
            [
                "org#acme%231: building#002#h%23a%23l%23l",
                "org#acme%231: sensor#003#m%23",
                "org#acme%231: site#001#north%25",
                "org#h%23a%23l%23l: sensor#001#m%23",
                "org#north%25: building#001#h%23a%23l%23l",
                "org#north%25: sensor#002#m%23",
            ]
        );

        store.detach("h#a#l#l", "has_sensor", "m#").await.unwrap();
        assert_eq!(store.place("m#", "org"), (vec![], 0));
        assert_eq!(store.closure().len(), 3);
    }

    fn float(f: f64) -> Value {
        Value::Float(crate::domain::Float::parse(f).unwrap())
    }

    /// Given meter m1 reading 0.5 (both-indexed) under hall by an edge with factor 1.25, when
    /// the reading becomes -0.0 and the factor f64::MAX, then both read back exactly (-0.0 as
    /// 0.0), the index finds m1 at 0.0 and from -1e-300 up, and neither at 0.5 nor as integer 0.
    #[tokio::test]
    async fn floats_are_stored_updated_and_indexed_on_vertices_and_edges() {
        let store = Store::default();
        let indexes = declare(&[("reading", IndexKind::Both)]);
        let m1 = vertex("m1", "meter", &[("reading", float(0.5))]);
        store.add_declared(&m1, &indexes).await.unwrap();
        store
            .add_vertex(&vertex("hall", "building", &[]))
            .await
            .unwrap();
        store
            .add_with("hall", "has", "m1", &[("factor", float(1.25))])
            .await
            .unwrap();

        store
            .update("m1", &[("reading", Some(float(-0.0)))], &indexes)
            .await
            .unwrap();
        let max = Some(float(f64::MAX));
        store
            .update_e("hall", "has", "m1", &[("factor", max)])
            .await
            .unwrap();

        let expected = vertex("m1", "meter", &[("reading", float(0.0))]);
        assert_eq!(store.vertex("m1").await, Some(expected));
        let expected = EdgeWithProperties {
            edge: edge("hall", "has", "m1"),
            properties: props(&[("factor", float(f64::MAX))]),
        };
        assert_eq!(
            store.edges_with(Direction::Out, "hall", None).await,
            [expected]
        );
        let at = |value| Traversal::v_has(&indexes, key("reading"), value);
        let from = |p| Traversal::v_has_where(&indexes, key("reading"), p);
        assert_eq!(store.found(at(float(0.0))).await, [v("m1")]);
        assert_eq!(store.found(at(float(0.5))).await, []);
        assert_eq!(store.found(at(Value::Int(0))).await, []);
        assert_eq!(
            store.found(from(Predicate::Gte(float(-1e-300)))).await,
            [v("m1")]
        );
        assert_eq!(store.found(from(Predicate::Lt(float(0.0)))).await, []);
    }

    fn list(items: &[Value]) -> Value {
        Value::List(items.to_vec())
    }

    fn map(entries: &[(&str, Value)]) -> Value {
        Value::Map(
            entries
                .iter()
                .map(|(k, v)| (k.to_string(), v.clone()))
                .collect(),
        )
    }

    /// Given site north with a location map and a tags list, under keys declared for both
    /// indexes, and an edge to hall with a list, when the location becomes a smaller map and the
    /// edge's list another list, then each reads back whole as last written (nothing merged),
    /// no index item is ever written for them, and an index start on a list is refused.
    #[tokio::test]
    async fn nested_values_are_replaced_whole_and_never_indexed() {
        let store = Store::default();
        let indexes = declare(&[("location", IndexKind::Both), ("tags", IndexKind::Both)]);
        let s = |x: &str| Value::Str(x.into());
        let place = map(&[("lat", float(52.5)), ("lon", float(13.4)), ("name", s("N"))]);
        let tags = list(&[s("a"), list(&[s("b")])]);
        let north = vertex(
            "north",
            "site",
            &[("location", place), ("tags", tags.clone())],
        );
        store.add_declared(&north, &indexes).await.unwrap();
        store
            .add_vertex(&vertex("hall", "building", &[]))
            .await
            .unwrap();
        let path = list(&[Value::Int(1), Value::Int(2)]);
        store
            .add_with("north", "has", "hall", &[("path", path)])
            .await
            .unwrap();
        let indexed = || (store.0.borrow().values()).any(|item| *item == Item::Index);
        assert!(!indexed());

        let smaller = map(&[("lat", float(1.0))]);
        let changes = [("location", Some(smaller.clone()))];
        store.update("north", &changes, &indexes).await.unwrap();
        let shorter = list(&[Value::Int(3)]);
        store
            .update_e("north", "has", "hall", &[("path", Some(shorter.clone()))])
            .await
            .unwrap();

        let expected = vertex(
            "north",
            "site",
            &[("location", smaller), ("tags", tags.clone())],
        );
        assert_eq!(store.vertex("north").await, Some(expected));
        let expected = EdgeWithProperties {
            edge: edge("north", "has", "hall"),
            properties: props(&[("path", shorter)]),
        };
        assert_eq!(
            store.edges_with(Direction::In, "hall", None).await,
            [expected]
        );
        assert!(!indexed());
        assert_eq!(
            Traversal::v_has(&indexes, key("tags"), tags.clone()),
            Err(GraphError::NotIndexable(tags))
        );
    }

    fn trees() -> Trees {
        let tree = |name: &str| TreeName::parse(name).unwrap();
        Trees::from([
            (
                tree("org"),
                Tree {
                    edges: Labels::prefix(Label::parse("has_").unwrap()),
                    parent: Parent::Source,
                },
            ),
            (
                tree("meters"),
                Tree {
                    edges: Labels::from(Label::parse("sub_meter_of").unwrap()),
                    parent: Parent::Target,
                },
            ),
        ])
    }

    fn org() -> TreeName {
        TreeName::parse("org").unwrap()
    }

    /// A store holding company acme and zeta, sites north and south, building hall and
    /// sensors m1, m2 and m3, none in a tree yet.
    fn plant() -> Store {
        let store = Store::default();
        for (id, label) in [
            ("acme", "company"),
            ("zeta", "company"),
            ("north", "site"),
            ("south", "site"),
            ("hall", "building"),
            ("m1", "sensor"),
            ("m2", "sensor"),
            ("m3", "sensor"),
        ] {
            let record = Record {
                label: label.into(),
                properties: BTreeMap::new(),
                degree: 0,
                revision: 0,
                born: String::new(),
                trees: BTreeMap::new(),
                position: crate::keys::Position::default(),
            };
            store
                .0
                .borrow_mut()
                .insert(vertex_key(&v(id)), Item::Vertex(record));
        }
        store
    }

    fn names(ids: &[&str]) -> Vec<String> {
        ids.iter().map(|id| id.to_string()).collect()
    }

    /// Given acme, north, hall and m1, when acme has_site north, north has_building hall and
    /// hall has_sensor m1 are added with the org tree declared, then each child's ancestors are
    /// its parent's plus the parent, each parent counts one child, and there is one closure
    /// item per ancestor and descendant, keyed by the descendant's label and its depth below.
    #[tokio::test]
    async fn attaching_writes_the_ancestors_and_one_closure_item_per_ancestor() {
        let store = plant();
        store.attach("acme", "has_site", "north").await.unwrap();
        store.attach("north", "has_building", "hall").await.unwrap();
        store.attach("hall", "has_sensor", "m1").await.unwrap();

        assert_eq!(store.place("acme", "org"), (vec![], 1));
        assert_eq!(store.place("north", "org"), (names(&["acme"]), 1));
        assert_eq!(store.place("hall", "org"), (names(&["acme", "north"]), 1));
        assert_eq!(
            store.place("m1", "org"),
            (names(&["acme", "north", "hall"]), 0)
        );
        assert_eq!(
            store.closure(),
            [
                "org#acme: building#002#hall",
                "org#acme: sensor#003#m1",
                "org#acme: site#001#north",
                "org#hall: sensor#001#m1",
                "org#north: building#001#hall",
                "org#north: sensor#002#m1",
            ]
        );
        assert_eq!(store.edges(Direction::Out, "north", None).await.len(), 1);
        assert_eq!(store.degree("north"), 2);
    }

    /// Given acme has_site north in the org tree, when zeta has_site north is added, then it is
    /// refused (north has a parent) and nothing is written.
    #[tokio::test]
    async fn a_child_with_a_parent_is_not_attached_again() {
        let store = plant();
        store.attach("acme", "has_site", "north").await.unwrap();
        let before = store.0.borrow().clone();

        assert_eq!(
            store.attach("zeta", "has_site", "north").await,
            Err(GraphError::TreeParentExists(org(), v("north")))
        );
        assert_eq!(
            store.attach("acme", "has_site", "north").await,
            Err(GraphError::TreeParentExists(org(), v("north")))
        );
        assert_eq!(*store.0.borrow(), before);
    }

    /// Given north has_building hall, north itself under no one, when acme has_site north is
    /// added, then it is refused (only a leaf is attached) and nothing is written.
    #[tokio::test]
    async fn a_child_with_children_is_not_attached() {
        let store = plant();
        store.attach("north", "has_building", "hall").await.unwrap();
        let before = store.0.borrow().clone();

        assert_eq!(
            store.attach("acme", "has_site", "north").await,
            Err(GraphError::TreeHasChildren(org(), v("north")))
        );
        assert_eq!(*store.0.borrow(), before);
    }

    /// Given acme, when acme has_site acme is added with the org tree declared, then it is
    /// refused before any storage call.
    #[tokio::test]
    async fn a_tree_edge_from_a_vertex_to_itself_is_refused_before_any_storage_call() {
        let e = edge("acme", "has_site", "acme");
        let read = |_| async { panic!("no read") };
        let found = add_edge(&e, &Properties::new(), &trees(), read, |_| async {
            panic!("no write")
        })
        .await;
        assert_eq!(found, Err(GraphError::TreeLoop(org(), v("acme"))));
    }

    /// Given acme and no vertex ghost, when acme has_site ghost is added in the org tree, then it
    /// is refused naming ghost and nothing is written.
    #[tokio::test]
    async fn a_tree_edge_needs_both_its_vertices() {
        let store = plant();
        let before = store.0.borrow().clone();
        assert_eq!(
            store.attach("acme", "has_site", "ghost").await,
            Err(GraphError::VertexMissing(v("ghost")))
        );
        assert_eq!(
            store.attach("ghost", "has_site", "acme").await,
            Err(GraphError::VertexMissing(v("ghost")))
        );
        assert_eq!(*store.0.borrow(), before);
    }

    /// Given the trees declared, when acme knows north is added, then nothing is read, and no
    /// tree state or closure item is written: an edge of no declared tree is as before.
    #[tokio::test]
    async fn an_edge_of_no_declared_tree_reads_nothing() {
        let store = plant();
        let e = edge("acme", "knows", "north");
        let read = |_| async { panic!("no read") };
        add_edge(&e, &Properties::new(), &trees(), read, |w| {
            store.put_edge(w)
        })
        .await
        .unwrap();
        assert_eq!(store.place("north", "org"), (vec![], 0));
        assert_eq!(store.closure(), Vec::<String>::new());
        assert_eq!(store.degree("north"), 1);
    }

    /// Given hall has_sensor m1 and m2 in org, when m2 sub_meter_of m1 and m3 sub_meter_of m2
    /// are added, then the meters tree has m1 above m2 above m3 (the target is the parent),
    /// apart from org, where m2 stays under hall.
    #[tokio::test]
    async fn two_trees_over_the_same_vertices_keep_apart() {
        let store = plant();
        store.attach("hall", "has_sensor", "m1").await.unwrap();
        store.attach("hall", "has_sensor", "m2").await.unwrap();
        store.attach("m2", "sub_meter_of", "m1").await.unwrap();
        store.attach("m3", "sub_meter_of", "m2").await.unwrap();

        assert_eq!(store.place("m2", "org"), (names(&["hall"]), 0));
        assert_eq!(store.place("m2", "meters"), (names(&["m1"]), 1));
        assert_eq!(store.place("m3", "meters"), (names(&["m1", "m2"]), 0));
        assert_eq!(store.place("m3", "org"), (vec![], 0));
        assert_eq!(
            store.closure(),
            [
                "meters#m1: sensor#001#m2",
                "meters#m1: sensor#002#m3",
                "meters#m2: sensor#001#m3",
                "org#hall: sensor#001#m1",
                "org#hall: sensor#001#m2",
            ]
        );
    }

    /// Given acme and zeta both read as able to take north, when zeta has_site north is written
    /// between acme's read and acme's write, then acme's write is refused as a conflict and
    /// writes nothing; read again, it is refused because north has a parent.
    #[tokio::test]
    async fn an_attach_whose_child_got_a_parent_since_the_read_conflicts() {
        let store = plant();
        let e = edge("acme", "has_site", "north");
        let read = |keys| store.get_vertices(keys);
        let write = |w| async {
            store.attach("zeta", "has_site", "north").await.unwrap();
            store.put_edge(w).await
        };
        let found = add_edge(&e, &Properties::new(), &trees(), read, write).await;

        assert_eq!(found, Err(GraphError::Conflict));
        assert_eq!(store.place("north", "org"), (names(&["zeta"]), 0));
        assert_eq!(store.place("acme", "org"), (vec![], 0));
        assert_eq!(store.edges(Direction::Out, "acme", None).await, []);
        assert_eq!(
            store.attach("acme", "has_site", "north").await,
            Err(GraphError::TreeParentExists(org(), v("north")))
        );
    }

    /// Given north (a site) read for acme has_site north with org declared, when north is
    /// deleted and added again as a building before the write, then the write is refused as a
    /// conflict and writes nothing: no closure item keeps the old label.
    #[tokio::test]
    async fn an_attach_whose_child_was_added_again_with_another_label_conflicts() {
        let store = plant();
        let before = RefCell::new(BTreeMap::new());
        let read = |keys| store.get_vertices(keys);
        let write = |w| async {
            store.delete("north", &Indexes::new()).await.unwrap();
            store
                .add_vertex(&vertex("north", "building", &[]))
                .await
                .unwrap();
            *before.borrow_mut() = store.0.borrow().clone();
            store.put_edge(w).await
        };
        let e = edge("acme", "has_site", "north");
        let found = add_edge(&e, &Properties::new(), &trees(), read, write).await;

        assert_eq!(found, Err(GraphError::Conflict));
        assert_eq!(*store.0.borrow(), before.into_inner());
        assert_eq!(store.closure(), Vec::<String>::new());
    }

    /// Given hall has_sensor m1 in org, read for its removal, when m1 is detached, deleted,
    /// added again as a meter and attached under hall again before the write (same ancestors),
    /// then the write is refused as a conflict and writes nothing: m1's closure items under
    /// its new label stay.
    #[tokio::test]
    async fn a_detach_whose_child_was_added_again_with_another_label_conflicts() {
        let store = planted().await;
        let before = RefCell::new(BTreeMap::new());
        let read = |keys| store.get_vertices(keys);
        let write = |w| async {
            store.detach("hall", "has_sensor", "m1").await.unwrap();
            store.delete("m1", &Indexes::new()).await.unwrap();
            store.add_vertex(&vertex("m1", "meter", &[])).await.unwrap();
            store.attach("hall", "has_sensor", "m1").await.unwrap();
            *before.borrow_mut() = store.0.borrow().clone();
            store.delete_edge(w).await
        };
        let e = edge("hall", "has_sensor", "m1");
        let found = remove_edge(&e, &trees(), read, write).await;

        assert_eq!(found, Err(GraphError::Conflict));
        assert_eq!(*store.0.borrow(), before.into_inner());
        assert!(
            store
                .closure()
                .contains(&"org#hall: meter#001#m1".to_owned())
        );
    }

    /// A store holding a chain of n vertices c0 has_ c1 has_ ... in the org tree.
    async fn chain(n: usize) -> Store {
        let store = Store::default();
        for i in 0..=n {
            let id = format!("c{i}");
            store.add_vertex(&vertex(&id, "node", &[])).await.unwrap();
        }
        for i in 1..n {
            let (parent, child) = (format!("c{}", i - 1), format!("c{i}"));
            store.attach(&parent, "has_", &child).await.unwrap();
        }
        store
    }

    /// Given a chain c0 .. c95, when c96 is attached under c95 (96 ancestors: 2 edge items,
    /// 2 vertex updates and 96 closure items, 100 operations), then it is written; when c97 is
    /// attached under c96 (101 operations), then it is refused before the write.
    #[tokio::test]
    async fn an_attach_beyond_100_operations_is_refused() {
        let store = chain(97).await;
        assert_eq!(store.place("c96", "org").0.len(), 96);
        let before = store.0.borrow().clone();

        let e = edge("c96", "has_", "c97");
        let read = |keys| store.get_vertices(keys);
        let found = add_edge(&e, &Properties::new(), &trees(), read, |_| async {
            panic!("no write")
        })
        .await;
        assert_eq!(found, Err(GraphError::TransactionTooLarge(101)));
        assert_eq!(*store.0.borrow(), before);
    }

    /// The plant with acme has_site north, north has_building hall, hall has_sensor m1 and m2
    /// in the org tree.
    async fn planted() -> Store {
        let store = plant();
        for (source, label, target) in [
            ("acme", "has_site", "north"),
            ("north", "has_building", "hall"),
            ("hall", "has_sensor", "m1"),
            ("hall", "has_sensor", "m2"),
        ] {
            store.attach(source, label, target).await.unwrap();
        }
        store
    }

    /// Given the planted tree, when hall has_sensor m1 is removed with org declared, then m1 has
    /// no ancestors, hall counts one child, and every closure item of m1 is gone; the edge too.
    #[tokio::test]
    async fn detaching_a_leaf_removes_its_ancestors_and_closure_items() {
        let store = planted().await;
        store.detach("hall", "has_sensor", "m1").await.unwrap();

        assert_eq!(store.place("m1", "org"), (vec![], 0));
        assert_eq!(store.place("hall", "org"), (names(&["acme", "north"]), 1));
        assert_eq!(
            store.closure(),
            [
                "org#acme: building#002#hall",
                "org#acme: sensor#003#m2",
                "org#acme: site#001#north",
                "org#hall: sensor#001#m2",
                "org#north: building#001#hall",
                "org#north: sensor#002#m2",
            ]
        );
        assert_eq!(store.edges(Direction::In, "m1", None).await, []);
        assert_eq!(store.degree("m1"), 0);
    }

    /// Given the planted tree, when north has_building hall is removed, then it is refused
    /// (hall has children) and nothing changes.
    #[tokio::test]
    async fn a_vertex_with_children_is_not_detached() {
        let store = planted().await;
        let before = store.0.borrow().clone();
        assert_eq!(
            store.detach("north", "has_building", "hall").await,
            Err(GraphError::TreeHasChildren(org(), v("hall")))
        );
        assert_eq!(*store.0.borrow(), before);
    }

    /// Given m1 detached from hall, when zeta has_sensor m1 is added, then m1 hangs under zeta
    /// alone, with zeta's closure item only.
    #[tokio::test]
    async fn a_detached_leaf_attaches_elsewhere() {
        let store = planted().await;
        store.detach("hall", "has_sensor", "m1").await.unwrap();
        store.attach("zeta", "has_sensor", "m1").await.unwrap();

        assert_eq!(store.place("m1", "org"), (names(&["zeta"]), 0));
        let of_m1: Vec<String> = (store.closure().into_iter())
            .filter(|item| item.ends_with("#m1"))
            .collect();
        assert_eq!(of_m1, ["org#zeta: sensor#001#m1"]);
    }

    /// Given hall read as able to take m3 under north's ancestors, when m1, m2 and then hall
    /// are detached between the read and the write of hall has_sensor m3, then that write is
    /// refused as a conflict and writes nothing.
    #[tokio::test]
    async fn an_attach_whose_parent_was_detached_since_the_read_conflicts() {
        let store = planted().await;
        let e = edge("hall", "has_sensor", "m3");
        let read = |keys| store.get_vertices(keys);
        let write = |w| async {
            for (source, label, target) in [
                ("hall", "has_sensor", "m1"),
                ("hall", "has_sensor", "m2"),
                ("north", "has_building", "hall"),
            ] {
                store.detach(source, label, target).await.unwrap();
            }
            store.put_edge(w).await
        };
        let found = add_edge(&e, &Properties::new(), &trees(), read, write).await;

        assert_eq!(found, Err(GraphError::Conflict));
        assert_eq!(store.place("m3", "org"), (vec![], 0));
        assert_eq!(store.place("hall", "org"), (vec![], 0));
        assert_eq!(store.closure(), ["org#acme: site#001#north"]);
    }

    /// Given m1 moved under zeta, and hall has_sensor m1 added again without the tree declared,
    /// between the read and the write of a detach of hall has_sensor m1, when that write runs,
    /// then it is refused as a conflict.
    #[tokio::test]
    async fn a_detach_of_a_child_that_moved_since_the_read_conflicts() {
        let store = planted().await;
        let read = |keys| store.get_vertices(keys);
        let write = |w| async {
            store.detach("hall", "has_sensor", "m1").await.unwrap();
            store.attach("zeta", "has_sensor", "m1").await.unwrap();
            store.add("hall", "has_sensor", "m1").await.unwrap();
            store.delete_edge(w).await
        };
        let e = edge("hall", "has_sensor", "m1");
        let found = remove_edge(&e, &trees(), read, write).await;
        assert_eq!(found, Err(GraphError::Conflict));
        assert_eq!(store.place("m1", "org"), (names(&["zeta"]), 0));
    }

    /// Given hall has_sensor m3 added without the tree declared, read for a removal with org
    /// declared (m3 not in the tree, so no detach), when the edge is removed and added again
    /// with the tree declared before the write, then the write is refused as a conflict and
    /// writes nothing: m3 stays attached with its edge.
    #[tokio::test]
    async fn a_removal_of_an_edge_attached_since_the_read_conflicts() {
        let store = planted().await;
        store.add("hall", "has_sensor", "m3").await.unwrap();
        let before = RefCell::new(BTreeMap::new());
        let read = |keys| store.get_vertices(keys);
        let write = |w| async {
            store.remove("hall", "has_sensor", "m3").await.unwrap();
            store.attach("hall", "has_sensor", "m3").await.unwrap();
            *before.borrow_mut() = store.0.borrow().clone();
            store.delete_edge(w).await
        };
        let e = edge("hall", "has_sensor", "m3");
        let found = remove_edge(&e, &trees(), read, write).await;

        assert_eq!(found, Err(GraphError::Conflict));
        assert_eq!(*store.0.borrow(), before.into_inner());
        assert_eq!(
            store.place("m3", "org"),
            (names(&["acme", "north", "hall"]), 0)
        );
    }

    /// Given no vertex m9, read for a removal of hall has_sensor m9 with org declared, when m9
    /// is added and attached under hall before the write, then the write is refused as a
    /// conflict and writes nothing.
    #[tokio::test]
    async fn a_removal_whose_child_was_added_and_attached_since_the_read_conflicts() {
        let store = planted().await;
        let before = RefCell::new(BTreeMap::new());
        let read = |keys| store.get_vertices(keys);
        let write = |w| async {
            store
                .add_vertex(&vertex("m9", "sensor", &[]))
                .await
                .unwrap();
            store.attach("hall", "has_sensor", "m9").await.unwrap();
            *before.borrow_mut() = store.0.borrow().clone();
            store.delete_edge(w).await
        };
        let e = edge("hall", "has_sensor", "m9");
        let found = remove_edge(&e, &trees(), read, write).await;

        assert_eq!(found, Err(GraphError::Conflict));
        assert_eq!(*store.0.borrow(), before.into_inner());
    }

    /// Given the planted tree and zeta has_sensor m3 added without the tree declared, when that
    /// edge and the tree edges are removed leaf first with org declared, then hall, m1 and m3
    /// can be deleted and no item of theirs is left: no vertex, edge, place or closure item.
    #[tokio::test]
    async fn a_vertex_deleted_after_detaching_leaves_no_tree_state() {
        let store = planted().await;
        store.add("zeta", "has_sensor", "m3").await.unwrap();
        store.detach("zeta", "has_sensor", "m3").await.unwrap();
        for (source, label, target) in [
            ("hall", "has_sensor", "m1"),
            ("hall", "has_sensor", "m2"),
            ("north", "has_building", "hall"),
        ] {
            store.detach(source, label, target).await.unwrap();
        }
        for id in ["hall", "m1", "m3"] {
            store.delete(id, &Indexes::new()).await.unwrap();
        }

        let items = store.0.borrow();
        let mentions = |id: &str| {
            let id = format!("#{id}");
            items
                .keys()
                .any(|k| k.pk.ends_with(&id) || k.sk.ends_with(&id))
        };
        for id in ["hall", "m1", "m3"] {
            assert!(!mentions(id), "{id} left behind");
        }
        drop(items);
        assert_eq!(store.closure(), ["org#acme: site#001#north"]);
        assert_eq!(store.place("north", "org"), (names(&["acme"]), 0));
    }

    /// Given storage reports a conflict with another write, then every write reports the
    /// retryable `Conflict`.
    #[tokio::test]
    async fn a_storage_conflict_is_reported_as_retryable() {
        let conflict = || async { Err(StoreError::Conflict) };
        let e = edge("alice", "knows", "bob");
        let alice = vertex("alice", "person", &[]);
        let indexes = Indexes::new();
        assert_eq!(
            add_vertex(&alice, &indexes, |_| conflict()).await,
            Err(GraphError::Conflict)
        );
        let read = |_| async { Ok(vec![]) };
        assert_eq!(
            add_edge(&e, &Properties::new(), &Trees::new(), read, |_| conflict()).await,
            Err(GraphError::Conflict)
        );
        let read = |_| async { Ok(vec![]) };
        assert_eq!(
            remove_edge(&e, &Trees::new(), read, |_| conflict()).await,
            Err(GraphError::Conflict)
        );
        assert_eq!(
            update_edge(&e, &BTreeMap::new(), |_| conflict()).await,
            Err(GraphError::Conflict)
        );
    }

    #[tokio::test]
    async fn throttling_is_reported_as_retryable() {
        let failed = edges(Direction::Out, &v("alice"), None, |_| async {
            Err(StoreError::Throttled)
        })
        .await;
        assert_eq!(failed, Err(GraphError::Throttled));
    }

    #[tokio::test]
    async fn a_storage_failure_is_passed_on() {
        let failed = add_edge(
            &edge("alice", "knows", "bob"),
            &Properties::new(),
            &Trees::new(),
            |_| async { Ok(vec![]) },
            |_| async { Err(StoreError::Other("throttled".into())) },
        )
        .await;
        assert_eq!(failed, Err(GraphError::Storage("throttled".into())));

        let failed = edges(Direction::Out, &v("alice"), None, |_| async {
            Err(StoreError::Other("throttled".into()))
        })
        .await;
        assert_eq!(failed, Err(GraphError::Storage("throttled".into())));
    }

    /// Given storage closures whose futures are `Send`, when any graph operation is called,
    /// then its future is `Send`.
    #[test]
    fn operations_over_send_closures_are_send() {
        use std::future::{Ready, ready};
        fn assert_send<T: Send>(_: T) {}
        fn written<W>(_: W) -> Ready<Result<(), StoreError>> {
            ready(Ok(()))
        }
        fn record(_: Key) -> Ready<Result<Option<Record>, StoreError>> {
            ready(Ok(None))
        }
        fn records(_: Vec<Key>) -> Ready<Result<Vec<(Key, Record)>, StoreError>> {
            ready(Ok(Vec::new()))
        }
        fn edge_items(_: Key) -> Ready<Result<Vec<EdgeItem>, StoreError>> {
            ready(Ok(Vec::new()))
        }
        let vertex = Vertex {
            id: v("a"),
            label: Label::parse("person").unwrap(),
            properties: Properties::new(),
        };
        let edge = Edge {
            source: v("a"),
            label: Label::parse("knows").unwrap(),
            target: v("b"),
        };
        let (indexes, trees, changes) = (Indexes::new(), Trees::new(), BTreeMap::new());
        assert_send(add_vertex(&vertex, &indexes, written));
        assert_send(get_vertex(&vertex.id, record));
        assert_send(update_vertex(
            &vertex.id, &changes, &indexes, record, written,
        ));
        assert_send(delete_vertex(&vertex.id, &indexes, record, written));
        assert_send(add_edge(
            &edge,
            &Properties::new(),
            &trees,
            records,
            written,
        ));
        assert_send(update_edge(&edge, &changes, written));
        assert_send(remove_edge(&edge, &trees, records, written));
        assert_send(edges(Direction::Out, &vertex.id, None, edge_items));
    }
}
