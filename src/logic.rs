//! Graph operations. Pure: storage is passed in as closures, so tests run on an in-memory set.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use futures_util::future::try_join_all;

use crate::domain::{
    Direction, Edge, EdgeWithProperties, Indexes, Label, Labels, Parent, ParseError, Predicate,
    Properties, PropertyKey, Shards, Tree, TreeName, Trees, Value, Vertex, VertexId, Writes,
};

use crate::keys::{
    Attach, Detach, END, EdgeDelete, EdgeIndexKeys, EdgeItem, EdgeReindex, EdgeUpdate, EdgeWrite,
    IndexItem, IndexKeys, Indexed, IndexedEdge, Key, MAX_PATH, Membership, Record, Rehang, Rehung,
    Reindex, Stay, TreePath, VertexDelete, VertexUpdate, VertexWrite, children_partition,
    children_sort, earlier_index_keys, edge_from_key, edge_key, edge_partition_of, edge_prefix,
    index_key, label_partition, membership_key, range_key, subtree_partition,
    vertex_from_membership_key, vertex_key,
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
    /// Its tree edges went without the tree declared: add the edge back, then remove it declared.
    #[error("vertex {1:?} still has a parent or children in tree {0:?}; detach it first")]
    VertexInTree(TreeName, VertexId),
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
    /// A split write stopped part way: some index items of the vertex are missing, and an
    /// update may not have changed every property. Run `reindex_vertex`, then repeat the write.
    #[error(
        "the write of {0:?} stopped part way: run reindex_vertex on it, then repeat the write: {1}"
    )]
    WriteIncomplete(VertexId, Box<GraphError>),
    #[error("vertex {1:?} already has a parent in tree {0:?}")]
    TreeParentExists(TreeName, VertexId),
    #[error("vertex {1:?} has children in tree {0:?}; only a leaf is attached or detached")]
    TreeHasChildren(TreeName, VertexId),
    #[error(
        "the path of the new child would be {0} bytes; a DynamoDB sort key holds at most 1,024"
    )]
    PathTooLong(usize),
    #[error("tree {0:?} is not declared, so no index answers its tree steps")]
    NotPathIndexed(TreeName),
    #[error(
        "edge label {0:?} is not one the tree's path index declares, so its edges are not indexed"
    )]
    NotEdgeIndexed(Label),
    #[error("an edge from vertex {1:?} to itself cannot be an edge of tree {0:?}")]
    TreeLoop(TreeName, VertexId),
    #[error("edge label {1:?} is not one of tree {0:?}'s edges")]
    NotTreeEdge(TreeName, Label),
    /// shortcut: a move rewrites the tree edge as a plain edge.
    #[error(
        "edge label {0:?} is in another tree or an edge index too, so a move cannot rewrite it"
    )]
    MoveShared(Label),
    /// The top of the subtree has moved, but some vertices below it have not yet: call
    /// `move_subtree` again with the same arguments to finish.
    #[error("the move of {0:?} stopped part way: call move_subtree again to finish it: {1}")]
    MoveIncomplete(VertexId, Box<GraphError>),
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
    let index = new_index(vertex, indexes)?;
    let operations = 1 + index.len();
    if operations > MAX_TRANSACTION {
        return Err(GraphError::TransactionTooLarge(operations));
    }
    put_new(vertex, index, put_vertex_fn).await
}

/// The index items a new `vertex` gets from `indexes`.
fn new_index(vertex: &Vertex, indexes: &Indexes) -> Result<Vec<Key>, GraphError> {
    let mut index = Vec::new();
    for (key, value) in &vertex.properties {
        check_range_text(indexes, key, value)?;
        index.extend(index_items(indexes, &vertex.id, key, value));
    }
    Ok(index)
}

async fn put_new<F, Fut>(
    vertex: &Vertex,
    index: Vec<Key>,
    put_vertex_fn: F,
) -> Result<(), GraphError>
where
    F: FnOnce(VertexWrite) -> Fut,
    Fut: Future<Output = Result<(), StoreError>>,
{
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

/// As [`add_vertex`], for [`Writes::Split`]: a vertex with more
/// than 99 index items is put with the first 99, and the rest follow as in [`reindex_vertex`]
/// (a strong read with `get_vertex_fn`, then updates of 99 with `update_vertex_fn`). If they
/// fail, the vertex exists without them: [`GraphError::WriteIncomplete`], repaired by
/// [`reindex_vertex`].
pub async fn add_vertex_split<F, Fut, G, GF, W, WF>(
    vertex: &Vertex,
    indexes: &Indexes,
    put_vertex_fn: F,
    get_vertex_fn: G,
    update_vertex_fn: W,
) -> Result<(), GraphError>
where
    F: FnOnce(VertexWrite) -> Fut,
    Fut: Future<Output = Result<(), StoreError>>,
    G: FnOnce(Key) -> GF,
    GF: Future<Output = Result<Option<Record>, StoreError>>,
    W: Fn(VertexUpdate) -> WF,
    WF: Future<Output = Result<(), StoreError>>,
{
    let mut index = new_index(vertex, indexes)?;
    let rest = index.split_off(index.len().min(REINDEX_CHUNK));
    put_new(vertex, index, put_vertex_fn).await?;
    if rest.is_empty() {
        return Ok(());
    }
    let id = &vertex.id;
    (reindex_vertex(id, indexes, Writes::Split, get_vertex_fn, update_vertex_fn).await)
        .map_err(|e| GraphError::WriteIncomplete(id.clone(), Box::new(e)))
}

/// Sets (`Some`) or removes (`None`) properties of vertex `id`; its label stays. Reads the vertex
/// with `get_vertex_fn`, strongly consistent (a stale read refuses a vertex just added as
/// missing), then `update_vertex_fn` must apply the write atomically, writing nothing
/// and failing with `StoreError::Missing` if the vertex is gone or `StoreError::Conflict` if its
/// revision or creation stamp differ from the read. Only properties whose value changes get new index items.
///
/// The write also carries the vertex's membership items, told by the read: its copies of the
/// properties change with it. Before the read, one is counted for each of `trees`; after it,
/// the write as built is counted, membership items of trees no longer declared included.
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
    trees: &Trees,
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
    // per index kind declared, plus the vertex update and its membership items.
    let kinds = |key| {
        indexes
            .get(key)
            .map_or(0, |k| k.equality() as usize + k.range() as usize)
    };
    let memberships = trees.iter().count();
    let operations = 1 + memberships + changes.keys().map(|key| 2 * kinds(key)).sum::<usize>();
    if operations > MAX_TRANSACTION {
        return Err(GraphError::TransactionTooLarge(operations));
    }
    let Some((write, (before, after))) =
        planned_update(id, changes, indexes, get_vertex_fn).await?
    else {
        return Ok(());
    };
    let (delete, put) = (write.delete.len(), write.put.len());
    // The vertex must stay deletable in one transaction; an update that shrinks it may pass.
    if 1 + after > MAX_TRANSACTION && after > before {
        return Err(GraphError::TransactionTooLarge(1 + after));
    }
    // Exact now: the stored places may name trees the caller no longer declares.
    let operations = 1 + write.membership.len() + delete + put;
    if operations > MAX_TRANSACTION {
        return Err(GraphError::TransactionTooLarge(operations));
    }
    update_vertex_fn(write).await.map_err(|e| updated(id, e))
}

/// The write that applies `changes` to vertex `id` as read with `get_vertex_fn`, with the
/// numbers of index items the vertex holds before and after it; `None` when no value changes.
async fn planned_update<G, GF>(
    id: &VertexId,
    changes: &BTreeMap<PropertyKey, Option<Value>>,
    indexes: &Indexes,
    get_vertex_fn: G,
) -> Result<Option<(VertexUpdate, (usize, usize))>, GraphError>
where
    G: FnOnce(Key) -> GF,
    GF: Future<Output = Result<Option<Record>, StoreError>>,
{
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
    let corrupt = |_| GraphError::CorruptVertex(id.clone());
    let membership: Vec<Key> = (record.trees.iter())
        .filter(|(_, place)| place.path.is_some())
        .map(|(tree, _)| Ok(membership_key(&TreeName::parse(tree).map_err(corrupt)?, id)))
        .collect::<Result<_, GraphError>>()?;
    let properties = parse_vertex(id, record)?.properties;
    let (mut delete, mut put, mut changed) = (Vec::new(), Vec::new(), BTreeMap::new());
    let mut stale = Vec::new();
    for (k, new) in changes {
        let old = properties.get(k);
        if old != new.as_ref() {
            delete.extend(old.iter().flat_map(|v| index_items(indexes, id, k, v)));
            stale.extend(old.iter().flat_map(|v| stale_items(indexes, id, k, v)));
            put.extend(new.iter().flat_map(|v| index_items(indexes, id, k, v)));
            changed.insert(k.as_str().to_owned(), new.clone());
        }
    }
    // Nothing to write: a revision bump alone would only make concurrent writers conflict.
    if changed.is_empty() {
        return Ok(None);
    }
    // A number that changes type only (20 to 20.0) keeps its index items: one transaction may
    // not touch an item twice.
    let kept: BTreeSet<Key> = delete.iter().filter(|k| put.contains(k)).cloned().collect();
    delete.retain(|k| !kept.contains(k));
    put.retain(|k| !kept.contains(k));
    let before: usize = (properties.iter())
        .map(|(k, v)| index_items(indexes, id, k, v).len())
        .sum();
    let after = before - delete.len() + put.len();
    // Earlier layouts' items go too, but are not what the vertex holds.
    delete.extend(stale);
    let write = VertexUpdate {
        key,
        revision,
        born,
        changes: changed,
        delete,
        put,
        membership,
    };
    Ok(Some((write, (before, after))))
}

fn updated(id: &VertexId, e: StoreError) -> GraphError {
    match e {
        StoreError::Missing(_) => GraphError::VertexMissing(id.clone()),
        e => storage(e),
    }
}

/// The most property changes in one update of a split write: DynamoDB caps an update
/// expression at 4 KB, and each change takes about 15 bytes of it.
const CHANGES_PER_WRITE: usize = 100;

/// Index items of vertex `key` deleted, then put, in updates of at most 99 that change no
/// property, the first at `revision`, each on the revision the one before left; the revision
/// after them, or the one a failed update was made at.
async fn index_chunks<W, WF>(
    key: &Key,
    born: &str,
    revision: u64,
    delete: Vec<Key>,
    put: Vec<Key>,
    update_vertex_fn: &W,
) -> Result<u64, (u64, StoreError)>
where
    W: Fn(VertexUpdate) -> WF,
    WF: Future<Output = Result<(), StoreError>>,
{
    let items: Vec<(Key, bool)> = (delete.into_iter().map(|k| (k, false)))
        .chain(put.into_iter().map(|k| (k, true)))
        .collect();
    let mut revision = revision;
    for chunk in items.chunks(REINDEX_CHUNK) {
        let pick = |kept: bool| {
            (chunk.iter())
                .filter(move |(_, p)| *p == kept)
                .map(|(k, _)| k.clone())
        };
        let write = VertexUpdate {
            key: key.clone(),
            revision,
            born: born.to_owned(),
            changes: BTreeMap::new(),
            delete: pick(false).collect(),
            put: pick(true).collect(),
            membership: Vec::new(),
        };
        update_vertex_fn(write).await.map_err(|e| (revision, e))?;
        revision += 1;
    }
    Ok(revision)
}

/// As [`update_vertex`], for [`Writes::Split`]: a write that
/// does not fit one transaction is split, in an order that never leaves an index item its
/// vertex's values do not explain: the old values' index items deleted (in updates of 99), the
/// properties changed (100 a write, with the membership items), the new values' items put.
/// A write that fits is one transaction, as in [`update_vertex`].
///
/// If a write after the first fails, the result is [`GraphError::WriteIncomplete`]: some
/// index items are missing, and some changes may not be written. Run [`reindex_vertex`], then
/// call this again; it writes only what still differs.
pub async fn update_vertex_split<G, GF, W, WF>(
    id: &VertexId,
    changes: &BTreeMap<PropertyKey, Option<Value>>,
    indexes: &Indexes,
    get_vertex_fn: G,
    update_vertex_fn: W,
) -> Result<(), GraphError>
where
    G: FnOnce(Key) -> GF,
    GF: Future<Output = Result<Option<Record>, StoreError>>,
    W: Fn(VertexUpdate) -> WF,
    WF: Future<Output = Result<(), StoreError>>,
{
    let Some((write, _)) = planned_update(id, changes, indexes, get_vertex_fn).await? else {
        return Ok(());
    };
    let operations = 1 + write.membership.len() + write.delete.len() + write.put.len();
    if operations <= MAX_TRANSACTION && write.changes.len() <= CHANGES_PER_WRITE {
        return update_vertex_fn(write).await.map_err(|e| updated(id, e));
    }
    let VertexUpdate {
        key,
        revision,
        born,
        changes,
        delete,
        put,
        membership,
    } = write;
    // A failure at the first write leaves nothing written; any later one leaves the vertex
    // part way.
    let incomplete = |(at, e): (u64, StoreError)| match at == revision {
        true => updated(id, e),
        false => GraphError::WriteIncomplete(id.clone(), Box::new(updated(id, e))),
    };
    let mut at = index_chunks(&key, &born, revision, delete, Vec::new(), &update_vertex_fn)
        .await
        .map_err(incomplete)?;
    let changes: Vec<(String, Option<Value>)> = changes.into_iter().collect();
    for group in changes.chunks(CHANGES_PER_WRITE) {
        let write = VertexUpdate {
            key: key.clone(),
            revision: at,
            born: born.clone(),
            changes: group.iter().cloned().collect(),
            delete: Vec::new(),
            put: Vec::new(),
            membership: membership.clone(),
        };
        update_vertex_fn(write)
            .await
            .map_err(|e| incomplete((at, e)))?;
        at += 1;
    }
    index_chunks(&key, &born, at, Vec::new(), put, &update_vertex_fn)
        .await
        .map_err(incomplete)?;
    Ok(())
}

/// Deletes vertex `id` and its index items. Reads the vertex with `get_vertex_fn`, strongly
/// consistent as in [`update_vertex`], then
/// `delete_vertex_fn` must apply the delete atomically, writing nothing and failing with
/// `StoreError::Missing` if the vertex is gone, `StoreError::Conflict` if its revision or
/// creation stamp differ from the read,
/// else `StoreError::HasEdges` if it counts edge items. Edges are not removed with it: more than
/// 100 items cannot go in one transaction. A vertex with no edges that still has a parent or
/// children in a tree is refused after the read ([`GraphError::VertexInTree`]).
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
    let (write, _) = planned_delete(id, indexes, get_vertex_fn).await?;
    let operations = 1 + write.index.len();
    if operations > MAX_TRANSACTION {
        return Err(GraphError::TransactionTooLarge(operations));
    }
    delete_vertex_fn(write).await.map_err(|e| deleted(id, e))
}

/// The delete of vertex `id` as read with `get_vertex_fn`, and its degree as read.
async fn planned_delete<G, GF>(
    id: &VertexId,
    indexes: &Indexes,
    get_vertex_fn: G,
) -> Result<(VertexDelete, u64), GraphError>
where
    G: FnOnce(Key) -> GF,
    GF: Future<Output = Result<Option<Record>, StoreError>>,
{
    let key = vertex_key(id);
    let Some(record) = get_vertex_fn(key.clone()).await.map_err(storage)? else {
        return Err(GraphError::VertexMissing(id.clone()));
    };
    let (revision, born, degree) = (record.revision, record.born.clone(), record.degree);
    // A place left behind would keep its index items. Refused from the read even with edges,
    // so an undeclared edge removal racing this delete cannot let it through.
    let placed = (record.trees.iter()).find(|(_, p)| !p.ancestors.is_empty() || p.children > 0);
    if let Some((tree, _)) = placed {
        if record.degree > 0 {
            return Err(GraphError::VertexHasEdges(id.clone()));
        }
        let tree = TreeName::parse(tree).map_err(|_| GraphError::CorruptVertex(id.clone()))?;
        return Err(GraphError::VertexInTree(tree, id.clone()));
    }
    let vertex = parse_vertex(id, record)?;
    let index: Vec<Key> = (vertex.properties.iter())
        .flat_map(|(k, value)| {
            let stale = stale_items(indexes, id, k, value);
            index_items(indexes, id, k, value).into_iter().chain(stale)
        })
        .collect();
    let write = VertexDelete {
        key,
        revision,
        born,
        index,
    };
    Ok((write, degree))
}

fn deleted(id: &VertexId, e: StoreError) -> GraphError {
    match e {
        StoreError::Missing(_) => GraphError::VertexMissing(id.clone()),
        StoreError::HasEdges => GraphError::VertexHasEdges(id.clone()),
        e => storage(e),
    }
}

/// As [`delete_vertex`], for [`Writes::Split`]: a vertex with
/// more than 99 index items has the others deleted first, in updates of 99 that change no
/// property (`update_vertex_fn`), then the vertex with the last 99. A vertex with edges is
/// refused from the read, before any write. If a write after the first fails, the vertex is
/// left with some index items missing: [`GraphError::WriteIncomplete`]; call this again (or
/// [`reindex_vertex`] to keep the vertex).
pub async fn delete_vertex_split<G, GF, W, WF, D, DF>(
    id: &VertexId,
    indexes: &Indexes,
    get_vertex_fn: G,
    update_vertex_fn: W,
    delete_vertex_fn: D,
) -> Result<(), GraphError>
where
    G: FnOnce(Key) -> GF,
    GF: Future<Output = Result<Option<Record>, StoreError>>,
    W: Fn(VertexUpdate) -> WF,
    WF: Future<Output = Result<(), StoreError>>,
    D: FnOnce(VertexDelete) -> DF,
    DF: Future<Output = Result<(), StoreError>>,
{
    let (mut write, degree) = planned_delete(id, indexes, get_vertex_fn).await?;
    if write.index.len() < MAX_TRANSACTION {
        return delete_vertex_fn(write).await.map_err(|e| deleted(id, e));
    }
    // The index deletes come first, so the vertex must be deletable when they are done.
    if degree > 0 {
        return Err(GraphError::VertexHasEdges(id.clone()));
    }
    let revision = write.revision;
    let incomplete = |at: u64, e: GraphError| match at == revision {
        true => e,
        false => GraphError::WriteIncomplete(id.clone(), Box::new(e)),
    };
    let last = write.index.split_off(write.index.len() - REINDEX_CHUNK);
    let first = std::mem::replace(&mut write.index, last);
    let at = (index_chunks(
        &write.key,
        &write.born,
        revision,
        first,
        Vec::new(),
        &update_vertex_fn,
    )
    .await)
        .map_err(|(at, e)| incomplete(at, updated(id, e)))?;
    write.revision = at;
    delete_vertex_fn(write)
        .await
        .map_err(|e| incomplete(at, deleted(id, e)))
}

/// Deletes vertex `id` with all its edges, one edge removal after another, then the vertex. Not
/// atomic: each step is its own write and leaves a valid graph, so if one fails, the edges
/// before it are gone, the vertex stays, and the call can simply be made again.
///
/// The edges are listed with `query_edges_fn` (every edge item under a prefix) and removed with
/// `remove_edge_fn`, which must apply the tree rules as [`remove_edge_indexed`] does: plain
/// edges first, then the edges to its children in `trees`, the edge to its own parent last, so
/// it is a leaf when it is detached. An edge already gone counts as removed; any other error,
/// [`GraphError::ReindexIncomplete`] of a neighbour included, is returned as it is. A child
/// with children of its own is refused ([`GraphError::TreeHasChildren`]). An edge added in the
/// meantime makes `delete_vertex_fn` refuse with [`GraphError::VertexHasEdges`].
pub async fn delete_vertex_cascade<E, EF, R, RF, D, DF>(
    id: &VertexId,
    trees: &Trees,
    query_edges_fn: E,
    remove_edge_fn: R,
    delete_vertex_fn: D,
) -> Result<(), GraphError>
where
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    R: Fn(Edge) -> RF,
    RF: Future<Output = Result<(), GraphError>>,
    D: FnOnce() -> DF,
    DF: Future<Output = Result<(), GraphError>>,
{
    let (out, in_) = futures_util::future::try_join(
        edges(Direction::Out, id, None, &query_edges_fn),
        edges(Direction::In, id, None, &query_edges_fn),
    )
    .await?;
    // Where the edge stands for this vertex: 0 plain, 1 to a child, 2 to its parent.
    let rank = |edge: &Edge| {
        (tree_roles(edge, trees).iter())
            .map(|(.., parent, child)| match (*parent == id, *child == id) {
                (_, true) => 2,
                (true, _) => 1,
                _ => 0,
            })
            .max()
            .unwrap_or(0)
    };
    // A self-loop is listed from both ends; the set keeps it once.
    let all: BTreeSet<Edge> = out.into_iter().chain(in_).map(|e| e.edge).collect();
    let mut ordered: Vec<Edge> = all.into_iter().collect();
    ordered.sort_by_key(|edge| rank(edge));
    // One after another: each removal updates this vertex's degree, and DynamoDB cancels
    // transactions on one item at once.
    for edge in ordered {
        match remove_edge_fn(edge).await {
            Ok(()) | Err(GraphError::EdgeMissing(_)) => {}
            Err(e) => return Err(e),
        }
    }
    delete_vertex_fn().await
}

/// Rewrites the value index items of vertex `id` to what `indexes` asks for now: the backfill
/// after a key is declared, and the repair of a write that stopped halfway. Reads the vertex
/// strongly with `get_vertex_fn`, then for each of its properties puts the items the
/// declaration asks for and deletes the other items its value could have, in updates of at most
/// 99 items that change no property (`update_vertex_fn`, as in [`update_vertex`]), one after
/// another, each on the revision the one before left. With [`Writes::Atomic`] more than 99
/// items are refused ([`GraphError::TransactionTooLarge`]), so the vertex can still be deleted in
/// one transaction. Not atomic, but every step leaves only
/// items the vertex's values explain; a [`GraphError::Conflict`] means another writer changed
/// the vertex meanwhile: call again.
///
/// Deleting an item that is not there costs a write as well. Items for values the vertex no
/// longer holds (changed while their key was not declared) are not found, so they stay.
pub async fn reindex_vertex<G, GF, W, WF>(
    id: &VertexId,
    indexes: &Indexes,
    writes: Writes,
    get_vertex_fn: G,
    update_vertex_fn: W,
) -> Result<(), GraphError>
where
    G: FnOnce(Key) -> GF,
    GF: Future<Output = Result<Option<Record>, StoreError>>,
    W: Fn(VertexUpdate) -> WF,
    WF: Future<Output = Result<(), StoreError>>,
{
    let key = vertex_key(id);
    let Some(record) = get_vertex_fn(key.clone()).await.map_err(storage)? else {
        return Err(GraphError::VertexMissing(id.clone()));
    };
    let (revision, born) = (record.revision, record.born.clone());
    let vertex = parse_vertex(id, record)?;
    let (mut put, mut delete) = (BTreeSet::new(), BTreeSet::new());
    for (k, value) in &vertex.properties {
        check_range_text(indexes, k, value)?;
        put.extend(index_items(indexes, id, k, value));
        delete.extend(
            index_key(k, value, id, Shards::ONE)
                .into_iter()
                .chain(range_key(k, value, id, Shards::ONE))
                .chain(index_key(k, value, id, indexes.shards(k)))
                .chain(range_key(k, value, id, indexes.shards(k)))
                .chain(stale_items(indexes, id, k, value))
                .chain(earlier_index_keys(k, value, id)),
        );
    }
    // With atomic writes a vertex must stay deletable in one transaction.
    if writes == Writes::Atomic && 1 + put.len() > MAX_TRANSACTION {
        return Err(GraphError::TransactionTooLarge(1 + put.len()));
    }
    let delete: Vec<Key> = delete.difference(&put).cloned().collect();
    let put = put.into_iter().collect();
    index_chunks(&key, &born, revision, delete, put, &update_vertex_fn)
        .await
        .map_err(|(_, e)| updated(id, e))?;
    Ok(())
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
    /// Its path in each path-indexed tree where it has a parent.
    pub paths: BTreeMap<TreeName, TreePath>,
}

/// The vertex an index item holds, with its path.
pub(crate) fn indexed_vertex(item: IndexItem) -> Result<(Vertex, TreePath), GraphError> {
    let corrupt = || GraphError::CorruptKey(item.key.clone());
    let id = vertex_from_membership_key(&item.key).ok_or_else(corrupt)?;
    let record = Record {
        label: item.label.ok_or_else(corrupt)?,
        properties: item.properties,
        degree: 0,
        revision: 0,
        born: String::new(),
        trees: BTreeMap::new(),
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
        let (mut ancestry, mut paths) = (Ancestry::new(), BTreeMap::new());
        for (name, place) in &record.trees {
            let corrupt = |_| GraphError::CorruptVertex(id.clone());
            let tree = TreeName::parse(name).map_err(corrupt)?;
            let ancestors = ancestors_in(id, &record, &tree)?;
            if let Some(path) = &place.path {
                paths.insert(tree.clone(), path.clone());
            }
            if !ancestors.is_empty() {
                ancestry.insert(tree, ancestors);
            }
        }
        Ok(Placed {
            vertex: parse_vertex(id, record)?,
            ancestry,
            paths,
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
    let shards = indexes.shards(key);
    let equality = kind
        .equality()
        .then(|| index_key(key, value, id, shards))
        .flatten();
    let range = kind
        .range()
        .then(|| range_key(key, value, id, shards))
        .flatten();
    equality.into_iter().chain(range).collect()
}

/// The items of the layouts `indexes` says `key` had before, to delete.
fn stale_items(indexes: &Indexes, id: &VertexId, key: &PropertyKey, value: &Value) -> Vec<Key> {
    (indexes.earlier(key))
        .flat_map(|shards| {
            [
                index_key(key, value, id, shards),
                range_key(key, value, id, shards),
            ]
        })
        .flatten()
        .collect()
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
/// `StoreError::Missing` if a `degree` key is absent, else `StoreError::Conflict` if an `attach`
/// or `indexed` no longer holds, else `StoreError::AlreadyExists` if a `put` key exists (when several
/// fail, DynamoDB reports the first failed operation instead of this order); nothing
/// is written in any case. With `trees` declared, each indexed by path, an edge of a declared tree
/// attaches its child end under its parent end there, in the same transaction: first both
/// vertices are read with `get_vertices_fn` (only then), strongly consistent: a stale read
/// refuses what it does not see yet. The child must have no parent
/// ([`GraphError::TreeParentExists`]) and no children ([`GraphError::TreeHasChildren`]) in that
/// tree, and differ from the parent ([`GraphError::TreeLoop`], refused before any storage call).
/// The write holds only if what was read still holds, else [`GraphError::Conflict`]: read again
/// and retry. There is no backfill: an edge added without its tree declared is not in the tree.
///
/// The attach writes the child's membership item, so it is 5 operations at any depth. The child's path is the parent's as read
/// plus the parent's next ordinal in that tree, counted by `next_ordinal_fn` (one call per tree
/// attached in, only once nothing read refuses it; a gap if the write then fails), so siblings
/// attached at once do not conflict; a parent gone since the read is
/// [`GraphError::VertexMissing`]. A parent moved
/// since the read is a [`GraphError::Conflict`], as is a child whose revision moved since: the
/// attach copies its properties, and moves its revision on. A path over 1,024 bytes is refused
/// ([`GraphError::PathTooLong`], after the read; when only a component longer than 2 bytes
/// passes it, after the count, which leaves a gap).
///
/// An edge of a label a tree declares in its `edge_labels` reads its source first, strongly
/// consistent, and its out-edge item carries the source's place in that tree (none
/// for a source outside it, a root included); the write holds only if the source is still where
/// it was read, else [`GraphError::Conflict`].
///
/// When the tree declares edge labels, an attach there also gives the child's out-edges of those labels
/// their keys: they are read with `query_edges_fn` (strongly consistent, one query per label
/// prefix, none when the child has no edge), and the write holds only if the child's degree is
/// as read and each of them still exists. The edges that fit go in the attach's transaction (95
/// beside its 5 operations); the rest follow once it is done, with
/// `reindex_edges_fn`, as in [`reindex_out_edges`], and keep their old keys until then. An
/// edge removed in between is left out, and then all the child's declared out-edges are queried
/// and written again (one may have been added in its place before the commit); a child moved
/// again in between is left to that move. If a follow-up fails, the attach stays and [`GraphError::ReindexIncomplete`] names the
/// child: run [`reindex_out_edges`] on it.
#[allow(clippy::too_many_arguments)]
pub async fn add_edge_indexed<G, GF, E, EF, F, Fut, R, RF, O, OF>(
    edge: &Edge,
    properties: &Properties,
    trees: &Trees,
    get_vertices_fn: G,
    query_edges_fn: E,
    put_edge_fn: F,
    reindex_edges_fn: R,
    next_ordinal_fn: O,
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
    // Fn: one ordinal per tree the edge attaches its child in.
    O: Fn((Key, String)) -> OF,
    OF: Future<Output = Result<u64, StoreError>>,
{
    let source = vertex_key(&edge.source);
    let roles = tree_roles(edge, trees);
    if let Some((tree, ..)) = roles.first().filter(|_| edge.source == edge.target) {
        return Err(GraphError::TreeLoop((*tree).clone(), edge.source.clone()));
    }
    let declaring: Vec<_> = trees.of_edge_label(&edge.label).collect();
    let read = match (roles.is_empty(), !declaring.is_empty()) {
        (true, false) => HashMap::new(),
        // Outside any tree only the source's place is needed.
        (source_only, _) => read_ends(edge, source_only, get_vertices_fn).await?,
    };
    let mut attach = match roles.is_empty() {
        true => Vec::new(),
        false => {
            attaching(
                edge,
                &roles,
                trees,
                &read,
                &query_edges_fn,
                &next_ordinal_fn,
            )
            .await?
        }
    };
    let indexed = (declaring.into_iter())
        .map(|(tree, declared)| indexed_edge(tree, declared, trees, edge, &read, &attach))
        .collect::<Result<_, _>>()?;
    // The two edge items and two vertex updates, plus the
    // membership item; the child's out-edges given keys fill the rest, and those beyond follow.
    let operations = 4 + attach.len();
    if !attach.is_empty() && operations > MAX_TRANSACTION {
        return Err(GraphError::TransactionTooLarge(operations));
    }
    // Each tree's re-indexed edges take what room the trees before left.
    let mut room = MAX_TRANSACTION - operations;
    let later: Vec<EdgeReindex> = (attach.iter_mut())
        .filter_map(|a| {
            let r = a.reindex.as_mut()?;
            let rest = overflow(
                r,
                &a.child,
                &a.tree,
                Some((&a.index.keys, &a.ancestors)),
                room,
            );
            room -= r.edges.len();
            Some(rest)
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
    followed(edge, trees, later, &query_edges_fn, &reindex_edges_fn).await
}

/// Removes `edge`, uncounting it from its vertices' degrees. `delete_edge_fn` must apply the
/// write atomically: `StoreError::Missing` if a `delete` key is absent, else
/// `StoreError::Conflict` if a `detach` no longer holds (DynamoDB reports the first failed
/// operation instead of this order), writing nothing. With `trees` declared,
/// each indexed by path, an edge of a declared tree,
/// through which its child end hangs under its parent end there, detaches the child in the same
/// transaction: first the child is read with `get_vertices_fn` (only then), strongly
/// consistent: a stale read that does not show the child attached yet is refused as a conflict.
/// Only a leaf is detached ([`GraphError::TreeHasChildren`]); its ancestors, path and membership
/// item go and the parent counts one child less, holding on its revision as read and moving it
/// on, as in [`add_edge_indexed`]. The write holds only if what was read still holds, else
/// [`GraphError::Conflict`]: read again and retry. When the tree declares edge labels, the
/// child's out-edges of those labels lose their keys, read, guarded and split between the
/// transaction and follow-ups with `reindex_edges_fn` as in [`add_edge_indexed`].
pub async fn remove_edge_indexed<G, GF, E, EF, F, Fut, R, RF>(
    edge: &Edge,
    trees: &Trees,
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
        false => detaching(edge, &roles, trees, get_vertices_fn, &query_edges_fn).await?,
    };
    // As in an attach.
    let operations = 4 + detach.len();
    if operations > MAX_TRANSACTION {
        return Err(GraphError::TransactionTooLarge(operations));
    }
    let mut room = MAX_TRANSACTION - operations;
    let later: Vec<EdgeReindex> = (detach.iter_mut())
        .filter_map(|d| {
            let r = d.reindex.as_mut()?;
            let rest = overflow(r, &d.child, &d.tree, None, room);
            room -= r.edges.len();
            Some(rest)
        })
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
    followed(edge, trees, later, &query_edges_fn, &reindex_edges_fn).await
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

/// A declared tree `edge` belongs to, with its parent and its child end.
type Role<'a> = (&'a TreeName, &'a Tree, &'a VertexId, &'a VertexId);

/// The declared trees `edge` belongs to.
fn tree_roles<'a>(edge: &'a Edge, trees: &'a Trees) -> Vec<Role<'a>> {
    (trees.iter())
        .filter(|(_, tree)| tree.edges.contains(&edge.label))
        .map(|(name, tree)| match tree.parent {
            Parent::Source => (name, tree, &edge.source, &edge.target),
            Parent::Target => (name, tree, &edge.target, &edge.source),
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

/// The index part of a write of `edge`, whose label `tree` declares: its source's keys
/// as `read`, and the edge's keys from them, or from an `attach` that places the source now.
fn indexed_edge(
    tree: &TreeName,
    declared: &Tree,
    trees: &Trees,
    edge: &Edge,
    read: &HashMap<Key, Record>,
    attach: &[Attach],
) -> Result<IndexedEdge, GraphError> {
    let source = vertex_key(&edge.source);
    let record = (read.get(&source)).ok_or(GraphError::VertexMissing(edge.source.clone()))?;
    let placing = |a: &&Attach| a.child == source && a.tree == tree.as_str();
    let placed = attach.iter().find(placing).map(|a| &a.index);
    let read = index_keys(tree, declared, &edge.source, record)?;
    let keys = placed.map(|i| &i.keys).or(read.as_ref());
    let ancestors = ancestors_in(&edge.source, record, tree)?;
    Ok(IndexedEdge {
        keys: keys.map(|k| edge_index_keys(k, edge)).transpose()?,
        source,
        tree: tree.as_str().to_owned(),
        read,
        ancestors: ancestors.iter().map(|a| a.as_str().to_owned()).collect(),
        item: edge_key(trees.edge_item(tree, &edge.label), edge),
    })
}

/// `id`'s keys in the tree indexes, from its place in `tree` as `record`ed; `None` while
/// it has no parent there.
fn index_keys(
    tree: &TreeName,
    declared: &Tree,
    id: &VertexId,
    record: &Record,
) -> Result<Option<IndexKeys>, GraphError> {
    let place = record.trees.get(tree.as_str());
    let Some(path) = place.and_then(|p| p.path.clone()) else {
        return Ok(None);
    };
    let corrupt = || GraphError::CorruptVertex(id.clone());
    let ancestors = ancestors_in(id, record, tree)?;
    let label = Label::parse(&record.label).map_err(|_| corrupt())?;
    // A vertex with a path has a parent.
    ancestors.last().ok_or_else(corrupt)?;
    Ok(Some(keys_at(tree, declared, &ancestors, &label, id, path)))
}

/// The keys of `child`, labelled `label`, at `path` under `ancestors` (its parent last).
fn keys_at(
    tree: &TreeName,
    declared: &Tree,
    ancestors: &[VertexId],
    label: &Label,
    child: &VertexId,
    path: TreePath,
) -> IndexKeys {
    // The ancestor at the partition depth heads the child's partition; at or above that depth
    // the child heads its own.
    let head = ancestors.get(declared.partition_depth).unwrap_or(child);
    IndexKeys {
        path,
        subtree: subtree_partition(tree, head),
        labels: label_partition(tree, head, label),
        children: children_partition(tree, &ancestors[ancestors.len() - 1]),
        sibling: children_sort(label, child),
    }
}

/// `edge`'s keys in the labels index, its source having `keys`.
fn edge_index_keys(keys: &IndexKeys, edge: &Edge) -> Result<EdgeIndexKeys, GraphError> {
    let corrupt = || GraphError::CorruptVertex(edge.source.clone());
    Ok(EdgeIndexKeys {
        labels: edge_partition_of(&keys.subtree, &edge.label).ok_or_else(corrupt)?,
        path: keys.path.clone(),
    })
}

/// The attachments of `edge`'s child end under its parent end, one per tree in `roles`, from
/// the `read` of both vertices; refused if a child has a parent or children there. Every
/// refusal is decided before a path component is taken.
async fn attaching<E, EF, O, OF>(
    edge: &Edge,
    roles: &[Role<'_>],
    trees: &Trees,
    read: &HashMap<Key, Record>,
    query_edges_fn: &E,
    next_ordinal_fn: &O,
) -> Result<Vec<Attach>, GraphError>
where
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    O: Fn((Key, String)) -> OF,
    OF: Future<Output = Result<u64, StoreError>>,
{
    let record = |id: &VertexId| {
        read.get(&vertex_key(id))
            .ok_or(GraphError::VertexMissing(id.clone()))
    };
    record(&edge.source)?;
    record(&edge.target)?;
    let mut planned = Vec::new();
    for (tree, declared, parent, child) in roles {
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
        let parent_record = record(parent)?;
        let mut ancestors = ancestors_in(parent, parent_record, tree)?;
        ancestors.push((*parent).clone());
        // The shortest component: a parent with no room at all is refused before the count.
        let above = parent_record.trees.get(tree.as_str());
        let above = above
            .and_then(|p| p.path.as_ref())
            .map_or(0, |p| p.as_str().len());
        if above + 2 > MAX_PATH {
            return Err(GraphError::PathTooLong(above + 2));
        }
        planned.push((
            tree,
            *declared,
            *parent,
            *child,
            child_record,
            label,
            ancestors,
        ));
    }
    // The edge added here gets its keys from its put; re-indexing it too would be a second
    // operation on its item when it already exists.
    let added = edge_key(Direction::Out, edge);
    let added = &added;
    // Each tree's count and its child's edge query are independent: all run at once.
    let read = planned.iter().map(
        |(tree, declared, parent, child, child_record, ..)| async move {
            let key = vertex_key(parent);
            let ordinal = async {
                let ordinal = next_ordinal_fn((key, tree.as_str().to_owned())).await;
                ordinal.map_err(|e| match e {
                    StoreError::Missing(_) => GraphError::VertexMissing((*parent).clone()),
                    e => storage(e),
                })
            };
            let labels = &declared.edge_labels;
            let found = reindexing(labels, child, child_record, Some(added), 0, query_edges_fn);
            futures_util::future::try_join(ordinal, found).await
        },
    );
    let read = try_join_all(read).await?;
    let mut attach = Vec::new();
    for ((tree, declared, parent, child, child_record, label, ancestors), (ordinal, found)) in
        planned.into_iter().zip(read)
    {
        let indexed = indexed(
            tree,
            declared,
            record(parent)?,
            child_record,
            &ancestors,
            &label,
            child,
            ordinal,
        )?;
        let reindex = with_keys(found, Some(&indexed.keys), tree, trees)?;
        attach.push(Attach {
            tree: tree.as_str().to_owned(),
            parent: vertex_key(parent),
            child: vertex_key(child),
            label: label.as_str().to_owned(),
            ancestors: ancestors.iter().map(|a| a.as_str().to_owned()).collect(),
            index: indexed,
            reindex,
        });
    }
    Ok(attach)
}

/// The index keys of `child`, labelled `label` and read as `child_record`, with the path
/// component `ordinal` under the vertex `parent` as read, the last of `ancestors`.
#[allow(clippy::too_many_arguments)]
fn indexed(
    tree: &TreeName,
    declared: &Tree,
    parent: &Record,
    child_record: &Record,
    ancestors: &[VertexId],
    label: &Label,
    child: &VertexId,
    ordinal: u64,
) -> Result<Indexed, GraphError> {
    let parent_place = parent.trees.get(tree.as_str());
    let parent_path = parent_place.and_then(|p| p.path.as_ref());
    let path = TreePath::below(parent_path, ordinal);
    if path.as_str().len() > MAX_PATH {
        return Err(GraphError::PathTooLong(path.as_str().len()));
    }
    Ok(Indexed {
        revision: child_record.revision,
        born: child_record.born.clone(),
        membership: membership_key(tree, child),
        properties: child_record.properties.clone(),
        above: parent_path.cloned(),
        keys: keys_at(tree, declared, ancestors, label, child, path),
    })
}

/// The out-edges of `child`, as `record`ed, of the edge labels `labels`, but `skip`, with
/// the degree they were read at; `None` when the tree declares no edge label. Read strongly,
/// one query per label prefix, none when the child has no edge item but the `known` ones its
/// degree counts.
// shortcut: the child's degree as read guards against edges added or removed since, but not
// against one added and another removed; give edge writes a revision if that ever matters.
async fn reindexing<E, EF>(
    labels: &Labels,
    child: &VertexId,
    record: &Record,
    skip: Option<&Key>,
    known: u64,
    query_edges_fn: &E,
) -> Result<Option<(u64, Vec<(Key, Edge)>)>, GraphError>
where
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
{
    if labels.is_none() {
        return Ok(None);
    }
    let edges = match record.degree.saturating_sub(known) {
        0 => Vec::new(),
        _ => declared_out_edges(labels, child, skip, query_edges_fn).await?,
    };
    Ok(Some((record.degree, edges)))
}

/// What [`reindexing`] `found`, each edge with the keys it gets in `tree` from the child's
/// `keys` (`None`: it loses them).
fn with_keys(
    found: Option<(u64, Vec<(Key, Edge)>)>,
    keys: Option<&IndexKeys>,
    tree: &TreeName,
    trees: &Trees,
) -> Result<Option<Reindex>, GraphError> {
    found
        .map(|(degree, edges)| {
            Ok(Reindex {
                degree,
                edges: keyed(edges, keys, tree, trees)?,
            })
        })
        .transpose()
}

/// Each edge's item in `tree`'s labels index with the keys it gets from its source's `keys`
/// (`None`: it loses them).
fn keyed(
    edges: Vec<(Key, Edge)>,
    keys: Option<&IndexKeys>,
    tree: &TreeName,
    trees: &Trees,
) -> Result<Vec<(Key, Option<EdgeIndexKeys>)>, GraphError> {
    (edges.into_iter())
        .map(|(_, edge)| {
            let item = edge_key(trees.edge_item(tree, &edge.label), &edge);
            Ok((item, keys.map(|k| edge_index_keys(k, &edge)).transpose()?))
        })
        .collect()
}

/// The out-edges of `child` of the edge labels `labels`, but `skip`. Read strongly, one
/// query per label prefix.
async fn declared_out_edges<E, EF>(
    labels: &Labels,
    child: &VertexId,
    skip: Option<&Key>,
    query_edges_fn: &E,
) -> Result<Vec<(Key, Edge)>, GraphError>
where
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
{
    let prefixes = labels.prefixes(Direction::Out, child);
    let found = futures_util::future::try_join_all(prefixes.into_iter().map(query_edges_fn));
    let mut edges = Vec::new();
    for item in found.await.map_err(storage)?.into_iter().flatten() {
        let edge = edge_of(Direction::Out, item.key.clone())?;
        if labels.contains(&edge.label) && Some(&item.key) != skip {
            edges.push((item.key, edge));
        }
    }
    Ok(edges)
}

/// Gives `vertex`'s out-edges of the labels `declared` declares the keys in the labels index
/// that its place in the tree `tree` gives them now, or takes them away when it has none: the
/// repair after [`GraphError::ReindexIncomplete`]. The vertex is read with `get_vertex_fn` and
/// its edges with `query_edges_fn` (one query per label prefix, none without edges), both
/// strongly consistent; the edges are written with `reindex_edges_fn` in chunks of 99, each
/// holding only if the vertex is still where it was read, else [`GraphError::Conflict`]: read
/// again and retry. An edge removed since the read is left out.
pub async fn reindex_out_edges<G, GF, E, EF, R, RF>(
    vertex: &VertexId,
    tree: &TreeName,
    trees: &Trees,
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
    // No label declared: no edge carries keys in this tree, so nothing is read.
    let Some(declared) = trees.get(tree).filter(|d| !d.edge_labels.is_none()) else {
        return Ok(());
    };
    let source = vertex_key(vertex);
    let record = get_vertex_fn(source.clone()).await.map_err(storage)?;
    let record = record.ok_or_else(|| GraphError::VertexMissing(vertex.clone()))?;
    let keys = index_keys(tree, declared, vertex, &record)?;
    let labels = &declared.edge_labels;
    let found = reindexing(labels, vertex, &record, None, 0, &query_edges_fn).await?;
    let found = with_keys(found, keys.as_ref(), tree, trees)?;
    let ancestors = ancestors_in(vertex, &record, tree)?;
    let write = EdgeReindex {
        source,
        tree: tree.as_str().to_owned(),
        keys,
        ancestors: ancestors.iter().map(|a| a.as_str().to_owned()).collect(),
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

/// Moves `vertex`, with everything under it in `tree`, under `parent`: its tree edge from its
/// parent (none for a root) is replaced by one of `label` from `parent`, keeping the old
/// one's properties, in one transaction that also gives `vertex` its new path; then each vertex
/// below gets its new path, top-down, one transaction each. Both ends are read strongly first;
/// refused before any write when `parent` is `vertex` or below it (`TreeLoop`), the label is
/// no tree edge (`NotTreeEdge`) or is shared with another tree or an edge index
/// (`MoveShared`), or the new path is too long. Each vertex's write holds only if it is as read,
/// else `Conflict`. Once the top has moved, a stop is `MoveIncomplete`: call it again, which
/// finds `vertex` under `parent` and finishes the walk (after an inner
/// `ReindexIncomplete`, also run [`reindex_out_edges`] on the vertex it names). Until then
/// the vertices not yet rewritten answer tree reads at their old place. One move per tree at a
/// time: the loop check reads ancestors that are stale below an unfinished move.
#[allow(clippy::too_many_arguments)]
pub async fn move_subtree<G, GF, E, EF, O, OF, M, MF, R, RF>(
    tree: &TreeName,
    vertex: &VertexId,
    parent: &VertexId,
    label: &Label,
    trees: &Trees,
    get_vertices_fn: G,
    query_edges_fn: E,
    next_ordinal_fn: O,
    rehang_fn: M,
    reindex_edges_fn: R,
) -> Result<(), GraphError>
where
    // Fn: the walk reads each level.
    G: Fn(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    O: FnOnce((Key, String)) -> OF,
    OF: Future<Output = Result<u64, StoreError>>,
    M: Fn(Rehang) -> MF,
    MF: Future<Output = Result<(), StoreError>>,
    R: Fn(EdgeReindex) -> RF,
    RF: Future<Output = Result<(), StoreError>>,
{
    let declared = (trees.get(tree)).ok_or_else(|| GraphError::NotPathIndexed(tree.clone()))?;
    let movable = |l: &Label| {
        let other = |(name, t): (&TreeName, &Tree)| {
            (name != tree && t.edges.contains(l)) || t.edge_labels.contains(l)
        };
        match trees.iter().any(other) {
            true => Err(GraphError::MoveShared(l.clone())),
            false => Ok(()),
        }
    };
    if !declared.edges.contains(label) {
        return Err(GraphError::NotTreeEdge(tree.clone(), label.clone()));
    }
    movable(label)?;
    if vertex == parent {
        return Err(GraphError::TreeLoop(tree.clone(), vertex.clone()));
    }
    let keys = vec![vertex_key(vertex), vertex_key(parent)];
    let read: HashMap<Key, Record> = (get_vertices_fn(keys).await.map_err(storage)?)
        .into_iter()
        .collect();
    let record = |id: &VertexId| {
        (read.get(&vertex_key(id))).ok_or_else(|| GraphError::VertexMissing(id.clone()))
    };
    let (moved, under) = (record(vertex)?, record(parent)?);
    let above = ancestors_in(parent, under, tree)?;
    if above.contains(vertex) {
        return Err(GraphError::TreeLoop(tree.clone(), parent.clone()));
    }
    let before = ancestors_in(vertex, moved, tree)?;
    let (toward, down) = match declared.parent {
        Parent::Source => (Direction::In, Direction::Out),
        Parent::Target => (Direction::Out, Direction::In),
    };
    // The tree edge between a parent and a child of this tree.
    let tree_edge = |parent: &VertexId, label: &Label, child: &VertexId| {
        let (source, target) = match declared.parent {
            Parent::Source => (parent.clone(), child.clone()),
            Parent::Target => (child.clone(), parent.clone()),
        };
        Edge {
            source,
            label: label.clone(),
            target,
        }
    };
    let new_edge = tree_edge(parent, label, vertex);
    if before.last() != Some(parent) {
        // The edge to its old parent, with its properties; gone since the read is a conflict.
        let old = match before.last() {
            None => None,
            Some(old_parent) => {
                let prefixes = declared.edges.prefixes(toward, vertex);
                let found = try_join_all(prefixes.into_iter().map(&query_edges_fn));
                let found = (found.await.map_err(storage)?.into_iter().flatten()).find_map(|i| {
                    let edge = edge_from_key(toward, &i.key)?;
                    let other = if toward == Direction::In {
                        &edge.source
                    } else {
                        &edge.target
                    };
                    (other == old_parent && declared.edges.contains(&edge.label))
                        .then_some((edge, i.properties))
                });
                let (edge, properties) = found.ok_or(GraphError::Conflict)?;
                movable(&edge.label)?;
                Some((old_parent, edge, properties))
            }
        };
        let child_label =
            Label::parse(&moved.label).map_err(|_| GraphError::CorruptVertex(vertex.clone()))?;
        let mut ancestors = above.clone();
        ancestors.push(parent.clone());
        let ordinal = next_ordinal_fn((vertex_key(parent), tree.as_str().to_owned()));
        let ordinal = ordinal.await.map_err(|e| match e {
            StoreError::Missing(_) => GraphError::VertexMissing(parent.clone()),
            e => storage(e),
        })?;
        let index = indexed(
            tree,
            declared,
            under,
            moved,
            &ancestors,
            &child_label,
            vertex,
            ordinal,
        )?;
        let found = reindexing(
            &declared.edge_labels,
            vertex,
            moved,
            None,
            0,
            &query_edges_fn,
        );
        let mut reindex = with_keys(found.await?, Some(&index.keys), tree, trees)?;
        let ancestors: Vec<String> = ancestors.iter().map(|a| a.as_str().to_owned()).collect();
        // The vertex, its membership item, both parents, two edge items out and two in.
        let later: Vec<EdgeReindex> = (reindex.as_mut())
            .map(|r| {
                let at = Some((&index.keys, &ancestors));
                overflow(
                    r,
                    &vertex_key(vertex),
                    tree.as_str(),
                    at,
                    MAX_TRANSACTION - 8,
                )
            })
            .into_iter()
            .collect();
        let (from, delete, properties) = match old {
            None => (None, Vec::new(), BTreeMap::new()),
            Some((old_parent, edge, properties)) => (
                Some(vertex_key(old_parent)),
                edge_keys(&edge).to_vec(),
                properties,
            ),
        };
        let write = Rehang {
            tree: tree.as_str().to_owned(),
            vertex: vertex_key(vertex),
            label: moved.label.clone(),
            before: before.iter().map(|a| a.as_str().to_owned()).collect(),
            before_path: moved.trees.get(tree.as_str()).and_then(|p| p.path.clone()),
            ancestors,
            index,
            reindex,
            edge: Some(Rehung {
                from,
                delete,
                to: vertex_key(parent),
                put: edge_keys(&new_edge),
                properties,
                kept: false,
            }),
            under: None,
        };
        rehang_fn(write).await.map_err(moving)?;
        let follow = followed(&new_edge, trees, later, &query_edges_fn, &reindex_edges_fn);
        follow
            .await
            .map_err(|e| GraphError::MoveIncomplete(vertex.clone(), Box::new(e)))?;
    }
    let walk = Walk {
        tree,
        declared,
        trees,
        down,
        get_vertices_fn: &get_vertices_fn,
        query_edges_fn: &query_edges_fn,
        rehang_fn: &rehang_fn,
        reindex_edges_fn: &reindex_edges_fn,
    };
    let walked = walk.below(vertex, |p, c| tree_edge(p, label, c)).await;
    walked.map_err(|e| GraphError::MoveIncomplete(vertex.clone(), Box::new(e)))
}

/// Attaches in `tree`, top-down from `root`, every vertex whose tree edge was added while
/// the tree was not declared, keeping that edge and its properties: each gets the next
/// ordinal under its parent, its path, ancestors and membership item, and its declared
/// out-edges their index keys, one transaction each. A vertex already attached under the
/// parent it is reached from is passed through; one that already heads an attached branch
/// (a backfill started from it) brings the branch along, rewritten as a move rewrites it.
/// Returns how many it attached. Refused for a vertex attached under another parent
/// (`TreeParentExists`) or above its parent (`TreeLoop`). Not atomic: on an error, call it
/// again, which skips what is done (after `ReindexIncomplete`, also run
/// [`reindex_out_edges`] on the vertex it names). No move in the tree while it runs.
#[allow(clippy::too_many_arguments)]
pub async fn reindex_tree<G, GF, E, EF, O, OF, M, MF, R, RF>(
    tree: &TreeName,
    root: &VertexId,
    trees: &Trees,
    get_vertices_fn: G,
    query_edges_fn: E,
    next_ordinal_fn: O,
    rehang_fn: M,
    reindex_edges_fn: R,
) -> Result<usize, GraphError>
where
    // Fn: the walk reads, counts and writes once per vertex.
    G: Fn(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    O: Fn((Key, String)) -> OF,
    OF: Future<Output = Result<u64, StoreError>>,
    M: Fn(Rehang) -> MF,
    MF: Future<Output = Result<(), StoreError>>,
    R: Fn(EdgeReindex) -> RF,
    RF: Future<Output = Result<(), StoreError>>,
{
    let declared = (trees.get(tree)).ok_or_else(|| GraphError::NotPathIndexed(tree.clone()))?;
    let down = match declared.parent {
        Parent::Source => Direction::Out,
        Parent::Target => Direction::In,
    };
    let walk = Walk {
        tree,
        declared,
        trees,
        down,
        get_vertices_fn: &get_vertices_fn,
        query_edges_fn: &query_edges_fn,
        rehang_fn: &rehang_fn,
        reindex_edges_fn: &reindex_edges_fn,
    };
    let mut attached = 0;
    let mut queue = std::collections::VecDeque::from([root.clone()]);
    while let Some(u) = queue.pop_front() {
        let mut walked = false;
        let read = get_vertices_fn(vec![vertex_key(&u)])
            .await
            .map_err(storage)?;
        let Some((_, under)) = read.into_iter().next() else {
            return Err(GraphError::VertexMissing(u));
        };
        let mut ancestors = ancestors_in(&u, &under, tree)?;
        ancestors.push(u.clone());
        let prefixes = declared.edges.prefixes(down, &u);
        let found = try_join_all(prefixes.into_iter().map(&query_edges_fn));
        // Each child by its first tree edge from `u`; ordinals follow the children's ids.
        let mut edges: BTreeMap<VertexId, Edge> = BTreeMap::new();
        let found = found.await.map_err(storage)?.into_iter().flatten();
        for edge in found.filter_map(|i| edge_from_key(down, &i.key)) {
            if declared.edges.contains(&edge.label) {
                let child = match down {
                    Direction::Out => edge.target.clone(),
                    Direction::In => edge.source.clone(),
                };
                edges.entry(child).or_insert(edge);
            }
        }
        let candidates: Vec<VertexId> = edges.keys().cloned().collect();
        for chunk in candidates.chunks(100) {
            let keys = chunk.iter().map(vertex_key).collect();
            let read: HashMap<Key, Record> = (get_vertices_fn(keys).await.map_err(storage)?)
                .into_iter()
                .collect();
            for c in chunk {
                let Some(child) = read.get(&vertex_key(c)) else {
                    continue;
                };
                let before = ancestors_in(c, child, tree)?;
                if before.last() == Some(&u) {
                    // A branch attached before `u` was: give it `u`'s place, once.
                    if before != ancestors && !walked {
                        let label = &edges[c].label;
                        let tree_edge = |p: &VertexId, c: &VertexId| match declared.parent {
                            Parent::Source => Edge {
                                source: p.clone(),
                                label: label.clone(),
                                target: c.clone(),
                            },
                            Parent::Target => Edge {
                                source: c.clone(),
                                label: label.clone(),
                                target: p.clone(),
                            },
                        };
                        walk.below(&u, tree_edge).await?;
                        walked = true;
                    }
                    queue.push_back(c.clone());
                    continue;
                }
                if !before.is_empty() {
                    return Err(GraphError::TreeParentExists(tree.clone(), c.clone()));
                }
                if ancestors.contains(c) {
                    return Err(GraphError::TreeLoop(tree.clone(), c.clone()));
                }
                let ordinal = next_ordinal_fn((vertex_key(&u), tree.as_str().to_owned()));
                let ordinal = ordinal.await.map_err(|e| match e {
                    StoreError::Missing(_) => GraphError::VertexMissing(u.clone()),
                    e => storage(e),
                })?;
                let label =
                    Label::parse(&child.label).map_err(|_| GraphError::CorruptVertex(c.clone()))?;
                let index = indexed(
                    tree, declared, &under, child, &ancestors, &label, c, ordinal,
                )?;
                let found = reindexing(&declared.edge_labels, c, child, None, 0, &query_edges_fn);
                let mut reindex = with_keys(found.await?, Some(&index.keys), tree, trees)?;
                let ancestors: Vec<String> =
                    ancestors.iter().map(|a| a.as_str().to_owned()).collect();
                // The vertex, its membership item, the parent and two checks of the edge.
                let later: Vec<EdgeReindex> = (reindex.as_mut())
                    .map(|r| {
                        let at = Some((&index.keys, &ancestors));
                        overflow(r, &vertex_key(c), tree.as_str(), at, MAX_TRANSACTION - 5)
                    })
                    .into_iter()
                    .collect();
                let edge = &edges[c];
                let write = Rehang {
                    tree: tree.as_str().to_owned(),
                    vertex: vertex_key(c),
                    label: child.label.clone(),
                    before: Vec::new(),
                    before_path: None,
                    ancestors,
                    index,
                    reindex,
                    edge: Some(Rehung {
                        from: None,
                        delete: Vec::new(),
                        to: vertex_key(&u),
                        put: edge_keys(edge),
                        properties: BTreeMap::new(),
                        kept: true,
                    }),
                    under: None,
                };
                rehang_fn(write).await.map_err(moving)?;
                followed(edge, trees, later, &query_edges_fn, &reindex_edges_fn).await?;
                attached += 1;
                queue.push_back(c.clone());
            }
        }
    }
    Ok(attached)
}

fn moving(e: StoreError) -> GraphError {
    match e {
        StoreError::Conflict => GraphError::Conflict,
        e => storage(e),
    }
}

/// The rewrite of everything below a moved vertex, with the storage it needs.
struct Walk<'a, G, E, M, R> {
    tree: &'a TreeName,
    declared: &'a Tree,
    trees: &'a Trees,
    /// From a parent's edge items to its children's.
    down: Direction,
    get_vertices_fn: &'a G,
    query_edges_fn: &'a E,
    rehang_fn: &'a M,
    reindex_edges_fn: &'a R,
}

impl<G, GF, E, EF, M, MF, R, RF> Walk<'_, G, E, M, R>
where
    G: Fn(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    M: Fn(Rehang) -> MF,
    MF: Future<Output = Result<(), StoreError>>,
    R: Fn(EdgeReindex) -> RF,
    RF: Future<Output = Result<(), StoreError>>,
{
    /// Gives each vertex below `top` the path and ancestors its parent's give it, top-down,
    /// one vertex after another: siblings' writes would race on nothing, but each level is
    /// read only after the one above has landed, so a child attached meanwhile is found.
    /// A vertex already at its place is left as it is.
    async fn below(
        &self,
        top: &VertexId,
        tree_edge: impl Fn(&VertexId, &VertexId) -> Edge,
    ) -> Result<(), GraphError> {
        let (tree, declared) = (self.tree, self.declared);
        let mut queue = std::collections::VecDeque::from([top.clone()]);
        while let Some(u) = queue.pop_front() {
            let read = (self.get_vertices_fn)(vec![vertex_key(&u)]).await;
            let Some((_, record)) = read.map_err(storage)?.into_iter().next() else {
                return Err(GraphError::VertexMissing(u));
            };
            let place = record.trees.get(tree.as_str()).cloned().unwrap_or_default();
            if place.children == 0 {
                continue;
            }
            let above = place
                .path
                .clone()
                .ok_or(GraphError::CorruptVertex(u.clone()))?;
            let mut ancestors = ancestors_in(&u, &record, tree)?;
            ancestors.push(u.clone());
            let prefixes = declared.edges.prefixes(self.down, &u);
            let found = try_join_all(prefixes.into_iter().map(self.query_edges_fn));
            let candidates: BTreeSet<VertexId> = (found.await.map_err(storage)?.into_iter())
                .flatten()
                .filter_map(|i| edge_from_key(self.down, &i.key))
                .filter(|e| declared.edges.contains(&e.label))
                .map(|e| match self.down {
                    Direction::Out => e.target,
                    Direction::In => e.source,
                })
                .collect();
            let candidates: Vec<VertexId> = candidates.into_iter().collect();
            let mut children = Vec::new();
            for chunk in candidates.chunks(100) {
                let keys = chunk.iter().map(vertex_key).collect();
                let read: HashMap<Key, Record> =
                    ((self.get_vertices_fn)(keys).await.map_err(storage)?)
                        .into_iter()
                        .collect();
                for c in chunk {
                    let Some(child) = read.get(&vertex_key(c)) else {
                        continue;
                    };
                    let before = ancestors_in(c, child, tree)?;
                    if before.last() == Some(&u) {
                        children.push((c.clone(), child.clone(), before));
                    }
                }
            }
            // A child the edges do not show (detached since the read, or its edge removed)
            // would be missed: read again.
            if (children.len() as u64) < place.children {
                return Err(GraphError::Conflict);
            }
            for found in children {
                let edge = tree_edge(&u, &found.0);
                queue.push_back(self.rehang(found, &ancestors, &above, edge, &u).await?);
            }
        }
        Ok(())
    }

    /// Gives `c`, `found` as read with its ancestors `before`, the place under its moved
    /// parent: the ancestors `ancestors` and its last path component below `above`.
    /// Returns `c`.
    async fn rehang(
        &self,
        found: (VertexId, Record, Vec<VertexId>),
        ancestors: &[VertexId],
        above: &TreePath,
        edge: Edge,
        parent: &VertexId,
    ) -> Result<VertexId, GraphError> {
        let (tree, declared, trees) = (self.tree, self.declared, self.trees);
        let (c, child, before) = found;
        let (c, child) = (&c, &child);
        let corrupt = || GraphError::CorruptVertex(c.clone());
        let path =
            (child.trees.get(tree.as_str()).and_then(|p| p.path.clone())).ok_or_else(corrupt)?;
        let moved = path.moved_below(above);
        if before == ancestors && path == moved {
            return Ok(c.clone());
        }
        if moved.as_str().len() > MAX_PATH {
            return Err(GraphError::PathTooLong(moved.as_str().len()));
        }
        let label = Label::parse(&child.label).map_err(|_| corrupt())?;
        let index = Indexed {
            above: Some(above.clone()),
            keys: keys_at(tree, declared, ancestors, &label, c, moved),
            revision: child.revision,
            born: child.born.clone(),
            membership: membership_key(tree, c),
            properties: child.properties.clone(),
        };
        let found = reindexing(
            &declared.edge_labels,
            c,
            child,
            None,
            0,
            self.query_edges_fn,
        );
        let mut reindex = with_keys(found.await?, Some(&index.keys), tree, trees)?;
        let ancestors: Vec<String> = ancestors.iter().map(|a| a.as_str().to_owned()).collect();
        // The vertex, its membership item and the check of its parent.
        let later: Vec<EdgeReindex> = (reindex.as_mut())
            .map(|r| {
                let at = Some((&index.keys, &ancestors));
                overflow(r, &vertex_key(c), tree.as_str(), at, MAX_TRANSACTION - 3)
            })
            .into_iter()
            .collect();
        let write = Rehang {
            tree: tree.as_str().to_owned(),
            vertex: vertex_key(c),
            label: child.label.clone(),
            before: before.iter().map(|a| a.as_str().to_owned()).collect(),
            before_path: Some(path),
            ancestors,
            index,
            reindex,
            edge: None,
            under: Some(vertex_key(parent)),
        };
        (self.rehang_fn)(write).await.map_err(moving)?;
        followed(
            &edge,
            trees,
            later,
            self.query_edges_fn,
            self.reindex_edges_fn,
        )
        .await?;
        Ok(c.clone())
    }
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
            let part = write.with(chunk.clone());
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
/// of `source` getting the keys of its place `at` (its keys and ancestors), as a write of
/// their own.
fn overflow(
    reindex: &mut Reindex,
    source: &Key,
    tree: &str,
    at: Option<(&IndexKeys, &Vec<String>)>,
    room: usize,
) -> EdgeReindex {
    let rest = reindex.edges.split_off(room.min(reindex.edges.len()));
    EdgeReindex {
        source: source.clone(),
        tree: tree.to_owned(),
        keys: at.map(|(keys, _)| keys.clone()),
        ancestors: at.map(|(_, a)| a.clone()).unwrap_or_default(),
        edges: rest,
    }
}

/// Re-indexes the out-edges the transaction of `edge`'s attach or detach had no room for, once
/// it is done. An edge gone since the read may have been swapped for one the degree guard did
/// not catch, so then all the child's declared out-edges are queried and written again. A
/// source moved again since is left to that move, which re-indexes all its edges.
async fn followed<E, EF, R, RF>(
    edge: &Edge,
    trees: &Trees,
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
    // Every tree's follow-up runs; the first failure is reported.
    // shortcut: it names one child, though two trees with opposite parent ends may each leave
    // one; report both when a caller repairs from the error alone.
    let mut failed = None;
    for write in later {
        // Each write re-indexes its source in the tree that made it.
        let Some((tree, declared)) = trees.iter().find(|(name, _)| name.as_str() == write.tree)
        else {
            continue;
        };
        let source = vertex_key(&edge.source) == write.source;
        let child = if source { &edge.source } else { &edge.target };
        let again = async || {
            let keys = write.keys.as_ref();
            let labels = &declared.edge_labels;
            let edges = declared_out_edges(labels, child, None, query_edges_fn).await?;
            let edges = keyed(edges, keys, tree, trees)?;
            let all = write.with(edges);
            settled(in_chunks(&all, reindex_edges_fn).await)
        };
        let done = match in_chunks(&write, reindex_edges_fn).await {
            Ok(true) => again().await,
            first => settled(first),
        };
        if let Err(e) = done {
            failed.get_or_insert(GraphError::ReindexIncomplete(child.clone(), Box::new(e)));
        }
    }
    failed.map_or(Ok(()), Err)
}

/// A follow-up's outcome: done, or stopped by a later move of its source, or failed.
fn settled(result: Result<bool, StoreError>) -> Result<(), GraphError> {
    match result {
        Ok(_) | Err(StoreError::Moved) => Ok(()),
        Err(e) => Err(storage(e)),
    }
}

/// The detachments of the children in `roles` that hang under their parent through this edge,
/// and the stays of those that do not, from one read of the children; refused if a child to
/// detach has children.
async fn detaching<G, GF, E, EF>(
    edge: &Edge,
    roles: &[Role<'_>],
    trees: &Trees,
    get_vertices_fn: G,
    query_edges_fn: &E,
) -> Result<(Vec<Detach>, Vec<Stay>), GraphError>
where
    G: FnOnce(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
{
    let children: BTreeSet<&VertexId> = roles.iter().map(|(.., child)| *child).collect();
    let keys = children.iter().map(|id| vertex_key(id)).collect();
    let read: HashMap<Key, Record> = get_vertices_fn(keys)
        .await
        .map_err(storage)?
        .into_iter()
        .collect();
    // The edge removed here is not given keys: it goes.
    let removed = edge_key(Direction::Out, edge);
    let (mut detach, mut stay, mut queries) = (Vec::new(), Vec::new(), Vec::new());
    for (tree, declared, parent, child) in roles {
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
        let labels = &declared.edge_labels;
        queries.push(reindexing(
            labels,
            child,
            record,
            Some(&removed),
            1, // the edge removed: a leaf whose only edge it is needs no query
            query_edges_fn,
        ));
        let membership = Membership {
            key: membership_key(tree, child),
            revision: record.revision,
            born: record.born.clone(),
        };
        detach.push(Detach {
            tree: tree.as_str().to_owned(),
            parent: vertex_key(parent),
            child: vertex_key(child),
            label: label.as_str().to_owned(),
            ancestors: ancestors.iter().map(|a| a.as_str().to_owned()).collect(),
            membership,
            reindex: None,
        });
    }
    // Each tree's edge query at once.
    for (detach, found) in detach.iter_mut().zip(try_join_all(queries).await?) {
        let tree = TreeName::parse(&detach.tree).map_err(|_| GraphError::Conflict)?;
        detach.reindex = with_keys(found, None, &tree, trees)?;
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
    use std::sync::MutexGuard;

    use crate::domain::{IndexKind, Labels, Tree};
    use crate::graph::Storage;
    use crate::keys::{KeyRange, Read};
    use crate::memory::{Item, Memory};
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

    /// The items of the in-memory storage, read and written in place by tests.
    struct Items(Memory);

    impl Items {
        fn borrow(&self) -> MutexGuard<'_, BTreeMap<Key, Item>> {
            self.0.items()
        }

        fn borrow_mut(&self) -> MutexGuard<'_, BTreeMap<Key, Item>> {
            self.0.items()
        }
    }

    /// Items by key, with the storage operations over them.
    struct Store(Items, Storage);

    impl Default for Store {
        fn default() -> Self {
            let memory = Memory::new();
            let storage = memory.storage();
            Self(Items(memory), storage)
        }
    }

    impl Store {
        async fn put_vertex(&self, write: VertexWrite) -> Result<(), StoreError> {
            (self.1.put_vertex)(write).await
        }

        async fn update_vertex(&self, write: VertexUpdate) -> Result<(), StoreError> {
            (self.1.update_vertex)(write).await
        }

        async fn delete_vertex(&self, write: VertexDelete) -> Result<(), StoreError> {
            (self.1.delete_vertex)(write).await
        }

        async fn delete(&self, id: &str, indexes: &Indexes) -> Result<(), GraphError> {
            let get = |k| self.get_vertex(k);
            delete_vertex(&v(id), indexes, get, |w| self.delete_vertex(w)).await
        }

        async fn get_vertex(&self, key: Key) -> Result<Option<Record>, StoreError> {
            (self.1.get_vertex)((key, Read::Strong)).await
        }

        async fn get_vertices(&self, keys: Vec<Key>) -> Result<Vec<(Key, Record)>, StoreError> {
            (self.1.get_vertices)((keys, Read::Strong)).await
        }

        async fn get_edges(&self, keys: Vec<Key>) -> Result<Vec<EdgeItem>, StoreError> {
            (self.1.get_edges)(keys).await
        }

        async fn put_edge(&self, write: EdgeWrite) -> Result<(), StoreError> {
            (self.1.put_edge)(write).await
        }

        async fn update_edge(&self, write: EdgeUpdate) -> Result<(), StoreError> {
            (self.1.update_edge)(write).await
        }

        async fn delete_edge(&self, write: EdgeDelete) -> Result<(), StoreError> {
            (self.1.delete_edge)(write).await
        }

        async fn query_prefix(&self, prefix: Key) -> Result<Vec<Key>, StoreError> {
            (self.1.query_prefix)(prefix).await
        }

        async fn query_edges(&self, prefix: Key) -> Result<Vec<EdgeItem>, StoreError> {
            (self.1.query_edges)((prefix, Read::Strong)).await
        }

        async fn query_range(&self, range: KeyRange) -> Result<Vec<Key>, StoreError> {
            (self.1.query_range)(range).await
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
                &Trees::new(),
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
            self.add_planned(trees, e, properties, get, |write| self.put_edge(write))
                .await
        }

        /// Adds `e` with `trees` declared, each indexed by path, reading the ends with `get` and
        /// writing with `put`, so a test can act between the read and the write.
        async fn add_planned<G, GF, F, Fut>(
            &self,
            trees: &Trees,
            e: &Edge,
            properties: &Properties,
            get: G,
            put: F,
        ) -> Result<(), GraphError>
        where
            G: FnOnce(Vec<Key>) -> GF,
            GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
            F: FnOnce(EdgeWrite) -> Fut,
            Fut: Future<Output = Result<(), StoreError>>,
        {
            let edges = |k| self.query_edges(k);
            let reindex = |w| (self.1.reindex_edges)(w);
            let next = |k| (self.1.next_ordinal)(k);
            add_edge_indexed(e, properties, trees, get, edges, put, reindex, next).await
        }

        /// Removes `e` as [`Store::add_planned`] adds one.
        async fn remove_planned<G, GF, F, Fut>(
            &self,
            trees: &Trees,
            e: &Edge,
            get: G,
            delete: F,
        ) -> Result<(), GraphError>
        where
            G: FnOnce(Vec<Key>) -> GF,
            GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
            F: FnOnce(EdgeDelete) -> Fut,
            Fut: Future<Output = Result<(), StoreError>>,
        {
            let edges = |k| self.query_edges(k);
            let reindex = |w| (self.1.reindex_edges)(w);
            remove_edge_indexed(e, trees, get, edges, delete, reindex).await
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

        /// Every membership item, as "sort key partition label", sorted.
        fn members(&self) -> Vec<String> {
            let items = self.0.borrow();
            let member = |(k, item): (&Key, &Item)| match item {
                Item::Membership { label, .. } => Some(format!("{} {} {label}", k.sk, k.pk)),
                _ => None,
            };
            let mut found: Vec<String> = items.iter().filter_map(member).collect();
            found.sort();
            found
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
            let e = edge(source, label, target);
            self.remove_planned(trees, &e, get, |write| self.delete_edge(write))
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

        assert!(store.has_item("P#age#N#42", "V#alice"));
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
        assert!(!store.has_item("P#age#N#30", "V#alice"));
        assert!(store.has_item("P#age#N#42", "V#alice"));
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
        assert!(store.has_item("R#age#N", "c0450000000000008000\0alice"));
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
        assert!(!store.has_item("R#age#N", "c03e0000000000008000\0alice"));
        assert!(store.has_item("R#age#N", "c0450000000000008000\0alice"));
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
        let get = |keys| store.get_vertices(keys);
        let put = |write: EdgeWrite| {
            assert_eq!(write.degree, [(vertex_key(&v("alice")), 2)]);
            store.put_edge(write)
        };
        let none = Trees::new();
        (store
            .add_planned(&none, &loop_edge, &Properties::new(), get, put)
            .await)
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
            Some(Item::Edge(properties, _)) => properties.clone(),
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

    /// Given alice (name Al, age 42) added with no index declared, when name is declared
    /// equality-indexed and age range-indexed and she is re-indexed, then both indexes find her.
    #[tokio::test]
    async fn a_reindex_backfills_a_newly_declared_index() {
        let store = Store::default();
        let alice = vertex(
            "alice",
            "person",
            &[("age", Value::Int(42)), ("name", Value::Str("Al".into()))],
        );
        store.add_vertex(&alice).await.unwrap();
        let indexes = declare(&[("name", IndexKind::Equality), ("age", IndexKind::Range)]);

        let update = |w| store.update_vertex(w);
        reindex_vertex(
            &v("alice"),
            &indexes,
            Writes::Split,
            |k| store.get_vertex(k),
            update,
        )
        .await
        .unwrap();

        let named = Traversal::v_has(&indexes, key("name"), Value::Str("Al".into()));
        let aged = Traversal::v_has_where(&indexes, key("age"), Predicate::Gte(Value::Int(40)));
        assert_eq!(store.found(named).await, [v("alice")]);
        assert_eq!(store.found(aged).await, [v("alice")]);
    }

    /// Given alice indexed by name (both kinds), when name is no longer declared and she is
    /// re-indexed, then neither index item is left.
    #[tokio::test]
    async fn a_reindex_removes_the_items_of_a_dropped_declaration() {
        let store = Store::default();
        let both = declare(&[("name", IndexKind::Both)]);
        let alice = vertex("alice", "person", &[("name", Value::Str("Al".into()))]);
        store.add_declared(&alice, &both).await.unwrap();

        let update = |w| store.update_vertex(w);
        reindex_vertex(
            &v("alice"),
            &Indexes::new(),
            Writes::Atomic,
            |k| store.get_vertex(k),
            update,
        )
        .await
        .unwrap();

        let named = Traversal::v_has(&both, key("name"), Value::Str("Al".into()));
        let ranged =
            Traversal::v_has_where(&both, key("name"), Predicate::Gte(Value::Str("A".into())));
        assert_eq!(store.found(named).await, []);
        assert_eq!(store.found(ranged).await, []);
    }

    /// Given alice with 120 integer properties and no index, when all 120 are declared
    /// both-indexed and she is re-indexed, then her 240 items are put and the 240 keys the
    /// earlier integer encoding gave them deleted, in updates of 99 (480 = 4 × 99 + 84), and the
    /// last key is found.
    #[tokio::test]
    async fn a_reindex_writes_in_chunks_of_99_items() {
        let store = Store::default();
        let keys: Vec<String> = (0..120).map(|i| format!("k{i:03}")).collect();
        let props: Vec<(&str, Value)> = keys.iter().map(|k| (k.as_str(), Value::Int(1))).collect();
        store
            .add_vertex(&vertex("alice", "person", &props))
            .await
            .unwrap();
        let indexes: Indexes = keys.iter().map(|k| (key(k), IndexKind::Both)).collect();
        let sizes = std::cell::RefCell::new(Vec::new());
        let update = |w: VertexUpdate| {
            sizes.borrow_mut().push(w.delete.len() + w.put.len());
            store.update_vertex(w)
        };

        reindex_vertex(
            &v("alice"),
            &indexes,
            Writes::Split,
            |k| store.get_vertex(k),
            update,
        )
        .await
        .unwrap();

        assert_eq!(sizes.into_inner(), [99, 99, 99, 99, 84]);
        let last = Traversal::v_has(&indexes, key("k119"), Value::Int(1));
        assert_eq!(store.found(last).await, [v("alice")]);
    }

    /// Given alice with 120 properties and no index, when all are declared both-indexed and she
    /// is re-indexed with atomic writes, then it is refused before any write (241 operations
    /// could not be deleted in one transaction).
    #[tokio::test]
    async fn an_atomic_reindex_past_99_items_is_refused() {
        let store = Store::default();
        let keys: Vec<String> = (0..120).map(|i| format!("k{i:03}")).collect();
        let props: Vec<(&str, Value)> = keys.iter().map(|k| (k.as_str(), Value::Int(1))).collect();
        store
            .add_vertex(&vertex("alice", "person", &props))
            .await
            .unwrap();
        let indexes: Indexes = keys.iter().map(|k| (key(k), IndexKind::Both)).collect();
        let calls = std::cell::Cell::new(0);
        let update = |w| {
            calls.set(calls.get() + 1);
            store.update_vertex(w)
        };

        let got = reindex_vertex(
            &v("alice"),
            &indexes,
            Writes::Atomic,
            |k| store.get_vertex(k),
            update,
        )
        .await;

        assert_eq!(got, Err(GraphError::TransactionTooLarge(241)));
        assert_eq!(calls.get(), 0);
    }

    /// Given alice with 120 both-declared properties, when another writer changes her between
    /// the first and the second update of a re-index, then it stops with `Conflict`.
    #[tokio::test]
    async fn a_reindex_stops_when_the_vertex_changes_meanwhile() {
        let store = Store::default();
        let keys: Vec<String> = (0..120).map(|i| format!("k{i:03}")).collect();
        let props: Vec<(&str, Value)> = keys.iter().map(|k| (k.as_str(), Value::Int(1))).collect();
        store
            .add_vertex(&vertex("alice", "person", &props))
            .await
            .unwrap();
        let indexes: Indexes = keys.iter().map(|k| (key(k), IndexKind::Both)).collect();
        let calls = std::cell::Cell::new(0);
        let update = |w: VertexUpdate| {
            calls.set(calls.get() + 1);
            let (store, second) = (&store, calls.get() == 2);
            async move {
                if second {
                    let changed = [("other", Some(Value::Int(2)))];
                    store
                        .update("alice", &changed, &Indexes::new())
                        .await
                        .unwrap();
                }
                store.update_vertex(w).await
            }
        };

        let got = reindex_vertex(
            &v("alice"),
            &indexes,
            Writes::Split,
            |k| store.get_vertex(k),
            update,
        )
        .await;

        assert_eq!(got, Err(GraphError::Conflict));
    }

    /// Alice with 120 properties k000..k119 all 1, both-indexed: 240 index items, added split.
    async fn split_alice(store: &Store) -> Indexes {
        let keys: Vec<String> = (0..120).map(|i| format!("k{i:03}")).collect();
        let props: Vec<(&str, Value)> = keys.iter().map(|k| (k.as_str(), Value::Int(1))).collect();
        let indexes: Indexes = keys.iter().map(|k| (key(k), IndexKind::Both)).collect();
        let alice = vertex("alice", "person", &props);
        let (put, get) = (|w| store.put_vertex(w), |k| store.get_vertex(k));
        add_vertex_split(&alice, &indexes, put, get, |w| store.update_vertex(w))
            .await
            .unwrap();
        indexes
    }

    /// Given 120 both-indexed properties (240 items), when alice is added split, then both
    /// indexes find her by every key, the first and the last.
    #[tokio::test]
    async fn a_split_add_writes_more_than_99_index_items() {
        let store = Store::default();
        let indexes = split_alice(&store).await;

        for k in ["k000", "k119"] {
            let named = Traversal::v_has(&indexes, key(k), Value::Int(1));
            let ranged = Traversal::v_has_where(&indexes, key(k), Predicate::Gte(Value::Int(1)));
            assert_eq!(store.found(named).await, [v("alice")]);
            assert_eq!(store.found(ranged).await, [v("alice")]);
        }
    }

    /// Given split alice, when all 120 values become 2 in a split update, then the old items
    /// go in updates of 99 that change nothing, the values change in two writes of 100 and 20,
    /// the new items follow, and only the new values find her.
    #[tokio::test]
    async fn a_split_update_deletes_old_items_changes_then_puts_new_ones() {
        let store = Store::default();
        let indexes = split_alice(&store).await;
        let changes: BTreeMap<PropertyKey, Option<Value>> = (0..120)
            .map(|i| (key(&format!("k{i:03}")), Some(Value::Int(2))))
            .collect();
        let writes = std::cell::RefCell::new(Vec::new());
        let update = |w: VertexUpdate| {
            let shape = (w.delete.len(), w.changes.len(), w.put.len());
            writes.borrow_mut().push(shape);
            store.update_vertex(w)
        };

        update_vertex_split(
            &v("alice"),
            &changes,
            &indexes,
            |k| store.get_vertex(k),
            update,
        )
        .await
        .unwrap();

        let expected = [(99, 0, 0), (99, 0, 0), (42, 0, 0), (0, 100, 0), (0, 20, 0)];
        let expected: Vec<_> = expected
            .into_iter()
            .chain([(0, 0, 99), (0, 0, 99), (0, 0, 42)])
            .collect();
        assert_eq!(writes.into_inner(), expected);
        let at = |n| Traversal::v_has(&indexes, key("k119"), Value::Int(n));
        assert_eq!(store.found(at(1)).await, []);
        assert_eq!(store.found(at(2)).await, [v("alice")]);
    }

    /// Given split alice, when her second split-update write fails, then the result is
    /// `WriteIncomplete`; a re-index and the same update again leave her found by the new
    /// values only.
    #[tokio::test]
    async fn a_stopped_split_update_is_repaired_by_a_reindex_then_the_update() {
        let store = Store::default();
        let indexes = split_alice(&store).await;
        let changes: BTreeMap<PropertyKey, Option<Value>> = (0..120)
            .map(|i| (key(&format!("k{i:03}")), Some(Value::Int(2))))
            .collect();
        let calls = std::cell::Cell::new(0);
        let failing = |w: VertexUpdate| {
            calls.set(calls.get() + 1);
            let (store, second) = (&store, calls.get() == 2);
            async move {
                match second {
                    true => Err(StoreError::Throttled),
                    false => store.update_vertex(w).await,
                }
            }
        };
        let get = |k| store.get_vertex(k);

        let got = update_vertex_split(&v("alice"), &changes, &indexes, get, failing).await;
        let stopped = GraphError::WriteIncomplete(v("alice"), Box::new(GraphError::Throttled));
        assert_eq!(got, Err(stopped));

        let update = |w| store.update_vertex(w);
        reindex_vertex(
            &v("alice"),
            &indexes,
            Writes::Split,
            |k| store.get_vertex(k),
            update,
        )
        .await
        .unwrap();
        update_vertex_split(
            &v("alice"),
            &changes,
            &indexes,
            |k| store.get_vertex(k),
            update,
        )
        .await
        .unwrap();
        let at = |n| Traversal::v_has(&indexes, key("k000"), Value::Int(n));
        assert_eq!(store.found(at(1)).await, []);
        assert_eq!(store.found(at(2)).await, [v("alice")]);
    }

    /// Given split alice, when she is deleted split, then 141 items go in updates of 99 and 42
    /// first, then the vertex with the last 99, and no index finds her.
    #[tokio::test]
    async fn a_split_delete_removes_the_index_items_before_the_vertex() {
        let store = Store::default();
        let indexes = split_alice(&store).await;
        let sizes = std::cell::RefCell::new(Vec::new());
        let update = |w: VertexUpdate| {
            sizes.borrow_mut().push(w.delete.len());
            store.update_vertex(w)
        };
        let delete = |w: VertexDelete| {
            sizes.borrow_mut().push(w.index.len());
            store.delete_vertex(w)
        };

        delete_vertex_split(
            &v("alice"),
            &indexes,
            |k| store.get_vertex(k),
            update,
            delete,
        )
        .await
        .unwrap();

        assert_eq!(sizes.into_inner(), [99, 42, 99]);
        assert_eq!(store.vertex("alice").await, None);
        let ranged = Traversal::v_has_where(&indexes, key("k000"), Predicate::Gte(Value::Int(0)));
        assert_eq!(store.found(ranged).await, []);
    }

    /// Given alice with 250 unindexed properties, when all change in one split update, then
    /// they go in writes of 100, 100 and 50 (an update expression is capped at 4 KB).
    #[tokio::test]
    async fn a_split_update_changes_at_most_100_properties_a_write() {
        let store = Store::default();
        store
            .add_vertex(&vertex("alice", "person", &[]))
            .await
            .unwrap();
        let changes: BTreeMap<PropertyKey, Option<Value>> = (0..250)
            .map(|i| (key(&format!("p{i:03}")), Some(Value::Int(1))))
            .collect();
        let sizes = std::cell::RefCell::new(Vec::new());
        let update = |w: VertexUpdate| {
            sizes.borrow_mut().push(w.changes.len());
            store.update_vertex(w)
        };
        let none = Indexes::new();

        update_vertex_split(
            &v("alice"),
            &changes,
            &none,
            |k| store.get_vertex(k),
            update,
        )
        .await
        .unwrap();

        assert_eq!(sizes.into_inner(), [100, 100, 50]);
        assert_eq!(store.vertex("alice").await.unwrap().properties.len(), 250);
    }

    /// Given alice aged 20 (both-indexed), when her age becomes the float 20.0, then the write
    /// keeps her index items (the same keys: one transaction may not touch an item twice), and
    /// both 20 and 20.0 find her.
    #[tokio::test]
    async fn a_number_that_only_changes_type_keeps_its_index_items() {
        let store = Store::default();
        let indexes = declare(&[("age", IndexKind::Both)]);
        let alice = vertex("alice", "person", &[("age", Value::Int(20))]);
        store.add_declared(&alice, &indexes).await.unwrap();

        store
            .update("alice", &[("age", Some(float(20.0)))], &indexes)
            .await
            .unwrap();

        let aged = |n| Traversal::v_has(&indexes, key("age"), n);
        assert_eq!(store.found(aged(Value::Int(20))).await, [v("alice")]);
        assert_eq!(store.found(aged(float(20.0))).await, [v("alice")]);
        let expected = vertex("alice", "person", &[("age", float(20.0))]);
        assert_eq!(store.vertex("alice").await, Some(expected));
    }

    /// Given alice aged 42 with the index items an earlier encoding wrote (integers tagged
    /// apart from floats), when she is re-indexed, then those are gone and the current ones
    /// find her.
    #[tokio::test]
    async fn a_reindex_deletes_the_items_of_the_earlier_number_encoding() {
        let store = Store::default();
        let alice = vertex("alice", "person", &[("age", Value::Int(42))]);
        store.add_vertex(&alice).await.unwrap();
        let earlier = earlier_index_keys(&key("age"), &Value::Int(42), &v("alice"));
        assert_eq!(
            earlier[0],
            Key {
                pk: "P#age#I#42".into(),
                sk: "V#alice".into()
            }
        );
        store
            .0
            .borrow_mut()
            .extend(earlier.iter().map(|k| (k.clone(), Item::Index)));
        let indexes = declare(&[("age", IndexKind::Both)]);

        let update = |w| store.update_vertex(w);
        reindex_vertex(
            &v("alice"),
            &indexes,
            Writes::Split,
            |k| store.get_vertex(k),
            update,
        )
        .await
        .unwrap();

        for k in &earlier {
            assert!(!store.has_item(&k.pk, &k.sk), "{k:?}");
        }
        let aged = Traversal::v_has(&indexes, key("age"), Value::Int(42));
        assert_eq!(store.found(aged).await, [v("alice")]);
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
        update_vertex(
            &v("alice"),
            &changes,
            &indexes,
            &Trees::new(),
            get,
            |write| {
                let name = |n: &str| {
                    index_key(
                        &key("name"),
                        &Value::Str(n.into()),
                        &v("alice"),
                        Shards::ONE,
                    )
                    .unwrap()
                };
                assert_eq!(
                    (write.delete.clone(), write.put.clone()),
                    (vec![name("Al")], vec![name("Bo")])
                );
                let changed = write.changes.keys().collect::<Vec<_>>();
                assert_eq!(changed, ["name"]);
                store.update_vertex(write)
            },
        )
        .await
        .unwrap();
        assert!(store.has_item("P#age#N#42", "V#alice"));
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
        update_vertex(&v("alice"), &same, &indexes, &Trees::new(), get, |_| {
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
            &Trees::new(),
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
        assert!(store.has_item("P#age#N#43", "V#alice"));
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
            &Trees::new(),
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
            &Trees::new(),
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
        assert!(store.has_item("P#age#N#30", "V#alice"));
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
            &Trees::new(),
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
        assert!(store.has_item("P#k49#N#1", "V#alice"));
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
        let got = update_vertex(&v("alice"), &set, &both, &Trees::new(), get, |_| {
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
        assert!(store.has_item("P#k49#N#1", "V#alice"));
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

        assert!(!store.has_item("P#k0#N#1", "V#alice"));
    }

    /// Given 25 both-indexed keys and one path-indexed tree, when all are changed, then the
    /// update may need 1 + 1 + 25 * 4 = 102 operations (the vertex, a membership item, the index
    /// items) and is refused with no storage call; 49 equality-indexed keys (1 + 1 + 49 * 2 =
    /// 100) are allowed. Two path-indexed trees count two membership items.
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

        let tree = |name| {
            let tree = Tree {
                edges: Labels::none(),
                parent: Parent::Source,
                partition_depth: 0,
                edge_labels: Labels::none(),
            };
            (TreeName::parse(name).unwrap(), tree)
        };
        let one = Trees::parse([tree("org")]).unwrap();

        let got = update_vertex(
            &v("alice"),
            &changes_of(&set(25)),
            &all(IndexKind::Both, 25),
            &one,
            count,
            |_| async { Ok(()) },
        )
        .await;

        assert_eq!(got, Err(GraphError::TransactionTooLarge(102)));
        assert_eq!(calls.get(), 0);
        let (get, update) = (|k| store.get_vertex(k), |w| store.update_vertex(w));
        let changes = changes_of(&set(49));
        let equality = all(IndexKind::Equality, 49);
        let allowed = update_vertex(&v("alice"), &changes, &equality, &one, get, update).await;
        assert_eq!(allowed, Ok(()));
        assert!(store.has_item("P#k48#N#1", "V#alice"));
        let two = Trees::parse([tree("org"), tree("site")]).unwrap();
        let no_write = |_| async { Ok(()) };
        let refused = update_vertex(&v("alice"), &changes, &equality, &two, count, no_write).await;
        assert_eq!(refused, Err(GraphError::TransactionTooLarge(101)));
        assert_eq!(calls.get(), 0);
    }

    /// Given hall with a feeds edge and org declaring feeds, when north has_building hall
    /// attaches it, then the count of north's children waits for hall's edge query: the two run
    /// at once (a count asked a second time before the query has run fails the attach).
    #[tokio::test]
    async fn an_attach_counts_beside_its_edge_query() {
        use std::task::Poll;
        let store = plant();
        store.add("hall", "feeds", "m1").await.unwrap();
        let declared = Tree {
            edges: Labels::prefix(Label::parse("has_").unwrap()),
            parent: Parent::Source,
            partition_depth: 0,
            edge_labels: Labels::from(Label::parse("feeds").unwrap()),
        };
        let trees = Trees::parse([(org(), declared)]).unwrap();
        let queried = std::cell::Cell::new(false);
        let edges = |k| {
            queried.set(true);
            store.query_edges(k)
        };
        let queried = &queried;
        let next = |_| {
            let mut polls = 0;
            std::future::poll_fn(move |cx| {
                polls += 1;
                match (polls, queried.get()) {
                    (_, true) => Poll::Ready(Ok(1)),
                    (1, false) => {
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    }
                    _ => Poll::Ready(Err(StoreError::Other("counted alone".into()))),
                }
            })
        };
        let (get, put) = (|k| store.get_vertices(k), |w| store.put_edge(w));
        let reindex = |w| (store.1.reindex_edges)(w);
        let e = edge("north", "has_building", "hall");

        let none = Properties::new();
        let done = add_edge_indexed(&e, &none, &trees, get, edges, put, reindex, next).await;

        assert_eq!(done, Ok(()));
        assert_eq!(store.place("hall", "org"), (names(&["north"]), 0));
    }

    /// Given org declaring feeds and hall under north, when hall is detached with no other edge,
    /// then hall's edges are not queried; with a feeds edge too, they are queried once.
    #[tokio::test]
    async fn detaching_a_child_without_other_edges_makes_no_edge_query() {
        let store = plant();
        let declared = Tree {
            edges: Labels::prefix(Label::parse("has_").unwrap()),
            parent: Parent::Source,
            partition_depth: 0,
            edge_labels: Labels::from(Label::parse("feeds").unwrap()),
        };
        let trees = Trees::parse([(org(), declared)]).unwrap();
        let e = edge("north", "has_building", "hall");
        let none = Properties::new();
        let queries = std::cell::Cell::new(0);
        let detach = async || {
            let edges = |k| {
                queries.set(queries.get() + 1);
                store.query_edges(k)
            };
            let (get, delete) = (|k| store.get_vertices(k), |w| store.delete_edge(w));
            let reindex = |w| (store.1.reindex_edges)(w);
            remove_edge_indexed(&e, &trees, get, edges, delete, reindex).await
        };

        store.add_in(&trees, &e, &none).await.unwrap();
        detach().await.unwrap();
        assert_eq!(queries.get(), 0);

        store.add_in(&trees, &e, &none).await.unwrap();
        store.add("hall", "feeds", "m1").await.unwrap();
        detach().await.unwrap();
        assert_eq!(queries.get(), 1);
        assert_eq!(store.place("hall", "org"), (vec![], 0));
    }

    /// Given a tree that declares no edge labels, when a vertex's out-edges are re-indexed in
    /// it, then nothing is read or written.
    #[tokio::test]
    async fn reindexing_in_a_tree_without_edge_labels_makes_no_call() {
        use std::future::Ready;
        let declared = Tree {
            edges: Labels::none(),
            parent: Parent::Source,
            partition_depth: 0,
            edge_labels: Labels::none(),
        };
        let get = |_| -> Ready<Result<Option<Record>, StoreError>> { unreachable!("no read") };
        let edges = |_| -> Ready<Result<Vec<EdgeItem>, StoreError>> { unreachable!("no query") };
        let reindex = |_| -> Ready<Result<(), StoreError>> { unreachable!("no write") };

        let trees = Trees::parse([(org(), declared)]).unwrap();

        let done = reindex_out_edges(&v("a"), &org(), &trees, get, edges, reindex).await;

        assert_eq!(done, Ok(()));
    }

    /// Given alice placed in org and site, with 49 equality-indexed properties, when all 49
    /// change with no tree declared, then the bound before the read passes (99) but the write
    /// as read is 1 + 2 membership items + 49 deletes + 49 puts = 101: refused, nothing written.
    #[tokio::test]
    async fn an_update_counts_the_membership_items_it_reads() {
        let keys: Vec<String> = (0..49).map(|i| format!("k{i}")).collect();
        let indexes: Indexes = keys.iter().map(|k| (key(k), IndexKind::Equality)).collect();
        let changes: Vec<(&str, Option<Value>)> = keys
            .iter()
            .map(|k| (k.as_str(), Some(Value::Int(2))))
            .collect();
        let placed = crate::keys::Place {
            ancestors: vec!["root".to_owned()],
            children: 0,
            path: TreePath::parse("11"),
        };
        let record = Record {
            label: "person".to_owned(),
            properties: keys.iter().map(|k| (k.clone(), Value::Int(1))).collect(),
            degree: 0,
            revision: 0,
            born: "b".to_owned(),
            trees: [("org", &placed), ("site", &placed)]
                .map(|(t, p)| (t.to_owned(), p.clone()))
                .into(),
        };
        let get = |_| async { Ok(Some(record)) };
        let written = std::cell::Cell::new(false);
        let write = |_| {
            written.set(true);
            async { Ok(()) }
        };

        let (changes, none) = (changes_of(&changes), Trees::new());
        let got = update_vertex(&v("alice"), &changes, &indexes, &none, get, write).await;

        assert_eq!(got, Err(GraphError::TransactionTooLarge(101)));
        assert!(!written.get());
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
    /// membership items hold the ids, escaped in the keys; detaching m# removes its item again.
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
            store.members(),
            [
                "T#org V#h%23a%23l%23l building",
                "T#org V#m%23 sensor",
                "T#org V#north%25 site",
            ]
        );

        store.detach("h#a#l#l", "has_sensor", "m#").await.unwrap();
        assert_eq!(store.place("m#", "org"), (vec![], 0));
        assert_eq!(store.members().len(), 2);
    }

    fn float(f: f64) -> Value {
        Value::Float(crate::domain::Float::parse(f).unwrap())
    }

    /// Given meter m1 reading 0.5 (both-indexed) under hall by an edge with factor 1.25, when
    /// the reading becomes -0.0 and the factor f64::MAX, then both read back exactly (-0.0 as
    /// 0.0), the index finds m1 at 0.0, as integer 0 and from -1e-300 up, but not at 0.5.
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
        assert_eq!(store.found(at(Value::Int(0))).await, [v("m1")]);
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
        Trees::parse([
            (
                tree("org"),
                Tree {
                    edges: Labels::prefix(Label::parse("has_").unwrap()),
                    parent: Parent::Source,
                    partition_depth: 0,
                    edge_labels: Labels::none(),
                },
            ),
            (
                tree("meters"),
                Tree {
                    edges: Labels::from(Label::parse("sub_meter_of").unwrap()),
                    parent: Parent::Target,
                    partition_depth: 0,
                    edge_labels: Labels::none(),
                },
            ),
        ])
        .unwrap()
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
    /// its parent's plus the parent, each parent counts one child, and each child has one
    /// membership item in the tree, carrying its label.
    #[tokio::test]
    async fn attaching_writes_the_ancestors_and_one_membership_item_per_child() {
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
            store.members(),
            [
                "T#org V#hall building",
                "T#org V#m1 sensor",
                "T#org V#north site",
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
        let write = |_| async { panic!("no write") };
        let store = Store::default();
        let found = store
            .add_planned(&trees(), &e, &Properties::new(), read, write)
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
    /// tree state or membership item is written: an edge of no declared tree is as before.
    #[tokio::test]
    async fn an_edge_of_no_declared_tree_reads_nothing() {
        let store = plant();
        let e = edge("acme", "knows", "north");
        let read = |_| async { panic!("no read") };
        let write = |w| store.put_edge(w);
        (store.add_planned(&trees(), &e, &Properties::new(), read, write))
            .await
            .unwrap();
        assert_eq!(store.place("north", "org"), (vec![], 0));
        assert_eq!(store.members(), Vec::<String>::new());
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
            store.members(),
            [
                "T#meters V#m2 sensor",
                "T#meters V#m3 sensor",
                "T#org V#m1 sensor",
                "T#org V#m2 sensor",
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
        let found = (store.add_planned(&trees(), &e, &Properties::new(), read, write)).await;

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
    /// conflict and writes nothing: no membership item keeps the old label.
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
        let found = (store.add_planned(&trees(), &e, &Properties::new(), read, write)).await;

        assert_eq!(found, Err(GraphError::Conflict));
        assert_eq!(*store.0.borrow(), before.into_inner());
        assert_eq!(store.members(), Vec::<String>::new());
    }

    /// Given hall has_sensor m1 in org, read for its removal, when m1 is detached, deleted,
    /// added again as a meter and attached under hall again before the write (same ancestors),
    /// then the write is refused as a conflict and writes nothing: m1's membership item under
    /// its new label stays.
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
        let found = store.remove_planned(&trees(), &e, read, write).await;

        assert_eq!(found, Err(GraphError::Conflict));
        assert_eq!(*store.0.borrow(), before.into_inner());
        assert!(store.members().contains(&"T#org V#m1 meter".to_owned()));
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
    /// no ancestors, hall counts one child, and m1's membership item is gone; the edge too.
    #[tokio::test]
    async fn detaching_a_leaf_removes_its_ancestors_and_membership_item() {
        let store = planted().await;
        store.detach("hall", "has_sensor", "m1").await.unwrap();

        assert_eq!(store.place("m1", "org"), (vec![], 0));
        assert_eq!(store.place("hall", "org"), (names(&["acme", "north"]), 1));
        assert_eq!(
            store.members(),
            [
                "T#org V#hall building",
                "T#org V#m2 sensor",
                "T#org V#north site",
            ]
        );
        assert_eq!(store.edges(Direction::In, "m1", None).await, []);
        assert_eq!(store.degree("m1"), 0);
    }

    /// Removes `id` with its edges, the trees of [`trees`] declared, through `remove`.
    async fn cascade<R, RF>(store: &Store, id: &str, remove: R) -> Result<(), GraphError>
    where
        R: Fn(Edge) -> RF,
        RF: Future<Output = Result<(), GraphError>>,
    {
        let (edges, none) = (|k| store.query_edges(k), Indexes::new());
        let delete = || store.delete(id, &none);
        delete_vertex_cascade(&v(id), &trees(), edges, remove, delete).await
    }

    /// Given acme has_site north has_building hall, when north is deleted with its edges, then
    /// hall is detached first (acme's edge sorts first, and north is not yet a leaf), then north
    /// from acme, and north is gone.
    #[tokio::test]
    async fn a_cascade_detaches_the_children_before_the_vertex_itself() {
        let store = plant();
        store.attach("acme", "has_site", "north").await.unwrap();
        store.attach("north", "has_building", "hall").await.unwrap();
        let order = std::cell::RefCell::new(Vec::new());
        let remove = |e: Edge| {
            order.borrow_mut().push(e.target.as_str().to_owned());
            let store = &store;
            async move {
                store
                    .detach(e.source.as_str(), e.label.as_str(), e.target.as_str())
                    .await
            }
        };

        cascade(&store, "north", remove).await.unwrap();

        assert_eq!(order.into_inner(), ["hall", "north"]);
        assert_eq!(store.vertex("north").await, None);
        assert_eq!(store.place("hall", "org"), (vec![], 0));
        assert_eq!(store.place("acme", "org"), (vec![], 0));
        assert_eq!(store.members(), Vec::<String>::new());
        assert_eq!([store.degree("acme"), store.degree("hall")], [0, 0]);
    }

    /// Given alice knowing herself and bob, and carol knowing alice, when alice is deleted with
    /// her edges, then each edge is removed once and alice is gone.
    #[tokio::test]
    async fn a_cascade_removes_a_self_loop_once() {
        let store = people();
        for (source, target) in [("alice", "alice"), ("alice", "bob"), ("carol", "alice")] {
            store.add(source, "knows", target).await.unwrap();
        }
        let removed = std::cell::Cell::new(0);
        let remove = |e: Edge| {
            removed.set(removed.get() + 1);
            let store = &store;
            async move {
                store
                    .remove(e.source.as_str(), e.label.as_str(), e.target.as_str())
                    .await
            }
        };

        cascade(&store, "alice", remove).await.unwrap();

        assert_eq!(removed.get(), 3);
        assert_eq!(store.vertex("alice").await, None);
        assert_eq!([store.degree("bob"), store.degree("carol")], [0, 0]);
    }

    /// Given alice with two edges, when the second removal fails, then the error comes back,
    /// the first edge is gone and alice stays; a second call finishes, and an edge another
    /// writer removed meanwhile counts as removed.
    #[tokio::test]
    async fn a_failed_cascade_is_finished_by_calling_it_again() {
        let store = people();
        for target in ["bob", "carol"] {
            store.add("alice", "knows", target).await.unwrap();
        }
        let calls = std::cell::Cell::new(0);
        let failing = |e: Edge| {
            calls.set(calls.get() + 1);
            let (store, second) = (&store, calls.get() == 2);
            async move {
                if second {
                    return Err(GraphError::Throttled);
                }
                store
                    .remove(e.source.as_str(), e.label.as_str(), e.target.as_str())
                    .await
            }
        };

        assert_eq!(
            cascade(&store, "alice", failing).await,
            Err(GraphError::Throttled)
        );
        assert_eq!(store.degree("alice"), 1);
        assert!(store.vertex("alice").await.is_some());

        let gone = |e: Edge| {
            let store = &store;
            async move {
                store
                    .remove(e.source.as_str(), e.label.as_str(), e.target.as_str())
                    .await?;
                Err(GraphError::EdgeMissing(e))
            }
        };
        assert_eq!(cascade(&store, "alice", gone).await, Ok(()));
        assert_eq!(store.vertex("alice").await, None);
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
    /// alone, with one membership item.
    #[tokio::test]
    async fn a_detached_leaf_attaches_elsewhere() {
        let store = planted().await;
        store.detach("hall", "has_sensor", "m1").await.unwrap();
        store.attach("zeta", "has_sensor", "m1").await.unwrap();

        assert_eq!(store.place("m1", "org"), (names(&["zeta"]), 0));
        let of_m1: Vec<String> = (store.members().into_iter())
            .filter(|item| item.contains("V#m1 "))
            .collect();
        assert_eq!(of_m1, ["T#org V#m1 sensor"]);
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
        let found = (store.add_planned(&trees(), &e, &Properties::new(), read, write)).await;

        assert_eq!(found, Err(GraphError::Conflict));
        assert_eq!(store.place("m3", "org"), (vec![], 0));
        assert_eq!(store.place("hall", "org"), (vec![], 0));
        assert_eq!(store.members(), ["T#org V#north site"]);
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
        let found = store.remove_planned(&trees(), &e, read, write).await;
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
        let found = store.remove_planned(&trees(), &e, read, write).await;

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
        let found = store.remove_planned(&trees(), &e, read, write).await;

        assert_eq!(found, Err(GraphError::Conflict));
        assert_eq!(*store.0.borrow(), before.into_inner());
    }

    /// Given the planted tree and zeta has_sensor m3 added without the tree declared, when that
    /// edge and the tree edges are removed leaf first with org declared, then hall, m1 and m3
    /// can be deleted and no item of theirs is left: no vertex, edge, place or membership item.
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
        assert_eq!(store.members(), ["T#org V#north site"]);
        assert_eq!(store.place("north", "org"), (names(&["acme"]), 0));
    }

    /// Given the planted tree, when hall has_sensor m1 is removed without the tree declared,
    /// then m1 keeps its place and deleting it is refused, writing nothing; once the edge is
    /// added back and removed with org declared, m1 is deleted. A parent left counting children
    /// (acme, its site edge removed undeclared) is refused the same way.
    #[tokio::test]
    async fn a_vertex_still_placed_in_a_tree_is_not_deleted() {
        let store = planted().await;
        store.remove("hall", "has_sensor", "m1").await.unwrap();
        let before = store.0.borrow().clone();

        assert_eq!(
            store.delete("m1", &Indexes::new()).await,
            Err(GraphError::VertexInTree(org(), v("m1")))
        );
        assert_eq!(*store.0.borrow(), before);

        store.add("hall", "has_sensor", "m1").await.unwrap();
        store.detach("hall", "has_sensor", "m1").await.unwrap();
        store.delete("m1", &Indexes::new()).await.unwrap();
        assert_eq!(store.vertex("m1").await, None);

        store.remove("acme", "has_site", "north").await.unwrap();
        assert_eq!(
            store.delete("acme", &Indexes::new()).await,
            Err(GraphError::VertexInTree(org(), v("acme")))
        );
    }

    /// Given storage reports a conflict with another write, then every write reports the
    /// retryable `Conflict`.
    #[tokio::test]
    async fn a_storage_conflict_is_reported_as_retryable() {
        let conflict = || async { Err(StoreError::Conflict) };
        let (store, none) = (people(), Trees::new());
        let get = |keys| store.get_vertices(keys);
        let e = edge("alice", "knows", "bob");
        let alice = vertex("alice", "person", &[]);
        let indexes = Indexes::new();
        assert_eq!(
            add_vertex(&alice, &indexes, |_| conflict()).await,
            Err(GraphError::Conflict)
        );
        assert_eq!(
            (store.add_planned(&none, &e, &Properties::new(), get, |_| conflict())).await,
            Err(GraphError::Conflict)
        );
        assert_eq!(
            store.remove_planned(&none, &e, get, |_| conflict()).await,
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
        let store = people();
        let get = |keys| store.get_vertices(keys);
        let failed = |_| async { Err(StoreError::Other("throttled".into())) };
        let e = edge("alice", "knows", "bob");
        let failed = (store.add_planned(&Trees::new(), &e, &Properties::new(), get, failed)).await;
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
            &vertex.id,
            &changes,
            &indexes,
            &Trees::new(),
            record,
            written,
        ));
        assert_send(delete_vertex(&vertex.id, &indexes, record, written));
        assert_send(update_edge(&edge, &changes, written));
        let next =
            |_| -> std::future::Ready<Result<u64, StoreError>> { unreachable!("no attach runs") };
        let props = Properties::new();
        assert_send(add_edge_indexed(
            &edge, &props, &trees, records, edge_items, written, written, next,
        ));
        assert_send(remove_edge_indexed(
            &edge, &trees, records, edge_items, written, written,
        ));
        assert_send(edges(Direction::Out, &vertex.id, None, edge_items));
    }
}
