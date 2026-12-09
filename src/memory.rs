//! An in-memory storage for a graph handle: for unit tests and examples, not for production.

use std::collections::{BTreeMap, BTreeSet};
use std::future::ready;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use crate::domain::Value;
use crate::graph::{Storage, Stored};
use crate::keys::{
    Attach, Detach, EdgeDelete, EdgeIndexKeys, EdgeItem, EdgeReindex, EdgeUpdate, EdgeWrite,
    IndexItem, IndexKeys, IndexQuery, Key, KeyRange, Place, Read, Record, Rehang, Reindex,
    TreeIndex, Ulid, VertexDelete, VertexUpdate, VertexWrite,
};
use crate::logic::StoreError;

/// Items by key, shared by every clone. Applies each write whole under one lock with the
/// conditions the DynamoDB adapter checks, and refuses batch reads DynamoDB refuses. Every read
/// sees every earlier write, so `Read::Eventual` reads as `Read::Strong`.
// shortcut: one lock for all items and no paging, so it scales to test graphs only; use the
// emulator for anything bigger.
#[derive(Debug, Clone, Default)]
pub struct Memory(
    Arc<Mutex<BTreeMap<Key, Item>>>,
    Arc<Mutex<BTreeMap<(Key, String), u64>>>,
);

// Test-sized stores: a vertex item's size does not matter here.

#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Item {
    Vertex(Record),
    /// Its properties, and on the edge item a declaring tree indexes its keys in the labels index.
    Edge(BTreeMap<String, Value>, Option<EdgeIndexKeys>),
    Index,
    /// A vertex's place in the path-indexed tree, with copies of its label and properties.
    Membership {
        label: String,
        properties: BTreeMap<String, Value>,
        keys: IndexKeys,
    },
}

impl Memory {
    pub fn new() -> Self {
        Self::default()
    }

    /// The storage operations over these items, for `Graph::builder().storage(..)`.
    pub fn storage(&self) -> Storage {
        Storage::builder()
            .query_edges(self.port(Self::query_edges))
            .get_vertices(self.port(Self::get_vertices))
            .get_edges(self.port(Self::get_edges))
            .query_prefix(self.port(Self::query_prefix))
            .query_index(self.port(Self::query_index))
            .query_range(self.port(Self::query_range))
            .get_vertex(self.port(Self::get_vertex))
            .put_vertex(self.port(Self::put_vertex))
            .update_vertex(self.port(Self::update_vertex))
            .delete_vertex(self.port(Self::delete_vertex))
            .put_edge(self.port(Self::put_edge))
            .update_edge(self.port(Self::update_edge))
            .delete_edge(self.port(Self::delete_edge))
            .reindex_edges(self.port(Self::reindex_edges))
            .next_ordinal(self.port(Self::next_ordinal))
            .rehang(self.port(Self::rehang))
            .build()
    }

    fn port<In: 'static, Out: Send + 'static>(
        &self,
        op: fn(&Self, In) -> Result<Out, StoreError>,
    ) -> impl Fn(In) -> Stored<Out> + Send + Sync + 'static {
        let memory = self.clone();
        move |input| Box::pin(ready(op(&memory, input)))
    }

    pub(crate) fn items(&self) -> MutexGuard<'_, BTreeMap<Key, Item>> {
        self.0
            .lock()
            .expect("a writer panicked while holding the items")
    }

    fn query_edges(&self, (prefix, _): (Key, Read)) -> Result<Vec<EdgeItem>, StoreError> {
        let items = self.items();
        let edge = |(key, item): (&Key, &Item)| match item {
            Item::Edge(properties, _) => Some(EdgeItem {
                key: key.clone(),
                properties: properties.clone(),
            }),
            _ => None,
        };
        Ok(under(&items, &prefix).filter_map(edge).collect())
    }

    fn get_vertices(&self, (keys, _): (Vec<Key>, Read)) -> Result<Vec<(Key, Record)>, StoreError> {
        batch(&keys)?;
        let items = self.items();
        let vertex = |key: Key| match items.get(&key) {
            Some(Item::Vertex(record)) => Some((key, record.clone())),
            _ => None,
        };
        Ok(keys.into_iter().filter_map(vertex).collect())
    }

    fn get_edges(&self, keys: Vec<Key>) -> Result<Vec<EdgeItem>, StoreError> {
        batch(&keys)?;
        let items = self.items();
        let edge = |key: Key| match items.get(&key) {
            Some(Item::Edge(properties, _)) => Some(EdgeItem {
                key,
                properties: properties.clone(),
            }),
            _ => None,
        };
        Ok(keys.into_iter().filter_map(edge).collect())
    }

    fn query_prefix(&self, prefix: Key) -> Result<Vec<Key>, StoreError> {
        let items = self.items();
        Ok(under(&items, &prefix).map(|(k, _)| k.clone()).collect())
    }

    fn query_index(&self, query: IndexQuery) -> Result<Vec<IndexItem>, StoreError> {
        let items = self.items();
        let found = items.iter().filter_map(|(key, item)| {
            if let (Item::Edge(properties, Some(keys)), TreeIndex::Edges) = (item, query.index) {
                let within =
                    keys.labels == query.partition && keys.path.as_str().starts_with(&query.prefix);
                return within.then(|| IndexItem {
                    key: key.clone(),
                    label: None,
                    properties: properties.clone(),
                    path: keys.path.clone(),
                });
            }
            let Item::Membership {
                label,
                properties,
                keys,
            } = item
            else {
                return None;
            };
            let (partition, sort) = match query.index {
                TreeIndex::Subtree => (&keys.subtree, keys.path.as_str()),
                TreeIndex::Labels => (&keys.labels, keys.path.as_str()),
                TreeIndex::Children => (&keys.children, keys.sibling.as_str()),
                TreeIndex::Edges => return None,
            };
            let within = *partition == query.partition && sort.starts_with(&query.prefix);
            within.then(|| IndexItem {
                key: key.clone(),
                label: Some(label.clone()),
                properties: properties.clone(),
                path: keys.path.clone(),
            })
        });
        Ok(found.collect())
    }

    fn query_range(&self, range: KeyRange) -> Result<Vec<Key>, StoreError> {
        let items = self.items();
        Ok((items.keys())
            .filter(|k| k.pk == range.pk)
            .filter(|k| range.from.as_ref().is_none_or(|from| k.sk >= *from))
            .filter(|k| range.to.as_ref().is_none_or(|to| k.sk <= *to))
            .cloned()
            .collect())
    }

    fn get_vertex(&self, (key, _): (Key, Read)) -> Result<Option<Record>, StoreError> {
        Ok(match self.items().get(&key) {
            Some(Item::Vertex(record)) => Some(record.clone()),
            _ => None,
        })
    }

    fn put_vertex(&self, write: VertexWrite) -> Result<(), StoreError> {
        transaction(1 + write.index.len())?;
        let mut items = self.items();
        if items.contains_key(&write.key) {
            return Err(StoreError::AlreadyExists);
        }
        // A counter is stamp enough: the items live and die with this process.
        static BORN: AtomicU64 = AtomicU64::new(0);
        let born = Ulid::new(0, BORN.fetch_add(1, Ordering::Relaxed).into());
        let (key, record, index) = write.record(born.to_string());
        items.insert(key, Item::Vertex(record));
        items.extend(index.into_iter().map(|k| (k, Item::Index)));
        Ok(())
    }

    fn update_vertex(&self, write: VertexUpdate) -> Result<(), StoreError> {
        transaction(1 + write.membership.len() + write.delete.len() + write.put.len())?;
        if let Some(twice) = write.delete.iter().find(|k| write.put.contains(k)) {
            // As DynamoDB refuses a transaction touching one item twice.
            return Err(StoreError::Other(format!(
                "{twice:?} twice in one transaction"
            )));
        }
        let mut items = self.items();
        let Some(Item::Vertex(read)) = items.get(&write.key) else {
            return Err(StoreError::Missing(write.key));
        };
        if read.revision != write.revision || read.born != write.born {
            return Err(StoreError::Conflict);
        }
        let member = |k| matches!(items.get(k), Some(Item::Membership { .. }));
        if let Some(missing) = write.membership.iter().find(|k| !member(k)) {
            // Not Conflict: the vertex is as read, so a retry would fail alike.
            return Err(StoreError::Other(format!(
                "membership item {missing:?} is missing"
            )));
        }
        let vertex = record(&mut items, &write.key);
        changed(&mut vertex.properties, &write.changes);
        vertex.revision += 1;
        for k in &write.membership {
            if let Some(Item::Membership { properties, .. }) = items.get_mut(k) {
                changed(properties, &write.changes);
            }
        }
        for k in write.delete {
            items.remove(&k);
        }
        items.extend(write.put.into_iter().map(|k| (k, Item::Index)));
        Ok(())
    }

    fn delete_vertex(&self, write: VertexDelete) -> Result<(), StoreError> {
        transaction(1 + write.index.len())?;
        let mut items = self.items();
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
        // The counters are attributes of the vertex item, so they go with it.
        let mut counters = self.1.lock().expect("a writer panicked while counting");
        counters.retain(|(k, _), _| *k != write.key);
        Ok(())
    }

    /// The vertex at `parent` counts one more child in `tree`: the count, from 1.
    fn next_ordinal(&self, (parent, tree): (Key, String)) -> Result<u64, StoreError> {
        let items = self.items();
        if !matches!(items.get(&parent), Some(Item::Vertex(_))) {
            return Err(StoreError::Missing(parent));
        }
        let mut counters = self.1.lock().expect("a writer panicked while counting");
        let count = counters.entry((parent, tree)).or_default();
        *count += 1;
        Ok(*count)
    }

    fn put_edge(&self, write: EdgeWrite) -> Result<(), StoreError> {
        let attached = |a: &Attach| {
            let reindexed = a.reindex.as_ref().map_or(0, |r| r.edges.len());
            1 + reindexed
        };
        transaction(write.degree.len() + 2 + write.attach.iter().map(attached).sum::<usize>())?;
        let mut items = self.items();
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
            if record(&mut items, &a.child).label != a.label {
                return Err(StoreError::Conflict);
            }
            if a.index.above != parent.path {
                return Err(StoreError::Conflict);
            }
            let child = record(&mut items, &a.child);
            if (child.revision, &child.born) != (a.index.revision, &a.index.born) {
                return Err(StoreError::Conflict);
            }
            if a.reindex
                .as_ref()
                .is_some_and(|r| !holds(&items, &a.child, r))
            {
                return Err(StoreError::Conflict);
            }
        }
        for i in &write.indexed {
            let at = place(&items, &i.source, &i.tree);
            if at.path != i.read.as_ref().map(|k| k.path.clone()) || at.ancestors != i.ancestors {
                return Err(StoreError::Conflict);
            }
        }
        if write.put.iter().any(|k| items.contains_key(k)) {
            return Err(StoreError::AlreadyExists);
        }
        for (k, n) in write.degree {
            record(&mut items, &k).degree += n;
        }
        for key in write.put {
            let indexed = write.indexed.iter().find(|i| i.item == key);
            let keys = indexed.and_then(|i| i.keys.clone());
            items.insert(key, Item::Edge(write.properties.clone(), keys));
        }
        // One revision step for the child however many path-indexed trees it moves in.
        let mut bumped = BTreeSet::new();
        for a in write.attach {
            let child = &mut record(&mut items, &a.child).trees;
            child.entry(a.tree.clone()).or_default().ancestors = a.ancestors;
            let parent = record(&mut items, &a.parent);
            parent.trees.entry(a.tree.clone()).or_default().children += 1;
            let (i, child) = (a.index, record(&mut items, &a.child));
            child.trees.entry(a.tree.clone()).or_default().path = Some(i.keys.path.clone());
            if bumped.insert(a.child.clone()) {
                child.revision += 1;
            }
            let (label, properties, keys) = (a.label, i.properties, i.keys);
            let member = Item::Membership {
                label,
                properties,
                keys,
            };
            items.insert(i.membership, member);
            reindexed(&mut items, a.reindex.into_iter().flat_map(|r| r.edges));
        }
        Ok(())
    }

    fn update_edge(&self, write: EdgeUpdate) -> Result<(), StoreError> {
        let mut items = self.items();
        let edge = |k| matches!(items.get(k), Some(Item::Edge(..)));
        if let Some(missing) = write.keys.iter().find(|k| !edge(k)) {
            return Err(StoreError::Missing(missing.clone()));
        }
        for k in &write.keys {
            if let Some(Item::Edge(properties, _)) = items.get_mut(k) {
                changed(properties, &write.changes);
            }
        }
        Ok(())
    }

    fn delete_edge(&self, write: EdgeDelete) -> Result<(), StoreError> {
        let detached = |d: &Detach| {
            let reindexed = d.reindex.as_ref().map_or(0, |r| r.edges.len());
            1 + reindexed
        };
        let detach = write.detach.iter().map(detached).sum::<usize>();
        transaction(write.degree.len() + write.delete.len() + detach)?;
        let mut items = self.items();
        if let Some(missing) = write.delete.iter().find(|k| !items.contains_key(k)) {
            return Err(StoreError::Missing(missing.clone()));
        }
        let vertex = |k| matches!(items.get(k), Some(Item::Vertex(_)));
        if let Some((missing, _)) = write.degree.iter().find(|(k, _)| !vertex(k)) {
            return Err(StoreError::Missing(missing.clone()));
        }
        // DynamoDB refuses a transaction that touches an item twice.
        let updated = write
            .detach
            .iter()
            .flat_map(|d| &d.reindex)
            .flat_map(|r| &r.edges);
        if let Some((twice, _)) = updated.into_iter().find(|(k, _)| write.delete.contains(k)) {
            return Err(StoreError::Other(format!(
                "{twice:?} is deleted and updated"
            )));
        }
        for d in &write.detach {
            let child = place(&items, &d.child, &d.tree);
            if child.ancestors != d.ancestors || child.children > 0 {
                return Err(StoreError::Conflict);
            }
            let child = record(&mut items, &d.child);
            let m = &d.membership;
            if child.label != d.label || (child.revision, &child.born) != (m.revision, &m.born) {
                return Err(StoreError::Conflict);
            }
            if d.reindex
                .as_ref()
                .is_some_and(|r| !holds(&items, &d.child, r))
            {
                return Err(StoreError::Conflict);
            }
        }
        for s in &write.stay {
            if place(&items, &s.child, &s.tree).ancestors != s.ancestors {
                return Err(StoreError::Conflict);
            }
        }
        for (k, n) in write.degree {
            record(&mut items, &k).degree -= n;
        }
        for k in write.delete {
            items.remove(&k);
        }
        let mut bumped = BTreeSet::new();
        for d in write.detach {
            let child = &mut record(&mut items, &d.child).trees;
            child.entry(d.tree.clone()).or_default().ancestors.clear();
            let child = record(&mut items, &d.child);
            child.trees.entry(d.tree.clone()).or_default().path = None;
            if bumped.insert(d.child.clone()) {
                child.revision += 1;
            }
            items.remove(&d.membership.key);
            reindexed(&mut items, d.reindex.into_iter().flat_map(|r| r.edges));
            let parent = &mut record(&mut items, &d.parent).trees;
            parent.entry(d.tree).or_default().children -= 1;
        }
        Ok(())
    }

    fn rehang(&self, write: Rehang) -> Result<(), StoreError> {
        let edges = write.reindex.as_ref().map_or(0, |r| r.edges.len());
        // Each parent's update, the deletes, and the two puts (or checks of a kept edge).
        let edge = (write.edge.as_ref()).map_or(0, |e| {
            usize::from(e.from.is_some()) + 1 + e.delete.len() + 2
        });
        transaction(2 + edges + edge + usize::from(write.under.is_some()))?;
        let mut items = self.items();
        if !matches!(items.get(&write.vertex), Some(Item::Vertex(_))) {
            return Err(StoreError::Conflict);
        }
        let at = place(&items, &write.vertex, &write.tree);
        if (at.ancestors, at.path) != (write.before.clone(), write.before_path.clone()) {
            return Err(StoreError::Conflict);
        }
        let moved = record(&mut items, &write.vertex);
        let i = &write.index;
        if moved.label != write.label || (moved.revision, &moved.born) != (i.revision, &i.born) {
            return Err(StoreError::Conflict);
        }
        if (write.reindex.as_ref()).is_some_and(|r| !holds(&items, &write.vertex, r)) {
            return Err(StoreError::Conflict);
        }
        if let Some(under) = &write.under {
            let parent = place(&items, under, &write.tree);
            let above = &write.ancestors[..write.ancestors.len() - 1];
            if parent.ancestors != above || parent.path != i.above {
                return Err(StoreError::Conflict);
            }
        }
        if let Some(e) = &write.edge {
            let to = place(&items, &e.to, &write.tree);
            let above = &write.ancestors[..write.ancestors.len() - 1];
            let vertex = |k| matches!(items.get(k), Some(Item::Vertex(_)));
            let parents = e.from.iter().chain([&e.to]).all(vertex);
            if !parents || to.ancestors != above || to.path != i.above {
                return Err(StoreError::Conflict);
            }
            let edge = |k| matches!(items.get(k), Some(Item::Edge(..)));
            let put = match e.kept {
                true => e.put.iter().all(edge),
                false => !e.put.iter().any(|k| items.contains_key(k)),
            };
            if !e.delete.iter().all(edge) || !put {
                return Err(StoreError::Conflict);
            }
        }
        if let Some(e) = write.edge {
            for k in &e.delete {
                items.remove(k);
            }
            for k in e.put.into_iter().filter(|_| !e.kept) {
                items.insert(k, Item::Edge(e.properties.clone(), None));
            }
            if let Some(from) = &e.from {
                let from = record(&mut items, from);
                from.degree -= 1;
                from.trees.entry(write.tree.clone()).or_default().children -= 1;
            }
            let to = record(&mut items, &e.to);
            to.degree += u64::from(!e.kept);
            to.trees.entry(write.tree.clone()).or_default().children += 1;
            // One edge item in its partition went and one came, or for a root only came.
            if e.from.is_none() && !e.kept {
                record(&mut items, &write.vertex).degree += 1;
            }
        }
        let moved = record(&mut items, &write.vertex);
        let place = moved.trees.entry(write.tree.clone()).or_default();
        place.ancestors = write.ancestors;
        place.path = Some(write.index.keys.path.clone());
        moved.revision += 1;
        let (label, properties, keys) = (write.label, write.index.properties, write.index.keys);
        let member = Item::Membership {
            label,
            properties,
            keys,
        };
        items.insert(write.index.membership, member);
        reindexed(&mut items, write.reindex.into_iter().flat_map(|r| r.edges));
        Ok(())
    }

    fn reindex_edges(&self, write: EdgeReindex) -> Result<(), StoreError> {
        // The source's check and one update per edge.
        transaction(1 + write.edges.len())?;
        let mut items = self.items();
        let path = match items.get(&write.source) {
            Some(Item::Vertex(_)) => place(&items, &write.source, &write.tree).path,
            _ => return Err(StoreError::Moved),
        };
        let ancestors = place(&items, &write.source, &write.tree).ancestors;
        if path.as_ref() != write.keys.as_ref().map(|k| &k.path) || ancestors != write.ancestors {
            return Err(StoreError::Moved);
        }
        let edge = |k| matches!(items.get(k), Some(Item::Edge(..)));
        if let Some((missing, _)) = write.edges.iter().find(|(k, _)| !edge(k)) {
            return Err(StoreError::Missing(missing.clone()));
        }
        reindexed(&mut items, write.edges);
        Ok(())
    }
}

fn under<'a>(
    items: &'a BTreeMap<Key, Item>,
    prefix: &'a Key,
) -> impl Iterator<Item = (&'a Key, &'a Item)> {
    (items.iter()).filter(|(k, _)| k.pk == prefix.pk && k.sk.starts_with(&prefix.sk))
}

/// DynamoDB refuses a transaction of more than 100 operations.
fn transaction(operations: usize) -> Result<(), StoreError> {
    if operations > 100 {
        return Err(StoreError::Other(format!(
            "a transaction takes at most 100 operations, not {operations}"
        )));
    }
    Ok(())
}

/// Refuses what BatchGetItem refuses: no key, more than 100, or a key twice.
fn batch(keys: &[Key]) -> Result<(), StoreError> {
    let distinct: BTreeSet<&Key> = keys.iter().collect();
    if keys.is_empty() || keys.len() > 100 || distinct.len() != keys.len() {
        return Err(StoreError::Other(format!(
            "a batch read takes 1 to 100 distinct keys, not {keys:?}"
        )));
    }
    Ok(())
}

/// A vertex's place in a tree; a vertex not in the tree has the empty place.
fn place(items: &BTreeMap<Key, Item>, key: &Key, tree: &str) -> Place {
    match items.get(key) {
        Some(Item::Vertex(record)) => record.trees.get(tree).cloned().unwrap_or_default(),
        _ => Place::default(),
    }
}

/// Whether `child` still counts the edge items it was read with and each edge of `reindex` exists.
fn holds(items: &BTreeMap<Key, Item>, child: &Key, reindex: &Reindex) -> bool {
    let degree = match items.get(child) {
        Some(Item::Vertex(record)) => record.degree,
        _ => return false,
    };
    let edge = |k| matches!(items.get(k), Some(Item::Edge(..)));
    degree == reindex.degree && reindex.edges.iter().all(|(k, _)| edge(k))
}

/// Gives each edge its keys in the labels index, or takes them away.
fn reindexed(
    items: &mut BTreeMap<Key, Item>,
    edges: impl IntoIterator<Item = (Key, Option<EdgeIndexKeys>)>,
) {
    for (key, keys) in edges {
        if let Some(Item::Edge(_, slot)) = items.get_mut(&key) {
            *slot = keys;
        }
    }
}

/// Sets (`Some`) or removes (`None`) each changed property.
fn changed(properties: &mut BTreeMap<String, Value>, changes: &BTreeMap<String, Option<Value>>) {
    for (name, value) in changes {
        match value {
            Some(value) => properties.insert(name.clone(), value.clone()),
            None => properties.remove(name),
        };
    }
}

/// The record of a vertex item checked to exist under the same lock.
fn record<'a>(items: &'a mut BTreeMap<Key, Item>, key: &Key) -> &'a mut Record {
    match items.get_mut(key) {
        Some(Item::Vertex(record)) => record,
        _ => unreachable!("checked to be a vertex under the same lock"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{
        Edge, IndexKind, Indexes, Label, Labels, Parent, Properties, PropertyKey, Tree, TreeName,
        Trees, Vertex, VertexId,
    };
    use crate::logic::{
        GraphError, add_edge_indexed, add_vertex, delete_vertex, get_vertex, remove_edge_indexed,
        update_vertex,
    };
    use crate::traversal::{Traversal, ids};

    fn v(id: &str) -> VertexId {
        VertexId::parse(id).unwrap()
    }

    fn vertex(id: &str, properties: Properties) -> Vertex {
        Vertex {
            id: v(id),
            label: Label::parse("node").unwrap(),
            properties,
        }
    }

    async fn found(s: &Storage, traversal: Traversal) -> Vec<VertexId> {
        let mut found = ids(
            &traversal,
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

    /// Given no items, when a re-index of 100 edges (101 operations with the source's check)
    /// is applied, then it is refused before anything is read, as DynamoDB refuses it; 99 pass
    /// that check and are refused only as the source is missing.
    #[test]
    fn a_reindex_over_100_operations_is_refused() {
        let reindex = |n| EdgeReindex {
            source: Key {
                pk: "V#a".into(),
                sk: "V".into(),
            },
            tree: "org".into(),
            keys: None,
            ancestors: Vec::new(),
            edges: (0..n)
                .map(|i| {
                    let sk = format!("O#weight#m{i}");
                    (
                        Key {
                            pk: "V#a".into(),
                            sk,
                        },
                        None,
                    )
                })
                .collect(),
        };
        let memory = Memory::new();
        assert!(matches!(
            memory.reindex_edges(reindex(100)),
            Err(StoreError::Other(_))
        ));
        assert_eq!(memory.reindex_edges(reindex(99)), Err(StoreError::Moved));
    }

    /// Given a vertex a
    /// When its next ordinal is taken in org twice, in loc once, and for a missing vertex b;
    /// then a is deleted, added again and taken in org once more
    /// Then org counts 1, 2 and loc 1; b is Missing and not created; the re-added a starts at 1.
    #[tokio::test]
    async fn a_memory_counts_ordinals_per_vertex_and_tree() {
        let memory = Memory::new();
        let s = memory.storage();
        let next = |id: &str, tree: &str| {
            (s.next_ordinal)((crate::keys::vertex_key(&v(id)), tree.to_owned()))
        };
        let (a, none) = (vertex("a", Properties::new()), Indexes::new());
        let add = || add_vertex(&a, &none, |w| (s.put_vertex)(w));
        add().await.unwrap();
        let counted = [
            next("a", "org").await,
            next("a", "org").await,
            next("a", "loc").await,
        ];
        assert_eq!(counted, [Ok(1), Ok(2), Ok(1)]);
        let b = crate::keys::vertex_key(&v("b"));
        assert_eq!(next("b", "org").await, Err(StoreError::Missing(b.clone())));
        assert!(!memory.items().contains_key(&b));
        let get = |k| (s.get_vertex)((k, Read::Strong));
        delete_vertex(&v("a"), &Indexes::new(), get, |w| (s.delete_vertex)(w))
            .await
            .unwrap();
        add().await.unwrap();
        assert_eq!(next("a", "org").await, Ok(1));
    }

    /// Given two vertices added, then each is stamped with its own ULID: 26 lower-case
    /// Crockford digits, as DynamoDB's adapter stamps it.
    #[tokio::test]
    async fn a_vertex_is_stamped_with_a_ulid() {
        let s = Memory::new().storage();
        let mut stamps = Vec::new();
        for id in ["a", "b"] {
            let vertex = vertex(id, Properties::new());
            let added = add_vertex(&vertex, &Indexes::new(), |w| (s.put_vertex)(w)).await;
            added.unwrap();
            let key = crate::keys::vertex_key(&v(id));
            let record = (s.get_vertex)((key, Read::Strong)).await.unwrap().unwrap();
            stamps.push(record.born);
        }
        assert_ne!(stamps[0], stamps[1]);
        for stamp in stamps {
            let crockford = |c: char| c.is_ascii_digit() || "abcdefghjkmnpqrstvwxyz".contains(c);
            assert!(stamp.len() == 26 && stamp.chars().all(crockford), "{stamp}");
        }
    }

    /// Given a vertex added with "name" declared for equality, when it is added again, then it is
    /// refused as existing; an index start finds it, and a second vertex once added as well.
    #[tokio::test]
    async fn a_vertex_is_written_once_with_its_index_items() {
        let s = Memory::new().storage();
        let name = PropertyKey::parse("name").unwrap();
        let indexes = Indexes::from([(name.clone(), IndexKind::Equality)]);
        let named = |text: &str| Properties::from([(name.clone(), Value::Str(text.into()))]);
        let put = |w| (s.put_vertex)(w);
        add_vertex(&vertex("a", named("x")), &indexes, put)
            .await
            .unwrap();
        add_vertex(&vertex("b", named("x")), &indexes, put)
            .await
            .unwrap();
        let again = add_vertex(&vertex("a", named("y")), &indexes, put).await;

        assert_eq!(again, Err(GraphError::VertexExists(v("a"))));
        let by_name = Traversal::v_has(&indexes, name.clone(), Value::Str("x".into()));
        assert_eq!(found(&s, by_name.unwrap()).await, [v("a"), v("b")]);
    }

    /// Given root, mid and leaf joined by tree edges, then the root's descendants are mid and
    /// leaf; mid cannot be deleted while it has edges, nor detached while it has a child, and
    /// once the leaf's edge is removed the leaf can be deleted.
    #[tokio::test]
    async fn tree_edges_keep_the_tree_and_the_degrees() {
        let s = Memory::new().storage();
        let tree = TreeName::parse("t").unwrap();
        let down = Labels::from(Label::parse("down").unwrap());
        let trees = Trees::parse([(
            tree.clone(),
            Tree {
                edges: down,
                parent: Parent::Source,
                partition_depth: 0,
                edge_labels: Labels::none(),
            },
        )])
        .unwrap();
        for id in ["root", "mid", "leaf"] {
            let put = |w| (s.put_vertex)(w);
            add_vertex(&vertex(id, Properties::new()), &Indexes::new(), put)
                .await
                .unwrap();
        }
        let edge = |source: &str, target: &str| Edge {
            source: v(source),
            label: Label::parse("down").unwrap(),
            target: v(target),
        };
        let edges = |k| (s.query_edges)((k, Read::Strong));
        let reindex = |w| (s.reindex_edges)(w);
        for (source, target) in [("root", "mid"), ("mid", "leaf")] {
            let (get, put) = (|k| (s.get_vertices)((k, Read::Strong)), |w| (s.put_edge)(w));
            let e = edge(source, target);
            let next = |k| (s.next_ordinal)(k);
            add_edge_indexed(
                &e,
                &Properties::new(),
                &trees,
                get,
                edges,
                put,
                reindex,
                next,
            )
            .await
            .unwrap();
        }

        let below = Traversal::v([v("root")])
            .descendants(tree, None)
            .indexed(&trees);
        assert_eq!(found(&s, below).await, [v("leaf"), v("mid")]);
        let (get, delete) = (
            |k| (s.get_vertex)((k, Read::Strong)),
            |w| (s.delete_vertex)(w),
        );
        let busy = delete_vertex(&v("mid"), &Indexes::new(), get, delete).await;
        assert_eq!(busy, Err(GraphError::VertexHasEdges(v("mid"))));
        let (get, delete) = (
            |k| (s.get_vertices)((k, Read::Strong)),
            |w| (s.delete_edge)(w),
        );
        let parent =
            remove_edge_indexed(&edge("root", "mid"), &trees, get, edges, delete, reindex).await;
        assert_eq!(
            parent,
            Err(GraphError::TreeHasChildren(
                TreeName::parse("t").unwrap(),
                v("mid")
            ))
        );
        remove_edge_indexed(&edge("mid", "leaf"), &trees, get, edges, delete, reindex)
            .await
            .unwrap();
        let (get, delete) = (
            |k| (s.get_vertex)((k, Read::Strong)),
            |w| (s.delete_vertex)(w),
        );
        delete_vertex(&v("leaf"), &Indexes::new(), get, delete)
            .await
            .unwrap();
    }

    /// Given a vertex read for an update and then for a delete, when each time it is deleted
    /// and added again with the same properties before the write, then each write is refused
    /// as a conflict: the new item has a new creation stamp.
    #[tokio::test]
    async fn a_stale_write_to_a_vertex_added_again_alike_is_refused() {
        let s = Memory::new().storage();
        let a = vertex("a", Properties::new());
        let none = Indexes::new();
        let put = |w| (s.put_vertex)(w);
        add_vertex(&a, &none, put).await.unwrap();
        let again = async || {
            let get = |k| (s.get_vertex)((k, Read::Strong));
            delete_vertex(&v("a"), &none, get, |w| (s.delete_vertex)(w))
                .await
                .unwrap();
            add_vertex(&a, &none, put).await.unwrap();
        };
        let get = |k| (s.get_vertex)((k, Read::Strong));
        let changes = [(PropertyKey::parse("x").unwrap(), Some(Value::Int(1)))].into();

        let update = |w| async {
            again().await;
            (s.update_vertex)(w).await
        };
        let got = update_vertex(&v("a"), &changes, &none, &Trees::new(), get, update).await;
        assert_eq!(got, Err(GraphError::Conflict));
        let delete = |w| async {
            again().await;
            (s.delete_vertex)(w).await
        };
        let got = delete_vertex(&v("a"), &none, get, delete).await;
        assert_eq!(got, Err(GraphError::Conflict));
        assert_eq!(get_vertex(&v("a"), get).await, Ok(Some(a)));
    }

    /// Given a vertex write with 100 index items, then its 101 operations are refused, as
    /// DynamoDB refuses such a transaction; with 99 it is written.
    #[tokio::test]
    async fn a_vertex_write_takes_at_most_a_hundred_operations() {
        let s = Memory::new().storage();
        let key = |i: usize| crate::keys::vertex_key(&v(&i.to_string()));
        let index: Vec<Key> = (1..=100).map(key).collect();
        let write = |n| crate::keys::VertexWrite {
            key: key(0),
            label: "person".into(),
            properties: Default::default(),
            index: index[..n].to_vec(),
        };

        assert!((s.put_vertex)(write(100)).await.is_err());
        (s.put_vertex)(write(99)).await.unwrap();
    }

    /// Given keys for a batch read, then none, more than 100, or one key twice are refused, as
    /// BatchGetItem refuses them.
    #[tokio::test]
    async fn batch_reads_take_one_to_a_hundred_distinct_keys() {
        let s = Memory::new().storage();
        let key = |i: usize| crate::keys::vertex_key(&v(&i.to_string()));
        let refused = [
            Vec::new(),
            (0..101).map(key).collect(),
            vec![key(1), key(1)],
        ];
        for keys in refused {
            assert!(
                (s.get_vertices)((keys.clone(), Read::Eventual))
                    .await
                    .is_err()
            );
            assert!((s.get_edges)(keys).await.is_err());
        }
        assert_eq!(
            (s.get_vertices)(((0..100).map(key).collect(), Read::Eventual)).await,
            Ok(Vec::new())
        );
    }
}
