//! Graph operations. Pure: storage is passed in as closures, so tests run on an in-memory set.

use std::collections::BTreeMap;

use crate::domain::{
    Direction, Edge, Indexes, Label, Predicate, Properties, PropertyKey, Value, Vertex, VertexId,
};

use crate::keys::{
    END, EdgeDelete, EdgeWrite, Key, Record, VertexWrite, edge_from_key, edge_key, edge_prefix,
    index_key, range_key, vertex_key,
};

/// What a storage closure can report.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StoreError {
    #[error("an item with that key already exists")]
    AlreadyExists,
    /// Another write got there first; nothing was written.
    #[error("a concurrent write conflicted")]
    Conflict,
    #[error("required item {0:?} does not exist")]
    Missing(Key),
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
    #[error("edge {0:?} already exists")]
    EdgeExists(Edge),
    #[error("edge {0:?} does not exist")]
    EdgeMissing(Edge),
    #[error(
        "the text of range-indexed property {0:?} contains NUL, which ends a range index value"
    )]
    NulInRangeText(PropertyKey),
    #[error("item {0:?} is not a valid key of its kind")]
    CorruptKey(Key),
    /// Another writer changed an item this write depends on; nothing was written. Retry.
    #[error("a concurrent write conflicted; read again and retry")]
    Conflict,
    #[error("storage: {0}")]
    Storage(String),
}

pub(crate) fn storage(e: StoreError) -> GraphError {
    match e {
        StoreError::Other(msg) => GraphError::Storage(msg),
        StoreError::Conflict => GraphError::Conflict,
        e => GraphError::Storage(e.to_string()),
    }
}

/// Adds `vertex`, findable afterwards by each of its properties whose key `indexes` declares.
/// `put_vertex_fn` must apply the write atomically and fail with `StoreError::AlreadyExists`,
/// writing nothing, if the vertex key exists.
///
/// The index only knows vertices added with the key declared: there is no backfill.
/// A range index covers integer and text values; a bool under a range-declared key gets no
/// range item. Text under a range-declared key may not contain NUL ([`GraphError::NulInRangeText`]).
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
    let record = Record {
        label: vertex.label.as_str().to_owned(),
        degree: 0,
        revision: 0,
        properties: stored(&vertex.properties),
    };
    let write = VertexWrite {
        key: vertex_key(&vertex.id),
        record,
        index,
    };
    put_vertex_fn(write).await.map_err(|e| match e {
        StoreError::AlreadyExists => GraphError::VertexExists(vertex.id.clone()),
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
    let equality = kind.equality().then(|| index_key(key, value, id));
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

/// Adds `edge` between two existing vertices, counting it in their degrees. `put_edge_fn` must
/// apply the write atomically: `StoreError::Missing` if a `degree` key is absent, else `StoreError::AlreadyExists`
/// if a `put` key exists; nothing is written in either case.
pub async fn add_edge<F, Fut>(edge: &Edge, put_edge_fn: F) -> Result<(), GraphError>
where
    F: FnOnce(EdgeWrite) -> Fut,
    Fut: Future<Output = Result<(), StoreError>>,
{
    let source = vertex_key(&edge.source);
    let write = EdgeWrite {
        put: edge_keys(edge),
        degree: degree_changes(edge),
    };
    put_edge_fn(write).await.map_err(|e| match e {
        StoreError::AlreadyExists => GraphError::EdgeExists(edge.clone()),
        StoreError::Missing(key) if key == source => GraphError::VertexMissing(edge.source.clone()),
        StoreError::Missing(_) => GraphError::VertexMissing(edge.target.clone()),
        e => storage(e),
    })
}

/// Removes `edge`, uncounting it from its vertices' degrees. `delete_edge_fn` must apply the
/// write atomically: `StoreError::Missing` if a `delete` key is absent, writing nothing.
pub async fn remove_edge<F, Fut>(edge: &Edge, delete_edge_fn: F) -> Result<(), GraphError>
where
    F: FnOnce(EdgeDelete) -> Fut,
    Fut: Future<Output = Result<(), StoreError>>,
{
    let delete = edge_keys(edge);
    let write = EdgeDelete {
        delete: delete.clone(),
        degree: degree_changes(edge),
    };
    delete_edge_fn(write).await.map_err(|e| match e {
        StoreError::Missing(key) if delete.contains(&key) => GraphError::EdgeMissing(edge.clone()),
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

/// `vertex`'s edges in `direction`, of one label or all. `query_prefix_fn` returns every
/// key in the partition whose sort key starts with the prefix.
pub async fn edges<F, Fut>(
    direction: Direction,
    vertex: &VertexId,
    label: Option<&Label>,
    query_prefix_fn: F,
) -> Result<Vec<Edge>, GraphError>
where
    F: FnOnce(Key) -> Fut,
    Fut: Future<Output = Result<Vec<Key>, StoreError>>,
{
    query_prefix_fn(edge_prefix(direction, vertex, label))
        .await
        .map_err(storage)?
        .into_iter()
        .map(|key| edge_from_key(direction, &key).ok_or(GraphError::CorruptKey(key)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::collections::BTreeMap;

    use crate::domain::IndexKind;

    /// Items by key; only vertex items carry a record.
    #[derive(Default)]
    struct Store(RefCell<BTreeMap<Key, Option<Record>>>);

    impl Store {
        async fn put_vertex(&self, write: VertexWrite) -> Result<(), StoreError> {
            let mut items = self.0.borrow_mut();
            if items.contains_key(&write.key) {
                return Err(StoreError::AlreadyExists);
            }
            items.insert(write.key, Some(write.record));
            items.extend(write.index.into_iter().map(|k| (k, None)));
            Ok(())
        }

        async fn get_vertex(&self, key: Key) -> Result<Option<Record>, StoreError> {
            Ok(self.0.borrow().get(&key).cloned().flatten())
        }

        async fn put_edge(&self, write: EdgeWrite) -> Result<(), StoreError> {
            let mut items = self.0.borrow_mut();
            let vertex = |k| matches!(items.get(k), Some(Some(_)));
            if let Some((missing, _)) = write.degree.iter().find(|(k, _)| !vertex(k)) {
                return Err(StoreError::Missing(missing.clone()));
            }
            if write.put.iter().any(|k| items.contains_key(k)) {
                return Err(StoreError::AlreadyExists);
            }
            for (k, n) in write.degree {
                items.get_mut(&k).unwrap().as_mut().unwrap().degree += n;
            }
            items.extend(write.put.map(|k| (k, None)));
            Ok(())
        }

        async fn delete_edge(&self, write: EdgeDelete) -> Result<(), StoreError> {
            let mut items = self.0.borrow_mut();
            if let Some(missing) = write.delete.iter().find(|k| !items.contains_key(k)) {
                return Err(StoreError::Missing(missing.clone()));
            }
            let vertex = |k| matches!(items.get(k), Some(Some(_)));
            if let Some((missing, _)) = write.degree.iter().find(|(k, _)| !vertex(k)) {
                return Err(StoreError::Missing(missing.clone()));
            }
            for (k, n) in write.degree {
                items.get_mut(&k).unwrap().as_mut().unwrap().degree -= n;
            }
            for k in write.delete {
                items.remove(&k);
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
            let items = self.0.borrow();
            items[&vertex_key(&v(id))].as_ref().unwrap().degree
        }

        async fn vertex(&self, id: &str) -> Option<Vertex> {
            get_vertex(&v(id), |k| self.get_vertex(k)).await.unwrap()
        }

        async fn add(&self, source: &str, label: &str, target: &str) -> Result<(), GraphError> {
            add_edge(&edge(source, label, target), |write| self.put_edge(write)).await
        }

        async fn remove(&self, source: &str, label: &str, target: &str) -> Result<(), GraphError> {
            remove_edge(&edge(source, label, target), |write| {
                self.delete_edge(write)
            })
            .await
        }

        async fn edges(
            &self,
            direction: Direction,
            vertex: &str,
            label: Option<&str>,
        ) -> Vec<Edge> {
            let label = label.map(|l| Label::parse(l).unwrap());
            let mut found = edges(direction, &v(vertex), label.as_ref(), |p| {
                self.query_prefix(p)
            })
            .await
            .unwrap();
            // Result order is unspecified.
            found.sort();
            found
        }
    }

    fn v(id: &str) -> VertexId {
        VertexId::parse(id).unwrap()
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
            assert_eq!((write.record.degree, write.record.revision), (0, 0));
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
            };
            store
                .0
                .borrow_mut()
                .insert(vertex_key(&v(id)), Some(record));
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
        add_edge(&loop_edge, |write| {
            assert_eq!(write.degree, [(vertex_key(&v("alice")), 2)]);
            store.put_edge(write)
        })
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

    #[tokio::test]
    async fn a_stored_key_that_is_not_an_edge_is_reported() {
        let bad = Key {
            pk: "V#alice".into(),
            sk: "O#knows".into(),
        };
        let got = edges(Direction::Out, &v("alice"), None, |_| async {
            Ok(vec![bad.clone()])
        })
        .await;
        assert_eq!(got, Err(GraphError::CorruptKey(bad.clone())));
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
        assert_eq!(
            add_edge(&e, |_| conflict()).await,
            Err(GraphError::Conflict)
        );
        assert_eq!(
            remove_edge(&e, |_| conflict()).await,
            Err(GraphError::Conflict)
        );
    }

    #[tokio::test]
    async fn a_storage_failure_is_passed_on() {
        let failed = add_edge(&edge("alice", "knows", "bob"), |_| async {
            Err(StoreError::Other("throttled".into()))
        })
        .await;
        assert_eq!(failed, Err(GraphError::Storage("throttled".into())));

        let failed = edges(Direction::Out, &v("alice"), None, |_| async {
            Err(StoreError::Other("throttled".into()))
        })
        .await;
        assert_eq!(failed, Err(GraphError::Storage("throttled".into())));
    }
}
