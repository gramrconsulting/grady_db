//! Graph operations. Pure: storage is passed in as closures, so tests run on an in-memory set.

use crate::domain::{Direction, Edge, Label, VertexId};
use crate::keys::{Key, edge_from_key, edge_key, edge_prefix};

/// What a storage closure can report.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StoreError {
    #[error("an item with that key already exists")]
    AlreadyExists,
    #[error("storage: {0}")]
    Other(String),
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum GraphError {
    #[error("edge {0:?} already exists")]
    EdgeExists(Edge),
    #[error("item {0:?} is not a valid edge key")]
    CorruptKey(Key),
    #[error("storage: {0}")]
    Storage(String),
}

/// Adds `edge`. `put_pair_fn` must write both keys atomically and fail with
/// `StoreError::AlreadyExists`, writing nothing, if either exists.
pub async fn add_edge<F, Fut>(edge: &Edge, put_pair_fn: F) -> Result<(), GraphError>
where
    F: FnOnce([Key; 2]) -> Fut,
    Fut: Future<Output = Result<(), StoreError>>,
{
    let pair = [
        edge_key(Direction::Out, edge),
        edge_key(Direction::In, edge),
    ];
    put_pair_fn(pair).await.map_err(|e| match e {
        StoreError::AlreadyExists => GraphError::EdgeExists(edge.clone()),
        StoreError::Other(msg) => GraphError::Storage(msg),
    })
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
        .map_err(|e| match e {
            StoreError::Other(msg) => GraphError::Storage(msg),
            e => GraphError::Storage(e.to_string()),
        })?
        .into_iter()
        .map(|key| edge_from_key(direction, &key).ok_or(GraphError::CorruptKey(key)))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::collections::BTreeSet;

    #[derive(Default)]
    struct Store(RefCell<BTreeSet<Key>>);

    impl Store {
        async fn put_pair(&self, pair: [Key; 2]) -> Result<(), StoreError> {
            let mut items = self.0.borrow_mut();
            if pair.iter().any(|k| items.contains(k)) {
                return Err(StoreError::AlreadyExists);
            }
            items.extend(pair);
            Ok(())
        }

        async fn query_prefix(&self, prefix: Key) -> Result<Vec<Key>, StoreError> {
            let items = self.0.borrow();
            Ok(items
                .iter()
                .filter(|k| k.pk == prefix.pk && k.sk.starts_with(&prefix.sk))
                .cloned()
                .collect())
        }

        async fn add(&self, source: &str, label: &str, target: &str) -> Result<(), GraphError> {
            add_edge(&edge(source, label, target), |pair| self.put_pair(pair)).await
        }

        async fn edges(
            &self,
            direction: Direction,
            vertex: &str,
            label: Option<&str>,
        ) -> Vec<Edge> {
            let label = label.map(|l| Label::parse(l).unwrap());
            edges(direction, &v(vertex), label.as_ref(), |p| {
                self.query_prefix(p)
            })
            .await
            .unwrap()
        }
    }

    fn v(id: &str) -> VertexId {
        VertexId::parse(id).unwrap()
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
        let store = Store::default();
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
        let store = Store::default();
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
        let store = Store::default();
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
        let store = Store::default();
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
        let store = Store::default();
        store.add("alice", "knows", "bob").await.unwrap();
        store.add("alice", "likes", "bob").await.unwrap();

        assert_eq!(store.edges(Direction::Out, "alice", None).await.len(), 2);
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
