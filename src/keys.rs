//! Key layout of every item. Pure: no DynamoDB types.
//!
//! - Vertex:   pk = `V#<id>`, sk = `V`, attributes `label` and `props`
//! - Index:    pk = `P#<property key>#<S|I|B>#<value>`, sk = `V#<id>`, for declared property keys
//! - Out-edge: pk = `V#<source>`, sk = `O#<label>#<target>`
//! - In-edge:  pk = `V#<target>`, sk = `I#<label>#<source>`

use std::collections::BTreeMap;

use crate::domain::{Direction, Edge, Label, PropertyKey, SEP, Value, VertexId};

/// A full item key, or a partition key plus sort-key prefix for a query.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Key {
    pub pk: String,
    pub sk: String,
}

/// The attributes of a vertex item as stored: not yet validated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub label: String,
    pub properties: BTreeMap<String, Value>,
}

/// One atomic write: both `put` keys are new, and every `must_exist` key is present.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdgeWrite {
    pub put: [Key; 2],
    pub must_exist: Vec<Key>,
}

/// One atomic write: the vertex item is new, and its index items go in with it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VertexWrite {
    pub key: Key,
    pub record: Record,
    pub index: Vec<Key>,
}

pub fn vertex_key(vertex: &VertexId) -> Key {
    Key {
        pk: partition(vertex),
        sk: "V".into(),
    }
}

// shortcut: all vertices sharing one key and value are in one partition; bucket it when a value gets hot.
fn index_partition(key: &PropertyKey, value: &Value) -> String {
    // The type tag keeps Int(42) and Str("42") apart; the value comes last, so it may contain `#`.
    let value = match value {
        Value::Str(s) => format!("S{SEP}{s}"),
        Value::Int(i) => format!("I{SEP}{i}"),
        Value::Bool(b) => format!("B{SEP}{b}"),
    };
    format!("P{SEP}{}{SEP}{value}", key.as_str())
}

/// The key of the item that makes `vertex` findable by `key = value`.
pub fn index_key(key: &PropertyKey, value: &Value, vertex: &VertexId) -> Key {
    Key {
        pk: index_partition(key, value),
        sk: partition(vertex),
    }
}

/// Partition and sort-key prefix matching every vertex with `key = value`.
pub fn index_prefix(key: &PropertyKey, value: &Value) -> Key {
    Key {
        pk: index_partition(key, value),
        sk: format!("V{SEP}"),
    }
}

/// The vertex an index item points at; `None` if the key is not an index key.
pub fn vertex_from_index_key(key: &Key) -> Option<VertexId> {
    key.pk.strip_prefix("P#")?;
    VertexId::parse(key.sk.strip_prefix("V#")?).ok()
}

fn tag(direction: Direction) -> char {
    match direction {
        Direction::Out => 'O',
        Direction::In => 'I',
    }
}

fn partition(vertex: &VertexId) -> String {
    format!("V{SEP}{}", vertex.as_str())
}

/// The key of the item that makes `edge` readable in `direction`.
pub fn edge_key(direction: Direction, edge: &Edge) -> Key {
    let (own, other) = match direction {
        Direction::Out => (&edge.source, &edge.target),
        Direction::In => (&edge.target, &edge.source),
    };
    Key {
        pk: partition(own),
        sk: format!(
            "{}{SEP}{}{SEP}{}",
            tag(direction),
            edge.label.as_str(),
            other.as_str()
        ),
    }
}

/// Partition and sort-key prefix matching `vertex`'s edges in `direction`, of one label or all.
pub fn edge_prefix(direction: Direction, vertex: &VertexId, label: Option<&Label>) -> Key {
    let t = tag(direction);
    Key {
        pk: partition(vertex),
        // The trailing separator stops label `knows` from matching `knowsx`.
        sk: match label {
            Some(label) => format!("{t}{SEP}{}{SEP}", label.as_str()),
            None => format!("{t}{SEP}"),
        },
    }
}

/// The edge an item key stands for; `None` if the key is not an edge key of `direction`.
pub fn edge_from_key(direction: Direction, key: &Key) -> Option<Edge> {
    let own = VertexId::parse(key.pk.strip_prefix("V#")?).ok()?;
    let mut parts = key.sk.split(SEP);
    if parts.next()? != tag(direction).to_string() {
        return None;
    }
    let label = Label::parse(parts.next()?).ok()?;
    let other = VertexId::parse(parts.next()?).ok()?;
    if parts.next().is_some() {
        return None;
    }
    let (source, target) = match direction {
        Direction::Out => (own, other),
        Direction::In => (other, own),
    };
    Some(Edge {
        source,
        label,
        target,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn edge(source: &str, label: &str, target: &str) -> Edge {
        Edge {
            source: VertexId::parse(source).unwrap(),
            label: Label::parse(label).unwrap(),
            target: VertexId::parse(target).unwrap(),
        }
    }

    fn key(pk: &str, sk: &str) -> Key {
        Key {
            pk: pk.into(),
            sk: sk.into(),
        }
    }

    #[test]
    fn the_out_edge_item_lives_in_the_source_partition() {
        assert_eq!(
            edge_key(Direction::Out, &edge("alice", "knows", "bob")),
            key("V#alice", "O#knows#bob")
        );
    }

    #[test]
    fn the_in_edge_item_lives_in_the_target_partition() {
        assert_eq!(
            edge_key(Direction::In, &edge("alice", "knows", "bob")),
            key("V#bob", "I#knows#alice")
        );
    }

    #[test]
    fn a_labelled_prefix_ends_with_the_separator() {
        let alice = VertexId::parse("alice").unwrap();
        let knows = Label::parse("knows").unwrap();
        let prefix = edge_prefix(Direction::Out, &alice, Some(&knows));
        assert_eq!(prefix, key("V#alice", "O#knows#"));
        let longer_label = edge_key(Direction::Out, &edge("alice", "knowsx", "bob"));
        assert!(!longer_label.sk.starts_with(&prefix.sk));
    }

    #[test]
    fn an_unlabelled_prefix_matches_every_label_of_its_direction_only() {
        let alice = VertexId::parse("alice").unwrap();
        let prefix = edge_prefix(Direction::In, &alice, None);
        assert_eq!(prefix, key("V#alice", "I#"));
        let incoming = edge_key(Direction::In, &edge("bob", "likes", "alice"));
        let outgoing = edge_key(Direction::Out, &edge("alice", "likes", "bob"));
        assert_eq!(incoming.pk, prefix.pk);
        assert!(incoming.sk.starts_with(&prefix.sk));
        assert!(!outgoing.sk.starts_with(&prefix.sk));
    }

    #[test]
    fn the_vertex_item_shares_its_partition_with_its_edges_but_matches_no_edge_prefix() {
        let alice = VertexId::parse("alice").unwrap();
        let vertex = vertex_key(&alice);
        assert_eq!(vertex, key("V#alice", "V"));
        for direction in [Direction::Out, Direction::In] {
            let prefix = edge_prefix(direction, &alice, None);
            assert_eq!(vertex.pk, prefix.pk);
            assert!(!vertex.sk.starts_with(&prefix.sk));
        }
    }

    fn age() -> PropertyKey {
        PropertyKey::parse("age").unwrap()
    }

    #[test]
    fn an_index_item_is_keyed_by_property_and_value_then_vertex() {
        let alice = VertexId::parse("alice").unwrap();
        let item = index_key(&age(), &Value::Int(42), &alice);
        assert_eq!(item, key("P#age#I#42", "V#alice"));
        let prefix = index_prefix(&age(), &Value::Int(42));
        assert_eq!(prefix.pk, item.pk);
        assert!(item.sk.starts_with(&prefix.sk));
        assert!(!prefix.sk.is_empty());
        assert_eq!(vertex_from_index_key(&item), Some(alice));
    }

    #[test]
    fn values_of_different_types_or_keys_have_different_index_partitions() {
        let name = PropertyKey::parse("name").unwrap();
        let partitions = [
            index_prefix(&age(), &Value::Int(42)).pk,
            index_prefix(&age(), &Value::Str("42".into())).pk,
            index_prefix(&age(), &Value::Int(-42)).pk,
            index_prefix(&age(), &Value::Bool(true)).pk,
            index_prefix(&age(), &Value::Str("true".into())).pk,
            index_prefix(&name, &Value::Int(42)).pk,
            index_prefix(&name, &Value::Str("a#b".into())).pk,
            index_prefix(&name, &Value::Str("a".into())).pk,
        ];
        let distinct: std::collections::BTreeSet<_> = partitions.iter().collect();
        assert_eq!(distinct.len(), partitions.len());
    }

    #[test]
    fn a_key_that_is_not_an_index_key_points_at_no_vertex() {
        assert_eq!(vertex_from_index_key(&key("V#alice", "V#bob")), None);
        assert_eq!(
            vertex_from_index_key(&key("P#age#I#42", "O#knows#bob")),
            None
        );
        assert_eq!(vertex_from_index_key(&key("P#age#I#42", "V#")), None);
    }

    #[test]
    fn both_item_keys_decode_back_to_the_same_edge() {
        let e = edge("alice", "knows", "bob");
        for direction in [Direction::Out, Direction::In] {
            assert_eq!(
                edge_from_key(direction, &edge_key(direction, &e)),
                Some(e.clone())
            );
        }
    }

    #[test]
    fn a_key_that_is_not_an_edge_of_the_direction_does_not_decode() {
        let out = edge_key(Direction::Out, &edge("alice", "knows", "bob"));
        assert_eq!(edge_from_key(Direction::In, &out), None);
        assert_eq!(
            edge_from_key(Direction::Out, &key("V#alice", "O#knows")),
            None
        );
        assert_eq!(
            edge_from_key(Direction::Out, &key("V#alice", "O#knows#bob#x")),
            None
        );
        assert_eq!(
            edge_from_key(Direction::Out, &key("X#alice", "O#knows#bob")),
            None
        );
    }
}
