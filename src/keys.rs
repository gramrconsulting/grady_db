//! Key layout of every item. Pure: no DynamoDB types.
//!
//! - Vertex:   pk = `V#<id>`, sk = `V`, attributes `lbl`, `dgr`, `rev`, `crtd`,
//!   per tree `up#<tree>`, `chldn#<tree>`, `pth#<tree>` and `nxt#<tree>`, and one per property
//! - Index:    pk = `P#<property key>#<S|N|B>#<value>`, sk = `V#<id>`, for declared property keys
//! - Range:    pk = `R#<property key>#<S|N>`, sk = `<ordered value>\0<id>`, for range-declared keys
//! - Out-edge: pk = `V#<source>`, sk = `O#<label>#<target>`, one attribute per property
//! - In-edge:  pk = `V#<target>`, sk = `I#<label>#<source>`, the same attributes (a copy)
//! - Membership: pk = `V#<id>`, sk = `T#<tree>`, per path-indexed tree a vertex is attached in
//! - An out-edge of a label a path index declares, from a source in that index's tree,
//!   also carries `lblx` = `E#<tree>#<head>#<edge label>` and `tpth` = the source's path
//!
//! The keys are the attributes `pk` and `sk`; every attribute grady owns is reserved
//! ([`crate::domain::RESERVED`]) or, per tree, holds `#`, so no property key names one.
//! Every vertex id in a key, and in the joined ancestor list, is [`escape`]d: it holds no `#`.

use std::collections::BTreeMap;

#[cfg(test)]
use crate::domain::Float;
use crate::domain::{
    Direction, Edge, Label, Predicate, PropertyKey, SEP, Shards, TreeName, Value, VertexId, whole,
};

/// A full item key, or a partition key plus sort-key prefix for a query.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Key {
    pub pk: String,
    pub sk: String,
}

/// How fresh a read must be.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Read {
    /// May miss a write that succeeded a moment ago: enough for queries.
    Eventual,
    /// Sees every write that succeeded before it, at twice the read units in DynamoDB: for
    /// the reads a conditional write is computed from.
    Strong,
}

/// The attributes of a vertex item as stored: not yet validated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub label: String,
    pub properties: BTreeMap<String, Value>,
    /// Edge items in the vertex's partition: storage bookkeeping, not a property.
    pub degree: u64,
    /// Moves on with every property write, so a write based on a read can check nothing
    /// changed since; edge writes leave it alone, but for an attach or detach in the
    /// path-indexed tree, which copies or drops the properties.
    pub revision: u64,
    /// The ULID storage gave the item when it was written (`crtd`), unique per add: a vertex deleted
    /// and added again restarts its revision but gets a new stamp.
    pub born: String,
    /// Its place in each tree it was ever attached in or under, by tree name: storage
    /// bookkeeping, not a property.
    pub trees: BTreeMap<String, Place>,
}

/// A vertex's keys in the three tree indexes: it has all of them or none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexKeys {
    /// Its path below its root: the sort key of the subtree and label indexes.
    pub path: TreePath,
    /// The partition keys of the subtree, label and children indexes.
    pub subtree: String,
    pub labels: String,
    pub children: String,
    /// Its sort key in the children index.
    pub sibling: String,
}

/// An out-edge's keys in the `labels` index: its label's partition under its source's head,
/// where the edges sort by their source's path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdgeIndexKeys {
    pub labels: String,
    pub path: TreePath,
}

/// Part of an [`EdgeWrite`] of a label a path index declares: the vertex `source` still has
/// the path of the index keys it was `read` with (`None`: outside the tree), and the edge item
/// `item` carries `keys` (`None`: its source is outside the tree).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexedEdge {
    pub source: Key,
    /// The path-indexed tree, which names the source's path attribute.
    pub tree: String,
    pub read: Option<IndexKeys>,
    /// The source's ancestors as read, which must still hold: a path repeats across roots.
    pub ancestors: Vec<String>,
    /// One of the two edge items written.
    pub item: Key,
    pub keys: Option<EdgeIndexKeys>,
}

/// Part of an [`Attach`] or [`Detach`] in the path-indexed tree whose index declares edge
/// labels: the child still counts `degree` edge items as read, and each item of its out-edges
/// of those labels in `edges` (the one the tree indexes) still exists and gets its keys in the labels index (`Some`) or
/// loses them (`None`). Only the edges that fit in the transaction; the rest follow as
/// [`EdgeReindex`] writes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reindex {
    pub degree: u64,
    pub edges: Vec<(Key, Option<EdgeIndexKeys>)>,
}

/// One atomic write after an attach or detach, for out-edges its transaction had no room for:
/// the vertex `source` still has the path of `keys` in `tree` (`None`: no path there),
/// and each edge item in `edges` exists and gets its keys in the labels index (`Some`) or
/// loses them (`None`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdgeReindex {
    pub source: Key,
    /// The path-indexed tree, which names the source's path attribute.
    pub tree: String,
    pub keys: Option<IndexKeys>,
    /// The source's ancestors with `keys`, which must still hold: a path repeats across roots.
    pub ancestors: Vec<String>,
    pub edges: Vec<(Key, Option<EdgeIndexKeys>)>,
}

impl EdgeReindex {
    /// The same write for `edges` instead, without copying its own.
    pub fn with(&self, edges: Vec<(Key, Option<EdgeIndexKeys>)>) -> Self {
        Self {
            source: self.source.clone(),
            tree: self.tree.clone(),
            keys: self.keys.clone(),
            ancestors: self.ancestors.clone(),
            edges,
        }
    }
}

/// Part of an [`Attach`] in the path-indexed tree: the child's index keys, and the parent's
/// path as read (`above`, `None` for a root), which must still hold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Indexed {
    pub above: Option<TreePath>,
    pub keys: IndexKeys,
    /// The child's revision and creation stamp as read, which must still hold; its revision
    /// moves on, as the attach copies its properties.
    pub revision: u64,
    pub born: String,
    /// The child's membership item, put with its label, `keys` and these properties as read.
    pub membership: Key,
    pub properties: BTreeMap<String, Value>,
}

/// Where a vertex stands in one tree, as stored.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Place {
    /// Its ancestors, root-most first; empty when it has no parent.
    pub ancestors: Vec<String>,
    /// How many children it has.
    pub children: u64,
    /// Its path, in the path-indexed tree while it has a parent there.
    pub path: Option<TreePath>,
}

/// An edge item as stored: its key and the edge's properties, not yet validated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdgeItem {
    pub key: Key,
    pub properties: BTreeMap<String, Value>,
}

/// One atomic write: both `put` keys are new and each carries `properties`, each `degree`
/// vertex exists and its degree grows by the count, and each `attach` holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdgeWrite {
    pub put: [Key; 2],
    pub properties: BTreeMap<String, Value>,
    pub degree: Vec<(Key, u64)>,
    pub attach: Vec<Attach>,
    /// One per tree whose path index declares the edge's label.
    pub indexed: Vec<IndexedEdge>,
}

/// Part of an edge write: `child` goes under `parent` in `tree`. The child still has no
/// parent and no children there and is still labelled `label` (its membership item carries
/// it), and the parent's ancestors are still `ancestors` less its last, the parent itself;
/// then the child's ancestors become `ancestors` and the parent counts one child more. Both
/// vertices are `degree` keys.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attach {
    pub tree: String,
    pub parent: Key,
    pub child: Key,
    pub label: String,
    pub ancestors: Vec<String>,
    pub index: Indexed,
    /// Set when the tree declares edge labels.
    pub reindex: Option<Reindex>,
}

/// One atomic write moving `vertex` to another place in `tree`. It still has the ancestors
/// and path it was read with (`before`, `before_path`), its label `label`, the revision and
/// stamp of `index`, and with `reindex` its degree; then its ancestors become `ancestors`, its
/// path and membership item those of `index`, its revision moves on, and its out-edges in
/// `reindex` get their keys as in an attach. `edge` is set for the top of a moved subtree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rehang {
    pub tree: String,
    pub vertex: Key,
    pub label: String,
    pub before: Vec<String>,
    pub before_path: Option<TreePath>,
    pub ancestors: Vec<String>,
    pub index: Indexed,
    pub reindex: Option<Reindex>,
    pub edge: Option<Rehung>,
    /// Below the top: the parent, which must still have the ancestors `ancestors` less itself
    /// and the path `index.above`, so a child never takes a place its parent has left.
    pub under: Option<Key>,
}

/// Part of a [`Rehang`]: its tree edge from the parent `from` (`None` for a root) is
/// deleted (`delete`, both items existing), the one to `to` put (`put`, both new, with
/// `properties`). `to` still has the ancestors `Rehang::ancestors` less itself, and the
/// path `Indexed::above`; each parent's degree and child count move by one.
/// With `kept` (a backfill, `from` `None`), the `put` items already exist and stay as they
/// are: they are only checked, and only `to`'s child count moves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rehung {
    pub from: Option<Key>,
    pub delete: Vec<Key>,
    pub to: Key,
    pub put: [Key; 2],
    pub properties: BTreeMap<String, Value>,
    pub kept: bool,
}

/// One atomic write: both `keys` exist, and on each the properties in `changes` are set
/// (`Some`) or removed (`None`) one by one; other properties stay as they are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdgeUpdate {
    pub keys: [Key; 2],
    pub changes: BTreeMap<String, Option<Value>>,
}

/// One atomic write: both `delete` keys exist and go, each `degree` vertex's degree drops by
/// the count, and each `detach` and `stay` holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdgeDelete {
    pub delete: [Key; 2],
    pub degree: Vec<(Key, u64)>,
    pub detach: Vec<Detach>,
    pub stay: Vec<Stay>,
}

/// Part of an edge delete: `child` leaves `parent` in `tree`. The child's ancestors are still
/// `ancestors` (the parent last), it has no children there and is still labelled `label`; then
/// its ancestors go and the parent counts one child less. Both vertices are `degree` keys.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Detach {
    pub tree: String,
    pub parent: Key,
    pub child: Key,
    pub label: String,
    pub ancestors: Vec<String>,
    /// The child's membership item and path go too.
    pub membership: Membership,
    /// Set when the tree declares edge labels.
    pub reindex: Option<Reindex>,
}

/// Part of a [`Detach`]: the child's membership item `key` goes; the
/// child must still be at `revision` and `born` as read, and its revision moves on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Membership {
    pub key: Key,
    pub revision: u64,
    pub born: String,
}

/// Part of an edge delete: `child` was read not hanging under the edge in `tree`, so it stays
/// where it is. Its ancestors there are still `ancestors` (empty: none). It is a `degree` key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stay {
    pub tree: String,
    pub child: Key,
    pub ancestors: Vec<String>,
}

/// One atomic write: the vertex item at `key` is still at `revision` and was `born` as read
/// (a re-added vertex restarts its revision, so the revision alone does not tell it apart); its
/// properties in `changes` are set (`Some`) or removed (`None`), others stay, and its revision
/// moves on; the `delete` index items go and the `put` ones come. Each `membership` item still
/// exists and gets the same changes to its copy of the properties.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VertexUpdate {
    pub key: Key,
    pub revision: u64,
    pub born: String,
    pub changes: BTreeMap<String, Option<Value>>,
    pub delete: Vec<Key>,
    pub put: Vec<Key>,
    pub membership: Vec<Key>,
}

/// One atomic write: the vertex item at `key` is still at `revision` and `born` as read, as
/// in [`VertexUpdate`], and counts no edge items; it goes with its `index` items.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VertexDelete {
    pub key: Key,
    pub revision: u64,
    pub born: String,
    pub index: Vec<Key>,
}

/// One atomic write: the vertex item is new, and its index items go in with it. Storage
/// writes it at degree and revision 0, in no tree, with a fresh [`Record::born`] stamp.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VertexWrite {
    pub key: Key,
    pub label: String,
    pub properties: BTreeMap<String, Value>,
    pub index: Vec<Key>,
}

impl VertexWrite {
    /// The item this write stores, stamped `born`.
    pub fn record(self, born: String) -> (Key, Record, Vec<Key>) {
        let record = Record {
            label: self.label,
            properties: self.properties,
            degree: 0,
            revision: 0,
            born,
            trees: BTreeMap::new(),
        };
        (self.key, record, self.index)
    }
}

/// Escapes a vertex id for a key or the ancestor list: `%` becomes `%25` and `#` `%23`, so it
/// holds no separator. Injective, and an id with neither character stays as it is.
pub fn escape(id: &str) -> String {
    id.replace('%', "%25").replace(SEP, "%23")
}

/// The id [`escape`] made `text` from; `None` if no id escapes to it.
pub fn unescape(text: &str) -> Option<String> {
    let mut id = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(i) = rest.find(['%', SEP]) {
        id.push_str(&rest[..i]);
        id.push(match rest.get(i..i + 3)? {
            "%25" => '%',
            "%23" => SEP,
            _ => return None,
        });
        rest = &rest[i + 3..];
    }
    id.push_str(rest);
    Some(id)
}

fn id_of(text: &str) -> Option<VertexId> {
    VertexId::parse(&unescape(text)?).ok()
}

/// A vertex's ancestors, root-most first, as one stored string: escaped and joined by `#`.
pub fn ancestor_list(ancestors: &[String]) -> String {
    let escaped: Vec<String> = ancestors.iter().map(|a| escape(a)).collect();
    escaped.join(&SEP.to_string())
}

/// The ancestors [`ancestor_list`] joined into `list`; `None` if it is not such a list.
pub fn ancestors_from_list(list: &str) -> Option<Vec<String>> {
    list.split(SEP).map(unescape).collect()
}

pub fn vertex_key(vertex: &VertexId) -> Key {
    Key {
        pk: partition(vertex),
        sk: VERTEX.into(),
    }
}

/// The sort key of every vertex item.
pub const VERTEX: &str = "V";

/// `key`, then the shard and count when there is more than one: a key has no `#` and a type
/// tag is a letter, so a count never names a shard of an unsharded layout or of another count.
fn sharded(key: &PropertyKey, shard: u16, shards: Shards) -> String {
    match shards.get() {
        1 => key.as_str().to_owned(),
        n => format!("{}{SEP}{shard}/{n}", key.as_str()),
    }
}

fn index_partition(key: &str, value: &Value) -> Option<String> {
    // The type tag keeps Int(42) and Str("42") apart; the value comes last, so it may contain `#`.
    let value = match value {
        Value::Str(s) => format!("S{SEP}{s}"),
        // A whole number as its integer, an integer and a float alike; any other float as its
        // shortest text that reads back as the same float: one text per numeric value.
        Value::Int(i) => format!("N{SEP}{i}"),
        Value::Float(f) => match whole(f.get()) {
            Some(i) => format!("N{SEP}{i}"),
            None => format!("N{SEP}{:e}", f.get()),
        },
        Value::Bool(b) => format!("B{SEP}{b}"),
        Value::List(_) | Value::Map(_) => return None,
    };
    Some(format!("P{SEP}{key}{SEP}{value}"))
}

/// The shard of `shards` that holds `vertex`'s index items: FNV-1a (64 bit) of its id's bytes.
// The hash is part of the storage layout: changing it strands every sharded index item.
pub fn shard_of(vertex: &VertexId, shards: Shards) -> u16 {
    let hash = vertex
        .as_str()
        .bytes()
        .fold(0xcbf2_9ce4_8422_2325_u64, |h, b| {
            (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
        });
    (hash % u64::from(shards.get())) as u16
}

/// The key of the item that makes `vertex` findable by `key = value`; `None` for a list or
/// a map, which are not indexed.
pub fn index_key(
    key: &PropertyKey,
    value: &Value,
    vertex: &VertexId,
    shards: Shards,
) -> Option<Key> {
    let key = sharded(key, shard_of(vertex, shards), shards);
    Some(Key {
        pk: index_partition(&key, value)?,
        sk: partition(vertex),
    })
}

/// Partition and sort-key prefix matching every vertex with `key = value`, one per shard;
/// `None` for a list or a map.
pub fn index_prefix(key: &PropertyKey, value: &Value, shards: Shards) -> Option<Vec<Key>> {
    (0..shards.get())
        .map(|shard| {
            Some(Key {
                pk: index_partition(&sharded(key, shard, shards), value)?,
                sk: format!("V{SEP}"),
            })
        })
        .collect()
}

/// The vertex an index item points at; `None` if the key is not an index key.
pub fn vertex_from_index_key(key: &Key) -> Option<VertexId> {
    key.pk.strip_prefix("P#")?;
    id_of(key.sk.strip_prefix("V#")?)
}

/// Ends the value in a range sort key. It sorts below every other character, so a value sorts
/// before its extensions; indexed text may not contain it.
pub const END: char = '\0';

fn range_partition(key: &str, tag: char) -> String {
    format!("R{SEP}{key}{SEP}{tag}")
}

/// Type tag and order-preserving text of `value`: byte-wise order of the text is value order.
/// `None` for a bool, a list or a map, which have no range index.
fn ordered(value: &Value) -> Option<(char, String)> {
    // A number as the nearest float, then how far the exact value is from it: rounding never
    // reverses order, and an i64 is at most 512 from its float, so the pair orders exactly.
    let number = |rounded: f64, off: i16| {
        format!(
            "{:016x}{:04x}",
            float_bits(rounded),
            (off as u16) ^ (1 << 15)
        )
    };
    match value {
        Value::Int(i) => {
            let rounded = *i as f64;
            let off = (*i as i128 - rounded as i128) as i16;
            Some(('N', number(rounded, off)))
        }
        Value::Float(f) => Some(('N', number(f.get(), 0))),
        Value::Str(s) => Some(('S', s.clone())),
        Value::Bool(_) | Value::List(_) | Value::Map(_) => None,
    }
}

/// The bits of `f` in an order that is its numeric order, for a float that is not -0.0.
fn float_bits(f: f64) -> u64 {
    // Negative floats' bits run against their order, so flip them all; for the others the
    // sign bit alone, which maps two's complement order onto unsigned order.
    let bits = f.to_bits();
    if bits >> 63 == 1 {
        !bits
    } else {
        bits ^ (1 << 63)
    }
}

/// The value index keys an earlier encoding gave `vertex` for `key = value`, with integers and
/// floats apart (tags `I` and `F`), so [`crate::logic::reindex_vertex`] can delete them.
// shortcut: kept for tables written before 2026-12-08; delete once none is left.
pub fn earlier_index_keys(key: &PropertyKey, value: &Value, vertex: &VertexId) -> Vec<Key> {
    let (tag, equal, ranged) = match value {
        Value::Int(i) => (
            'I',
            i.to_string(),
            format!("{:016x}", (*i as u64) ^ (1 << 63)),
        ),
        Value::Float(f) => (
            'F',
            format!("{:e}", f.get()),
            format!("{:016x}", float_bits(f.get())),
        ),
        _ => return Vec::new(),
    };
    let k = key.as_str();
    vec![
        Key {
            pk: format!("P{SEP}{k}{SEP}{tag}{SEP}{equal}"),
            sk: partition(vertex),
        },
        Key {
            pk: format!("R{SEP}{k}{SEP}{tag}"),
            sk: format!("{ranged}{END}{}", escape(vertex.as_str())),
        },
    ]
}

/// The item that makes `vertex` findable by a range over `key`; `None` for a bool, list or map.
/// A text value must not contain [`END`].
pub fn range_key(
    key: &PropertyKey,
    value: &Value,
    vertex: &VertexId,
    shards: Shards,
) -> Option<Key> {
    let (tag, text) = ordered(value)?;
    Some(Key {
        pk: range_partition(&sharded(key, shard_of(vertex, shards), shards), tag),
        sk: format!("{text}{END}{}", escape(vertex.as_str())),
    })
}

/// The items of partition `pk` whose sort key lies between `from` and `to`, both inclusive;
/// a missing bound is open.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyRange {
    pub pk: String,
    pub from: Option<String>,
    pub to: Option<String>,
}

impl KeyRange {
    /// True when `from` is above `to`, which DynamoDB refuses rather than answering with nothing.
    pub fn is_empty(&self) -> bool {
        matches!((&self.from, &self.to), (Some(from), Some(to)) if from > to)
    }
}

/// The range index items of `key` whose value satisfies `predicate`, one range per shard. `None` if the range
/// index cannot answer it: `Neq`, a bool, list or map, a number with a string, or text containing [`END`].
pub fn range_of(key: &PropertyKey, predicate: &Predicate, shards: Shards) -> Option<Vec<KeyRange>> {
    // Every item of value v sorts strictly between "v\0" and "v\u{1}": its id is non-empty
    // and its value has no NUL, so neither bound is ever an item.
    let bound = |value: &Value, above: bool| {
        let (tag, text) = ordered(value)?;
        if text.contains(END) {
            return None;
        }
        Some((tag, format!("{text}{}", if above { '\u{1}' } else { END })))
    };
    let below = |value| bound(value, false);
    let above = |value| bound(value, true);
    let (tag, from, to) = match predicate {
        Predicate::Eq(v) => {
            let (tag, from) = below(v)?;
            (tag, Some(from), Some(above(v)?.1))
        }
        Predicate::Gt(v) => above(v).map(|(tag, from)| (tag, Some(from), None))?,
        Predicate::Gte(v) => below(v).map(|(tag, from)| (tag, Some(from), None))?,
        Predicate::Lt(v) => below(v).map(|(tag, to)| (tag, None, Some(to)))?,
        Predicate::Lte(v) => above(v).map(|(tag, to)| (tag, None, Some(to)))?,
        Predicate::Between(lo, hi) => {
            let ((tag, from), (hi_tag, to)) = (below(lo)?, below(hi)?);
            if tag != hi_tag {
                return None;
            }
            (tag, Some(from), Some(to))
        }
        Predicate::Neq(_) => return None,
    };
    let range = |shard| KeyRange {
        pk: range_partition(&sharded(key, shard, shards), tag),
        from: from.clone(),
        to: to.clone(),
    };
    Some((0..shards.get()).map(range).collect())
}

/// The vertex a range item points at; `None` if the key is not a range key.
pub fn vertex_from_range_key(key: &Key) -> Option<VertexId> {
    key.pk.strip_prefix("R#")?;
    id_of(key.sk.split_once(END)?.1)
}

fn tag(direction: Direction) -> char {
    match direction {
        Direction::Out => 'O',
        Direction::In => 'I',
    }
}

fn partition(vertex: &VertexId) -> String {
    format!("V{SEP}{}", escape(vertex.as_str()))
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
            escape(other.as_str())
        ),
    }
}

/// The key of `vertex`'s membership item in `tree`: in its own partition, beside its edges.
pub fn membership_key(tree: &TreeName, vertex: &VertexId) -> Key {
    Key {
        pk: partition(vertex),
        sk: format!("T{SEP}{}", tree.as_str()),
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

/// Partition and sort-key prefix matching `vertex`'s edges in `direction` whose label starts
/// with `prefix`: as labels hold no separator, exactly those, `prefix` itself included.
pub fn edge_label_prefix(direction: Direction, vertex: &VertexId, prefix: &Label) -> Key {
    Key {
        pk: partition(vertex),
        sk: format!("{}{SEP}{}", tag(direction), prefix.as_str()),
    }
}

/// Which of an edge's two items `key` names, if it names one: the in-edge item's sort key is
/// tagged `I`.
pub fn edge_item_direction(key: &Key) -> Direction {
    match key.sk.starts_with(&format!("{}{SEP}", tag(Direction::In))) {
        true => Direction::In,
        false => Direction::Out,
    }
}

/// The edge an item key stands for; `None` if the key is not an edge key of `direction`.
pub fn edge_from_key(direction: Direction, key: &Key) -> Option<Edge> {
    let own = id_of(key.pk.strip_prefix("V#")?)?;
    let mut parts = key.sk.split(SEP);
    if parts.next()? != tag(direction).to_string() {
        return None;
    }
    let label = Label::parse(parts.next()?).ok()?;
    let other = id_of(parts.next()?)?;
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

/// One of the three indexes over the vertices of the path-indexed tree, or the out-edges of
/// declared labels in the `labels` index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TreeIndex {
    /// By subtree partition, then path.
    Subtree,
    /// By label partition, then path.
    Labels,
    /// By parent, then label and id.
    Children,
    /// Edge items in the `labels` index: by edge partition, then their source's path.
    Edges,
}

/// Every vertex of `index` in `partition` whose sort key starts with `prefix` (all of the
/// partition for an empty one).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct IndexQuery {
    pub index: TreeIndex,
    pub partition: String,
    pub prefix: String,
}

/// A vertex as an index holds it: its membership item's key, its label, properties and path, not
/// yet validated; or an edge item, with no label (its label is in its key) and its source's
/// path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexItem {
    pub key: Key,
    pub label: Option<String>,
    pub properties: BTreeMap<String, Value>,
    pub path: TreePath,
}

/// The longest sort key DynamoDB takes, in bytes: the limit of a path.
pub const MAX_PATH: usize = 1024;

/// A ULID: a 48-bit time in milliseconds and 80 random bits, made by storage, never by logic:
/// a vertex's creation stamp (paths written before ordinal components hold them too).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ulid(u128);

impl Ulid {
    /// The ULID of the time `millis` (its low 48 bits) and `random` (its low 80 bits).
    pub fn new(millis: u64, random: u128) -> Self {
        let (time, rest) = (
            u128::from(millis) & ((1 << 48) - 1),
            random & ((1 << 80) - 1),
        );
        Self(time << 80 | rest)
    }
}

/// Crockford's base 32, lower case: 26 characters, all within a path's digits.
impl std::fmt::Display for Ulid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        const DIGITS: &[u8; 32] = b"0123456789abcdefghjkmnpqrstvwxyz";
        (0..26).rev().try_for_each(|i| {
            let digit = DIGITS[(self.0 >> (5 * i)) as usize & 31];
            write!(f, "{}", digit as char)
        })
    }
}

/// A vertex's path below its root in the path-indexed tree: one component per level, never
/// empty (a root has no path). Built by extending a parent's path, or parsed from storage.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TreePath(String);

impl TreePath {
    /// The path of a child under a parent at `above`, or under a root, by the child's
    /// `ordinal` among its parent's children: its base-36 digits led by their count.
    pub fn below(above: Option<&TreePath>, ordinal: u64) -> Self {
        let mut digits = Vec::new();
        let mut n = ordinal;
        loop {
            digits.push(std::char::from_digit((n % 36) as u32, 36).expect("below 36"));
            n /= 36;
            if n == 0 {
                break;
            }
        }
        let count = std::char::from_digit(digits.len() as u32, 36).expect("at most 13 digits");
        let component: String = std::iter::once(count)
            .chain(digits.into_iter().rev())
            .collect();
        Self(format!("{}{component}", above.map_or("", TreePath::as_str)))
    }

    /// A stored path; `None` if the text is empty or no sequence of components.
    pub fn parse(text: &str) -> Option<Self> {
        let mut rest = text;
        while !rest.is_empty() {
            let count = rest.chars().next()?.to_digit(36)? as usize;
            let digits = rest.get(1..1 + count)?;
            let digit = |b: u8| b.is_ascii_digit() || b.is_ascii_lowercase();
            if count == 0 || !digits.bytes().all(digit) {
                return None;
            }
            rest = &rest[1 + count..];
        }
        (!text.is_empty()).then(|| Self(text.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The path of the same last component under `above`: where a child keeps its place
    /// among its siblings when its parent moves.
    pub fn moved_below(&self, above: &TreePath) -> Self {
        let mut last = 0;
        let mut at = 0;
        while at < self.0.len() {
            last = at;
            let count = (self.0.as_bytes()[at] as char).to_digit(36).unwrap_or(0) as usize;
            at += 1 + count;
        }
        Self(format!("{}{}", above.as_str(), &self.0[last..]))
    }
}

// A tree name holds no separator and the vertex id is escaped, so the pair is recoverable.
fn tree_partition(kind: char, tree: &TreeName, vertex: &VertexId) -> String {
    format!(
        "{kind}{SEP}{}{SEP}{}",
        tree.as_str(),
        escape(vertex.as_str())
    )
}

/// The partition of the subtree index of `tree` that `head` heads: a vertex at the partition
/// depth below its root with everything under it, or a vertex above that depth alone.
pub fn subtree_partition(tree: &TreeName, head: &VertexId) -> String {
    tree_partition('S', tree, head)
}

/// The partition of the label index: the subtree partition's vertices of one label.
pub fn label_partition(tree: &TreeName, head: &VertexId, label: &Label) -> String {
    format!("{}{SEP}{}", tree_partition('L', tree, head), label.as_str())
}

/// The partition of the label index holding the out-edges of `label` from the vertices of the
/// subtree partition `head` heads. Its `E` cannot meet a vertex's `L` partition.
pub fn edge_partition(tree: &TreeName, head: &VertexId, label: &Label) -> String {
    format!("{}{SEP}{}", tree_partition('E', tree, head), label.as_str())
}

/// The labels-index partition of `label`'s out-edges from a vertex in the subtree partition
/// `subtree`: its tree and head, as [`edge_partition`]. `None` if it is not a subtree one.
pub fn edge_partition_of(subtree: &str, label: &Label) -> Option<String> {
    let rest = subtree.strip_prefix("S#")?;
    Some(format!("E{SEP}{rest}{SEP}{}", label.as_str()))
}

/// The partition of the children index of `tree` holding `parent`'s children.
pub fn children_partition(tree: &TreeName, parent: &VertexId) -> String {
    tree_partition('K', tree, parent)
}

/// A child's sort key in the children index; the trailing separator of a label prefix stops
/// label `site` from matching `sitex`.
pub fn children_sort(label: &Label, child: &VertexId) -> String {
    format!("{}{SEP}{}", label.as_str(), escape(child.as_str()))
}

/// The sort-key prefix of a parent's children of one vertex label, or of all (empty).
pub fn children_prefix(label: Option<&Label>) -> String {
    label.map_or_else(String::new, |l| format!("{}{SEP}", l.as_str()))
}

/// The vertex a membership key belongs to; `None` if the key is not a membership key.
pub fn vertex_from_membership_key(key: &Key) -> Option<VertexId> {
    TreeName::parse(key.sk.strip_prefix("T#")?).ok()?;
    id_of(key.pk.strip_prefix("V#")?)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Given "age" spread over 4 shards, where alice hashes to shard 3
    /// When her index items and the lookups of 42 are keyed
    /// Then the shard and count follow the key, and a lookup covers every shard
    #[test]
    fn a_sharded_index_names_the_shard_and_count_after_the_key() {
        let (alice, four) = (VertexId::parse("alice").unwrap(), Shards::parse(4).unwrap());
        let item = index_key(&age(), &Value::Int(42), &alice, four).unwrap();
        assert_eq!(item, key("P#age#3/4#N#42", "V#alice"));
        assert_eq!(vertex_from_index_key(&item), Some(alice.clone()));
        let range = range_key(&age(), &Value::Int(42), &alice, four).unwrap();
        assert_eq!(range.pk, "R#age#3/4#N");
        assert_eq!(vertex_from_range_key(&range), Some(alice));
        let prefixes = index_prefix(&age(), &Value::Int(42), four).unwrap();
        let pks: Vec<_> = prefixes.iter().map(|p| p.pk.as_str()).collect();
        assert_eq!(
            pks,
            [
                "P#age#0/4#N#42",
                "P#age#1/4#N#42",
                "P#age#2/4#N#42",
                "P#age#3/4#N#42"
            ]
        );
        let ranges = range_of(&age(), &Predicate::Eq(Value::Int(42)), four).unwrap();
        let pks: Vec<_> = ranges.iter().map(|r| r.pk.as_str()).collect();
        assert_eq!(
            pks,
            ["R#age#0/4#N", "R#age#1/4#N", "R#age#2/4#N", "R#age#3/4#N"]
        );
        assert!(in_range(&ranges[3], &range));
    }

    /// Given the published FNV-1a 64 test vectors ("" and "a"; "foobar" is 0x85944171f73967e8)
    /// When ids are spread over shards
    /// Then each lands on its hash modulo the count, and one shard holds everything
    #[test]
    fn a_vertex_lands_on_its_fnv_hash_modulo_the_shards() {
        let shards = |n| Shards::parse(n).unwrap();
        let v = |id| VertexId::parse(id).unwrap();
        assert_eq!(
            shard_of(&v("a"), shards(u16::MAX)),
            (0xaf63_dc4c_8601_ec8c_u64 % 65535) as u16
        );
        assert_eq!(
            shard_of(&v("foobar"), shards(1000)),
            (0x8594_4171_f739_67e8_u64 % 1000) as u16
        );
        assert_eq!(shard_of(&v("alice"), shards(4)), 3);
        assert_eq!(shard_of(&v("bob"), shards(4)), 0);
        assert_eq!(shard_of(&v("carol"), shards(4)), 2);
        assert_eq!(shard_of(&v("alice"), Shards::ONE), 0);
        assert_eq!(Shards::parse(0), Err(crate::domain::ParseError::NoShards));
    }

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

    /// Given labels sharing the text `has_` in different places, when the label prefix `has_`
    /// is built, then it matches exactly the labels starting with `has_`, `has_` itself included.
    #[test]
    fn a_label_prefix_matches_exactly_the_labels_starting_with_it() {
        let alice = VertexId::parse("alice").unwrap();
        let has = Label::parse("has_").unwrap();
        let prefix = edge_label_prefix(Direction::Out, &alice, &has);
        assert_eq!(prefix, key("V#alice", "O#has_"));
        let matches = |label: &str| {
            let item = edge_key(Direction::Out, &edge("alice", label, "bob"));
            item.pk == prefix.pk && item.sk.starts_with(&prefix.sk)
        };
        for label in ["has_", "has_site", "has__x"] {
            assert!(matches(label), "{label}");
        }
        for label in ["has", "hasx", "ha", "xhas_", "Has_"] {
            assert!(!matches(label), "{label}");
        }
        let incoming = edge_key(Direction::In, &edge("bob", "has_site", "alice"));
        assert!(!incoming.sk.starts_with(&prefix.sk));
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

    /// Given alice in tree org, then her membership item is in her partition, apart from her
    /// vertex item, and matches no edge prefix.
    #[test]
    fn the_membership_item_shares_the_vertex_partition_but_matches_no_edge_prefix() {
        let alice = VertexId::parse("alice").unwrap();
        let member = membership_key(&TreeName::parse("org").unwrap(), &alice);
        assert_eq!(member, key("V#alice", "T#org"));
        for direction in [Direction::Out, Direction::In] {
            assert!(
                !member
                    .sk
                    .starts_with(&edge_prefix(direction, &alice, None).sk)
            );
        }
    }

    /// Given membership keys, then each names its vertex, unescaped; a vertex key, an edge key
    /// and a membership key with no tree name none.
    #[test]
    fn a_membership_key_names_its_vertex() {
        let org = TreeName::parse("org").unwrap();
        for id in ["alice", "a#b", "%23"] {
            let id = VertexId::parse(id).unwrap();
            assert_eq!(
                vertex_from_membership_key(&membership_key(&org, &id)),
                Some(id)
            );
        }
        for (pk, sk) in [
            ("V#alice", "V"),
            ("V#alice", "O#knows#bob"),
            ("V#alice", "T#"),
        ] {
            assert_eq!(vertex_from_membership_key(&key(pk, sk)), None);
        }
    }

    fn age() -> PropertyKey {
        PropertyKey::parse("age").unwrap()
    }

    #[test]
    fn an_index_item_is_keyed_by_property_and_value_then_vertex() {
        let alice = VertexId::parse("alice").unwrap();
        let item = index_key(&age(), &Value::Int(42), &alice, Shards::ONE).unwrap();
        assert_eq!(item, key("P#age#N#42", "V#alice"));
        let prefix = index_prefix(&age(), &Value::Int(42), Shards::ONE)
            .unwrap()
            .remove(0);
        assert_eq!(prefix.pk, item.pk);
        assert!(item.sk.starts_with(&prefix.sk));
        assert!(!prefix.sk.is_empty());
        assert_eq!(vertex_from_index_key(&item), Some(alice));
    }

    #[test]
    fn values_of_different_types_or_keys_have_different_index_partitions() {
        let name = PropertyKey::parse("name").unwrap();
        let partitions = [
            index_prefix(&age(), &Value::Int(42), Shards::ONE)
                .unwrap()
                .remove(0)
                .pk,
            index_prefix(&age(), &Value::Str("42".into()), Shards::ONE)
                .unwrap()
                .remove(0)
                .pk,
            index_prefix(&age(), &Value::Int(-42), Shards::ONE)
                .unwrap()
                .remove(0)
                .pk,
            index_prefix(&age(), &Value::Bool(true), Shards::ONE)
                .unwrap()
                .remove(0)
                .pk,
            index_prefix(&age(), &Value::Str("true".into()), Shards::ONE)
                .unwrap()
                .remove(0)
                .pk,
            index_prefix(&name, &Value::Int(42), Shards::ONE)
                .unwrap()
                .remove(0)
                .pk,
            index_prefix(&name, &Value::Str("a#b".into()), Shards::ONE)
                .unwrap()
                .remove(0)
                .pk,
            index_prefix(&name, &Value::Str("a".into()), Shards::ONE)
                .unwrap()
                .remove(0)
                .pk,
        ];
        let distinct: std::collections::BTreeSet<_> = partitions.iter().collect();
        assert_eq!(distinct.len(), partitions.len());
    }

    #[test]
    fn a_key_that_is_not_an_index_key_points_at_no_vertex() {
        assert_eq!(vertex_from_index_key(&key("V#alice", "V#bob")), None);
        assert_eq!(
            vertex_from_index_key(&key("P#age#N#42", "O#knows#bob")),
            None
        );
        assert_eq!(vertex_from_index_key(&key("P#age#N#42", "V#")), None);
    }

    /// Range items sorted by sort key, decoded back to their vertex ids.
    fn ids_in_sort_key_order(items: &[(Value, &str)]) -> Vec<String> {
        let mut keys: Vec<Key> = items
            .iter()
            .map(|(value, id)| {
                range_key(&age(), value, &VertexId::parse(id).unwrap(), Shards::ONE).unwrap()
            })
            .collect();
        keys.sort_by(|a, b| a.sk.cmp(&b.sk));
        keys.iter()
            .map(|k| vertex_from_range_key(k).unwrap().as_str().to_owned())
            .collect()
    }

    /// Given integers in scrambled order, each on a vertex named after its rank,
    /// when their range items are sorted by sort key, then the vertices come in value order.
    #[test]
    fn integer_range_keys_sort_numerically() {
        let items = [
            (Value::Int(256), "r7"),
            (Value::Int(i64::MIN), "r0"),
            (Value::Int(0), "r4"),
            (Value::Int(i64::MAX), "r8"),
            (Value::Int(-1), "r3"),
            (Value::Int(255), "r6"),
            (Value::Int(-256), "r2"),
            (Value::Int(1), "r5"),
            (Value::Int(i64::MIN + 1), "r1"),
        ];
        assert_eq!(
            ids_in_sort_key_order(&items),
            ["r0", "r1", "r2", "r3", "r4", "r5", "r6", "r7", "r8"]
        );
    }

    /// Given strings that are prefixes of one another or contain `#`, on vertices whose ids
    /// share prefixes and run against value order, when sorted by sort key,
    /// then they come in byte-wise value order: "" < "a" < "a\u{1}" < "a#" < "a#b" < "ab" < "b" < "é".
    #[test]
    fn string_range_keys_sort_byte_wise() {
        let s = |x: &str| Value::Str(x.into());
        let items = [
            (s("ab"), "v2"),
            (s("a#"), "v4"),
            (s("é"), "v"),
            (s("a"), "v6"),
            (s("a#b"), "v3"),
            (s("b"), "v1"),
            (s(""), "v7"),
            (s("a\u{1}"), "v5"),
        ];
        assert_eq!(
            ids_in_sort_key_order(&items),
            ["v7", "v6", "v5", "v4", "v3", "v2", "v1", "v"]
        );
    }

    #[test]
    fn a_range_item_is_keyed_by_property_and_type_then_value_and_vertex() {
        let alice = VertexId::parse("alice").unwrap();
        assert_eq!(
            range_key(&age(), &Value::Int(-1), &alice, Shards::ONE),
            Some(key("R#age#N", "400fffffffffffff8000\0alice"))
        );
        assert_eq!(
            range_key(&age(), &Value::Str("a#".into()), &alice, Shards::ONE),
            Some(key("R#age#S", "a#\0alice"))
        );
        assert_eq!(
            range_key(&age(), &Value::Bool(true), &alice, Shards::ONE),
            None
        );
    }

    #[test]
    fn a_key_that_is_not_a_range_key_points_at_no_vertex() {
        assert_eq!(vertex_from_range_key(&key("P#age#N#42", "V#bob")), None);
        assert_eq!(vertex_from_range_key(&key("R#age#S", "bob")), None);
        assert_eq!(vertex_from_range_key(&key("R#age#S", "x\0")), None);
    }

    fn in_range(range: &KeyRange, item: &Key) -> bool {
        item.pk == range.pk
            && range.from.as_ref().is_none_or(|from| item.sk >= *from)
            && range.to.as_ref().is_none_or(|to| item.sk <= *to)
    }

    /// Every comparison predicate, bounded by each value and each pair of values.
    fn predicates(values: &[Value]) -> Vec<Predicate> {
        let mut all = Vec::new();
        for b in values {
            all.extend([
                Predicate::Eq(b.clone()),
                Predicate::Gt(b.clone()),
                Predicate::Gte(b.clone()),
                Predicate::Lt(b.clone()),
                Predicate::Lte(b.clone()),
            ]);
            all.extend(
                values
                    .iter()
                    .map(|hi| Predicate::Between(b.clone(), hi.clone())),
            );
        }
        all
    }

    /// Given items for every value, on vertices whose ids share prefixes, when each predicate
    /// is turned into a key range, then the range holds exactly the items whose value
    /// satisfies the predicate: bounds are exact, also for neighbours and prefixes.
    fn assert_ranges_are_exact(values: &[Value]) {
        let ids = ["v", "v1", "vv"].map(|id| VertexId::parse(id).unwrap());
        let items: Vec<(&Value, Key)> = values
            .iter()
            .flat_map(|value| {
                ids.iter()
                    .map(move |id| (value, range_key(&age(), value, id, Shards::ONE).unwrap()))
            })
            .collect();
        for predicate in predicates(values) {
            let range = range_of(&age(), &predicate, Shards::ONE).unwrap().remove(0);
            for (value, item) in &items {
                assert_eq!(
                    in_range(&range, item),
                    predicate.test(value),
                    "{predicate:?} on {item:?}"
                );
            }
        }
    }

    #[test]
    fn integer_ranges_hold_exactly_the_matching_items() {
        let values = [
            i64::MIN,
            i64::MIN + 1,
            -31,
            -30,
            -29,
            -1,
            0,
            1,
            29,
            30,
            31,
            i64::MAX - 1,
            i64::MAX,
        ];
        assert_ranges_are_exact(&values.map(Value::Int));
    }

    #[test]
    fn string_ranges_hold_exactly_the_matching_items() {
        let values = ["", "a", "a\u{1}", "a\u{1}b", "a#", "a#b", "ab", "b", "é"];
        assert_ranges_are_exact(&values.map(|s| Value::Str(s.into())));
    }

    /// Given ranges on ints and text, then they live in the partition of their type,
    /// and bounds are open where the predicate has none.
    #[test]
    fn a_range_is_in_the_partition_of_its_type() {
        let open_above = range_of(&age(), &Predicate::Gte(Value::Int(-1)), Shards::ONE)
            .unwrap()
            .remove(0);
        let expected = KeyRange {
            pk: "R#age#N".into(),
            from: Some("400fffffffffffff8000\0".into()),
            to: None,
        };
        assert_eq!(open_above, expected);
        let open_below = range_of(
            &age(),
            &Predicate::Lte(Value::Str("a#".into())),
            Shards::ONE,
        )
        .unwrap()
        .remove(0);
        let expected = KeyRange {
            pk: "R#age#S".into(),
            from: None,
            to: Some("a#\u{1}".into()),
        };
        assert_eq!(open_below, expected);
    }

    /// Neq, bools, a number with a string and text containing the terminator have no range.
    #[test]
    fn a_predicate_the_range_index_cannot_answer_has_no_range() {
        let int = Value::Int;
        let s = |x: &str| Value::Str(x.into());
        for predicate in [
            Predicate::Neq(int(1)),
            Predicate::Eq(Value::Bool(true)),
            Predicate::Gt(Value::Bool(false)),
            Predicate::Between(int(1), s("z")),
            Predicate::Lt(s("a\0b")),
            Predicate::Between(s("a"), s("b\0")),
        ] {
            assert_eq!(
                range_of(&age(), &predicate, Shards::ONE),
                None,
                "{predicate:?}"
            );
        }
    }

    /// Given between(31, 30), then the range is empty, so no query is made for it;
    /// between(30, 30) is not, though it matches nothing.
    #[test]
    fn a_between_with_its_bounds_reversed_is_empty() {
        let between = |lo, hi| {
            range_of(
                &age(),
                &Predicate::Between(Value::Int(lo), Value::Int(hi)),
                Shards::ONE,
            )
        };
        assert!(between(31, 30).unwrap()[0].is_empty());
        assert!(!between(30, 30).unwrap()[0].is_empty());
        assert!(!between(30, 31).unwrap()[0].is_empty());
    }

    fn tree() -> TreeName {
        TreeName::parse("org").unwrap()
    }

    /// A child's path by a ULID component, as written before ordinal components.
    fn below_ulid(above: Option<&TreePath>, ulid: Ulid) -> TreePath {
        let above = above.map_or("", TreePath::as_str);
        TreePath::parse(&format!("{above}q{ulid}")).unwrap()
    }

    /// Given a stored path of two ordinal components of an earlier layout, `13` and `214`
    /// Then it parses, and so does a child's path below it by a ULID; only a non-empty sequence
    /// of components parses as a path.
    #[test]
    fn a_tree_path_extends_its_parents_and_parses_only_whole_components() {
        let old = TreePath::parse("13214").unwrap();
        let below = below_ulid(Some(&old), Ulid::new(0, 40));
        assert_eq!(below.as_str(), "13214q00000000000000000000000018");
        assert_eq!(TreePath::parse(below.as_str()), Some(below));
        // Empty, a count without its digits, a count of none, a digit that is none.
        for broken in ["", "2a", "0", "1A", "1321", "q0000"] {
            assert_eq!(TreePath::parse(broken), None, "{broken}");
        }
    }

    /// Given ULIDs at the ends of their time and random parts
    /// Then each reads as 26 lower-case Crockford digits, time first, the excess bits dropped.
    #[test]
    fn a_ulid_reads_as_26_crockford_digits() {
        let text = |millis, random| Ulid::new(millis, random).to_string();
        assert_eq!(text(1_469_918_176_385, 0), "01aryz6s410000000000000000");
        assert_eq!(text(0, u128::MAX), "0000000000zzzzzzzzzzzzzzzz");
        assert_eq!(text(u64::MAX, 0), "7zzzzzzzzz0000000000000000");
        assert_eq!(text(0, 31 * 32 + 1), "000000000000000000000000z1");
    }

    /// Given a parent at an ordinal path of an earlier layout and a ULID
    /// Then the child's path extends the parent's by 27 bytes, parses, and its component is no
    /// prefix of an ordinal one nor one of those of it.
    #[test]
    fn a_ulid_component_extends_a_path_beside_ordinal_ones() {
        let parent = TreePath::parse("1010").unwrap();
        let ulid = Ulid::new(1_469_918_176_385, 1);
        let child = below_ulid(Some(&parent), ulid);
        assert_eq!(child.as_str(), "1010q01aryz6s410000000000000001");
        assert_eq!(TreePath::parse(child.as_str()), Some(child.clone()));
        assert_eq!(below_ulid(None, ulid).as_str().len(), 27);
        let new = &child.as_str()[4..];
        for old in ["10", "1z", "210", "d3w5e11264sgsf"] {
            assert!(!new.starts_with(old) && !old.starts_with(new), "{old}");
        }
    }

    /// Given ordinals at the edges of each digit count, and the largest
    /// Then each component is its base-36 digits led by their count, and extends a ULID path.
    #[test]
    fn an_ordinal_component_is_its_digits_led_by_their_count() {
        let component = |n| TreePath::below(None, n).as_str().to_owned();
        let cases = [
            (0, "10"),
            (35, "1z"),
            (36, "210"),
            (1295, "2zz"),
            (1296, "3100"),
        ];
        for (n, text) in cases {
            assert_eq!(component(n), text, "{n}");
        }
        assert_eq!(component(1_679_615), "4zzzz");
        assert_eq!(component(u64::MAX), "d3w5e11264sgsf");
        let ulid = below_ulid(None, Ulid::new(1_469_918_176_385, 1));
        let mixed = TreePath::below(Some(&ulid), 36);
        assert_eq!(mixed.as_str(), "q01aryz6s410000000000000001210");
        assert_eq!(TreePath::parse(mixed.as_str()), Some(mixed));
    }

    /// Given paths whose last component is 1, 36 or a ULID
    /// When each moves below 15
    /// Then it keeps its last component (11, 210, the ULID) after 15.
    #[test]
    fn a_moved_path_keeps_its_last_component() {
        let path = |p: &str| TreePath::parse(p).unwrap();
        let ulid = below_ulid(Some(&path("12")), Ulid::new(1_469_918_176_385, 1));
        for (moved, last) in [
            (path("1311"), "11"),
            (path("13210"), "210"),
            (ulid, "q01aryz6s410000000000000001"),
        ] {
            assert_eq!(moved.moved_below(&path("15")).as_str(), format!("15{last}"));
        }
    }

    /// Given two heads, one with a separator in its id
    /// Then each has its own subtree partition and one per label, named by the tree.
    #[test]
    fn tree_index_partitions_are_keyed_by_their_tree_and_head() {
        let v = |id| VertexId::parse(id).unwrap();
        let (a, b) = (v("acme"), v("HN0#root"));
        let (tree, label) = (
            TreeName::parse("loc").unwrap(),
            Label::parse("site").unwrap(),
        );
        assert_eq!(subtree_partition(&tree, &a), "S#loc#acme");
        assert_eq!(subtree_partition(&tree, &b), "S#loc#HN0%23root");
        assert_eq!(label_partition(&tree, &a, &label), "L#loc#acme#site");
        assert_eq!(children_partition(&tree, &b), "K#loc#HN0%23root");
        assert_eq!(children_sort(&label, &b), "site#HN0%23root");
        assert_eq!(edge_partition(&tree, &b, &label), "E#loc#HN0%23root#site");
        let subtree = subtree_partition(&tree, &b);
        assert_eq!(
            edge_partition_of(&subtree, &label),
            Some(edge_partition(&tree, &b, &label))
        );
        assert_eq!(edge_partition_of("L#loc#acme#site", &label), None);
    }

    /// Given a tree `a` with head `b#c` and a tree `a#b` with head `c` (refused, as a tree
    /// name holds no separator)
    /// Then no two (tree, head) pairs share a partition, as the head's separator is escaped.
    #[test]
    fn tree_index_partitions_of_different_trees_and_heads_differ() {
        let (t, v) = (
            |s| TreeName::parse(s).unwrap(),
            |s| VertexId::parse(s).unwrap(),
        );
        assert!(TreeName::parse("a#b").is_err());
        let pairs = [
            (t("a"), v("b#c")),
            (t("a"), v("b")),
            (t("ab"), v("c")),
            (t("a"), v("bc")),
        ];
        let label = Label::parse("x").unwrap();
        let mut keys: Vec<String> = (pairs.iter())
            .flat_map(|(tree, head)| {
                [
                    subtree_partition(tree, head),
                    label_partition(tree, head, &label),
                    edge_partition(tree, head, &label),
                    children_partition(tree, head),
                ]
            })
            .collect();
        keys.sort();
        keys.dedup();
        assert_eq!(keys.len(), 4 * pairs.len());
    }

    /// Vertex ids built to break a key: the escape character and escapes, NUL, `|`, ids that
    /// are prefixes of one another or look like other keys, and a long one.
    fn hostile_ids() -> Vec<VertexId> {
        let mut ids: Vec<String> = [
            "%",
            "%%",
            "%25",
            "%23",
            "a%",
            "a",
            "ab",
            "a%b",
            "\0",
            "a\0b",
            "\u{1}",
            "|",
            "a|b",
            "V",
            "O",
            "P",
            "R",
            "T",
            "V%23a",
            "é",
            "#",
            "##",
            "a#",
            "#a",
            "a#b",
            "a#%",
            "%23#",
            "O#x#y",
            "V#a",
            "I#knows#a",
            "site#001#a",
        ]
        .map(String::from)
        .into();
        ids.push("x%".repeat(700));
        ids.push("#".repeat(1000));
        ids.iter().map(|id| VertexId::parse(id).unwrap()).collect()
    }

    /// Given ids with and without `%` and `#`, then escaping maps `%` to `%25` and `#` to `%23`,
    /// leaves other ids as they are, and unescaping gives each id back.
    #[test]
    fn escaping_an_id_changes_only_the_escape_and_separator_characters() {
        for (id, escaped) in [
            ("alice", "alice"),
            ("a|b\0", "a|b\0"),
            ("a%b", "a%25b"),
            ("a#b", "a%23b"),
            ("%23", "%2523"),
            ("#%#", "%23%25%23"),
        ] {
            assert_eq!(escape(id), escaped);
            assert_eq!(unescape(escaped).as_deref(), Some(id));
        }
    }

    /// Given hostile ids, then their escapes are pairwise different, hold no separator, and
    /// unescape to the id; text no id escapes to does not unescape.
    #[test]
    fn escaping_is_injective_and_reversible() {
        let ids = hostile_ids();
        let escaped: std::collections::BTreeSet<String> =
            ids.iter().map(|id| escape(id.as_str())).collect();
        assert_eq!(escaped.len(), ids.len());
        for id in &ids {
            let text = escape(id.as_str());
            assert!(!text.contains(SEP), "{id:?}");
            assert_eq!(unescape(&text).as_deref(), Some(id.as_str()));
        }
        for text in ["%", "%2", "%24", "a%2", "%%25", "a#b", "#"] {
            assert_eq!(unescape(text), None, "{text}");
        }
    }

    /// Given every pair of hostile ids, when each key kind is built from them, then its decoder
    /// gives back exactly the ids, and the ancestor list of all of them splits back into them.
    #[test]
    fn every_key_kind_decodes_hostile_ids_exactly() {
        let ids = hostile_ids();
        let knows = Label::parse("knows").unwrap();
        for a in &ids {
            for b in &ids {
                let e = Edge {
                    source: a.clone(),
                    label: knows.clone(),
                    target: b.clone(),
                };
                for direction in [Direction::Out, Direction::In] {
                    let item = edge_key(direction, &e);
                    assert_eq!(edge_from_key(direction, &item), Some(e.clone()));
                }
            }
            let member = membership_key(&tree(), a);
            assert_eq!(vertex_from_membership_key(&member).as_ref(), Some(a));
            for value in [Value::Int(-1), Value::Str("a#b".into())] {
                let index = index_key(&age(), &value, a, Shards::ONE).unwrap();
                assert_eq!(vertex_from_index_key(&index).as_ref(), Some(a));
                let range = range_key(&age(), &value, a, Shards::ONE).unwrap();
                assert_eq!(vertex_from_range_key(&range).as_ref(), Some(a));
            }
        }
        let list: Vec<String> = ids.iter().map(|id| id.as_str().to_owned()).collect();
        assert_eq!(
            ancestors_from_list(&ancestor_list(&list)),
            Some(list.clone())
        );
        assert_eq!(ancestor_list(&["a".into(), "b".into()]), "a#b");
        assert_eq!(
            ancestors_from_list("a%23#b"),
            Some(vec!["a#".into(), "b".into()])
        );
    }

    /// Given hostile ids, then no two share a vertex partition or membership key, and no vertex
    /// or membership item, whatever its id looks like, decodes as an edge or matches an edge
    /// prefix.
    #[test]
    fn hostile_ids_keep_their_partitions_apart() {
        let ids = hostile_ids();
        let vertices: std::collections::BTreeSet<String> =
            ids.iter().map(|id| vertex_key(id).pk).collect();
        assert_eq!(vertices.len(), ids.len());
        let members: std::collections::BTreeSet<Key> =
            ids.iter().map(|id| membership_key(&tree(), id)).collect();
        assert_eq!(members.len(), ids.len());
        for id in &ids {
            for direction in [Direction::Out, Direction::In] {
                let member = membership_key(&tree(), id);
                for item in [vertex_key(id), member] {
                    assert_eq!(edge_from_key(direction, &item), None);
                    let prefix = edge_prefix(direction, id, None);
                    assert!(!item.sk.starts_with(&prefix.sk));
                }
            }
        }
    }

    /// Given ids holding NUL and \u{1}, the characters of the range bounds, then the range of a
    /// predicate still holds exactly the items whose value satisfies it.
    #[test]
    fn range_bounds_hold_for_hostile_ids() {
        let int = Value::Int;
        for id in hostile_ids() {
            let items = [29, 30, 31].map(|i| {
                (
                    int(i),
                    range_key(&age(), &int(i), &id, Shards::ONE).unwrap(),
                )
            });
            for predicate in predicates(&[int(29), int(30), int(31)]) {
                let range = range_of(&age(), &predicate, Shards::ONE).unwrap().remove(0);
                for (value, item) in &items {
                    let expected = predicate.test(value);
                    assert_eq!(in_range(&range, item), expected, "{predicate:?} {id:?}");
                }
            }
        }
    }

    /// Given an id of 700 times `x%`, then its key holds 2,800 bytes for 1,400: escaping
    /// lengthens a key by two bytes per `%` or `#`.
    #[test]
    fn escaping_lengthens_a_key_by_two_bytes_per_escaped_character() {
        let id = VertexId::parse(&"x%".repeat(700)).unwrap();
        assert_eq!(vertex_key(&id).pk.len(), 2 + 2800);
    }

    fn float(f: f64) -> Value {
        Value::Float(Float::parse(f).unwrap())
    }

    /// Floats from the most negative to the largest, the zero and subnormals included.
    fn float_extremes() -> Vec<f64> {
        let subnormal = f64::from_bits(1);
        let above_min = f64::from_bits(f64::MIN.to_bits() - 1);
        vec![
            f64::MIN,
            above_min,
            -1.5,
            -1.0,
            -f64::MIN_POSITIVE,
            -subnormal,
            0.0,
            subnormal,
            f64::MIN_POSITIVE,
            1.0,
            1.5,
            f64::MAX,
        ]
    }

    /// Given numbers of both types, then one numeric value has one index key whatever its type
    /// (1 and 1.0; -0.0 is 0.0), unequal values never share one (2^53 + 1 and the float 2^53),
    /// and a range value is the nearest float's ordered bits, then the offset from it.
    #[test]
    fn a_number_is_indexed_by_its_value_whatever_its_type() {
        let alice = VertexId::parse("alice").unwrap();
        let pk = |value: &Value| index_key(&age(), value, &alice, Shards::ONE).unwrap().pk;
        assert_eq!(pk(&float(1.0)), "P#age#N#1");
        assert_eq!(pk(&Value::Int(1)), "P#age#N#1");
        assert_eq!(pk(&float(0.1)), "P#age#N#1e-1");
        assert_eq!(pk(&float(1e300)), "P#age#N#1e300");
        assert_eq!(pk(&float(-0.0)), "P#age#N#0");
        assert_eq!(pk(&Value::Int((1 << 53) + 1)), "P#age#N#9007199254740993");
        assert_eq!(pk(&float(9007199254740992.0)), "P#age#N#9007199254740992");
        let sk = |value: &Value| range_key(&age(), value, &alice, Shards::ONE).unwrap();
        assert_eq!(
            sk(&float(1.0)),
            key("R#age#N", "bff00000000000008000\0alice")
        );
        assert_eq!(sk(&Value::Int(1)), sk(&float(1.0)));
        assert_eq!(
            sk(&float(-1.0)),
            key("R#age#N", "400fffffffffffff8000\0alice")
        );
        assert_eq!(
            sk(&float(-0.0)),
            key("R#age#N", "80000000000000008000\0alice")
        );
        // 2^53 + 1 rounds to the float 2^53 (0x4340000000000000) and is 1 above it.
        assert_eq!(
            sk(&Value::Int((1 << 53) + 1)),
            key("R#age#N", "c3400000000000008001\0alice")
        );
    }

    /// Given integers and floats mixed, at the edges where an i64 is no float (2^53 and up,
    /// i64::MIN and MAX) and beyond it, then every range holds exactly the matching items.
    #[test]
    fn mixed_number_ranges_hold_exactly_the_matching_items() {
        let two_53: i64 = 1 << 53;
        let ints = [
            i64::MIN,
            i64::MIN + 1,
            -two_53 - 1,
            -1,
            0,
            1,
            two_53 - 1,
            two_53,
            two_53 + 1,
            two_53 + 2,
            two_53 + 3,
            i64::MAX - 1,
            i64::MAX,
        ];
        let floats = [
            -1e300,
            -(2f64.powi(63)),
            -0.5,
            0.0,
            0.5,
            1.0,
            9007199254740992.0,
            2f64.powi(63),
            1e300,
        ];
        let values: Vec<Value> = (ints.into_iter().map(Value::Int))
            .chain(floats.into_iter().map(float))
            .collect();
        assert_ranges_are_exact(&values);
    }

    /// Given floats in scrambled order, each on a vertex named after its rank, when their range
    /// items are sorted by sort key, then the vertices come in numeric order.
    #[test]
    fn float_range_keys_sort_numerically() {
        let extremes = float_extremes();
        let ranks: Vec<String> = (0..extremes.len()).map(|i| format!("r{i:02}")).collect();
        let mut items: Vec<(Value, &str)> = (extremes.iter().zip(&ranks))
            .map(|(f, rank)| (float(*f), rank.as_str()))
            .collect();
        items.reverse();
        items.swap(0, 5);
        assert_eq!(ids_in_sort_key_order(&items), ranks);
    }

    #[test]
    fn float_ranges_hold_exactly_the_matching_items() {
        let values: Vec<Value> = float_extremes().into_iter().map(float).collect();
        assert_ranges_are_exact(&values);
    }

    /// Given a between from an integer to a float, then it is one range of the number partition.
    #[test]
    fn a_between_of_an_integer_and_a_float_is_one_range() {
        let between = Predicate::Between(Value::Int(0), float(1.0));
        assert_eq!(
            range_of(&age(), &between, Shards::ONE)
                .unwrap()
                .remove(0)
                .pk,
            "R#age#N"
        );
    }

    /// Given a list and a map, then neither has an equality or range index item, and the range
    /// index answers no predicate on them.
    #[test]
    fn lists_and_maps_are_not_indexed() {
        let alice = VertexId::parse("alice").unwrap();
        let nested = [
            Value::List(vec![Value::Int(1)]),
            Value::Map([("a".to_owned(), Value::Int(1))].into()),
        ];
        for value in nested {
            assert_eq!(index_key(&age(), &value, &alice, Shards::ONE), None);
            assert_eq!(index_prefix(&age(), &value, Shards::ONE), None);
            assert_eq!(range_key(&age(), &value, &alice, Shards::ONE), None);
            for predicate in [Predicate::Eq(value.clone()), Predicate::Gte(value.clone())] {
                assert_eq!(range_of(&age(), &predicate, Shards::ONE), None);
            }
        }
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
