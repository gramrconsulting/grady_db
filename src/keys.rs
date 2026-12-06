//! Key layout of every item. Pure: no DynamoDB types.
//!
//! - Vertex:   pk = `V#<id>`, sk = `V`, attributes `lbl`, `dgr`, `rev`, `crtd`,
//!   per tree `up#<tree>`, `chldn#<tree>` and `pth#<tree>`, and one per property
//! - Index:    pk = `P#<property key>#<S|I|F|B>#<value>`, sk = `V#<id>`, for declared property keys
//! - Range:    pk = `R#<property key>#<S|I|F>`, sk = `<ordered value>\0<id>`, for range-declared keys
//! - Out-edge: pk = `V#<source>`, sk = `O#<label>#<target>`, one attribute per property
//! - In-edge:  pk = `V#<target>`, sk = `I#<label>#<source>`, the same attributes (a copy)
//! - Closure:  pk = `T#<tree>#<ancestor>`, sk = `<descendant's label>#<depth, 3 digits>#<descendant>`
//! - Membership: pk = `V#<id>`, sk = `T#<tree>`, for a vertex attached in the path-indexed tree
//! - An out-edge of a label the path index declares, from a source in the path-indexed tree,
//!   also carries `lblx` = `E#<tree>#<head>#<edge label>` and `tpth` = the source's path
//!
//! The keys are the attributes `pk` and `sk`; every attribute grady owns is reserved
//! ([`crate::domain::RESERVED`]) or, per tree, holds `#`, so no property key names one.
//! Every vertex id in a key, and in the joined ancestor list, is [`escape`]d: it holds no `#`.

use std::collections::BTreeMap;

#[cfg(test)]
use crate::domain::Float;
use crate::domain::{
    Direction, Edge, Label, Predicate, PropertyKey, SEP, TreeName, Value, VertexId,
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
    /// Its place in the path-indexed tree: storage bookkeeping, not a property.
    pub position: Position,
}

/// Where a vertex stands in the path-indexed tree, as stored.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Position {
    /// Its keys in the three indexes; `None` while it has no parent there.
    pub keys: Option<IndexKeys>,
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

/// Part of an [`EdgeWrite`] of a label the path index declares: the vertex `source` still has
/// the path of the index keys it was `read` with (`None`: outside the tree), and the out-edge item carries
/// `keys` (`None`: its source is outside the tree).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexedEdge {
    pub source: Key,
    /// The path-indexed tree, which names the source's path attribute.
    pub tree: String,
    pub read: Option<IndexKeys>,
    pub keys: Option<EdgeIndexKeys>,
}

/// Part of an [`Attach`] or [`Detach`] in the path-indexed tree whose index declares edge
/// labels: the child still counts `degree` edge items as read, and each of its out-edge items
/// of those labels in `edges` still exists and gets its keys in the labels index (`Some`) or
/// loses them (`None`). Only the edges that fit in the transaction; the rest follow as
/// [`EdgeReindex`] writes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reindex {
    pub degree: u64,
    pub edges: Vec<(Key, Option<EdgeIndexKeys>)>,
}

/// One atomic write after an attach or detach, for out-edges its transaction had no room for:
/// the vertex `source` still has the path of `keys` in `tree` (`None`: no path there),
/// and each out-edge item in `edges` exists and gets its keys in the labels index (`Some`) or
/// loses them (`None`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdgeReindex {
    pub source: Key,
    /// The path-indexed tree, which names the source's path attribute.
    pub tree: String,
    pub keys: Option<IndexKeys>,
    pub edges: Vec<(Key, Option<EdgeIndexKeys>)>,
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
    /// Set when the edge's label is indexed by its source's path.
    pub indexed: Option<IndexedEdge>,
}

/// Part of an edge write: `child` goes under `parent` in `tree`. The child still has no
/// parent and no children there and is still labelled `label` (its closure items carry it),
/// and the parent's ancestors are still `ancestors` less its last, the parent itself; then the
/// child's ancestors become `ancestors`, the parent counts one child more, and the `closure`
/// items are written. Both vertices are `degree` keys.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attach {
    pub tree: String,
    pub parent: Key,
    pub child: Key,
    pub label: String,
    pub ancestors: Vec<String>,
    pub closure: Vec<Key>,
    /// Set in the path-indexed tree, which has no closure items.
    pub index: Option<Indexed>,
    /// Set in the path-indexed tree when its index declares edge labels.
    pub reindex: Option<Reindex>,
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
/// its ancestors go, the parent counts one child less, and the `closure` items go. Both
/// vertices are `degree` keys.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Detach {
    pub tree: String,
    pub parent: Key,
    pub child: Key,
    pub label: String,
    pub ancestors: Vec<String>,
    pub closure: Vec<Key>,
    /// Set in the path-indexed tree: the child's membership item and index keys go too.
    pub membership: Option<Membership>,
    /// Set in the path-indexed tree when its index declares edge labels.
    pub reindex: Option<Reindex>,
}

/// Part of a [`Detach`] in the path-indexed tree: the child's membership item `key` goes; the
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
            position: Position::default(),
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

// shortcut: all vertices sharing one key and value are in one partition; bucket it when a value gets hot.
fn index_partition(key: &PropertyKey, value: &Value) -> Option<String> {
    // The type tag keeps Int(42) and Str("42") apart; the value comes last, so it may contain `#`.
    let value = match value {
        Value::Str(s) => format!("S{SEP}{s}"),
        Value::Int(i) => format!("I{SEP}{i}"),
        // Shortest text that reads back as the same float: one text per value.
        Value::Float(f) => format!("F{SEP}{:e}", f.get()),
        Value::Bool(b) => format!("B{SEP}{b}"),
        Value::List(_) | Value::Map(_) => return None,
    };
    Some(format!("P{SEP}{}{SEP}{value}", key.as_str()))
}

/// The key of the item that makes `vertex` findable by `key = value`; `None` for a list or
/// a map, which are not indexed.
pub fn index_key(key: &PropertyKey, value: &Value, vertex: &VertexId) -> Option<Key> {
    Some(Key {
        pk: index_partition(key, value)?,
        sk: partition(vertex),
    })
}

/// Partition and sort-key prefix matching every vertex with `key = value`; `None` for a list
/// or a map.
pub fn index_prefix(key: &PropertyKey, value: &Value) -> Option<Key> {
    Some(Key {
        pk: index_partition(key, value)?,
        sk: format!("V{SEP}"),
    })
}

/// The vertex an index item points at; `None` if the key is not an index key.
pub fn vertex_from_index_key(key: &Key) -> Option<VertexId> {
    key.pk.strip_prefix("P#")?;
    id_of(key.sk.strip_prefix("V#")?)
}

/// Ends the value in a range sort key. It sorts below every other character, so a value sorts
/// before its extensions; indexed text may not contain it.
pub const END: char = '\0';

// shortcut: all vertices with one key and value type share a partition; bucket when it gets hot.
fn range_partition(key: &PropertyKey, tag: char) -> String {
    format!("R{SEP}{}{SEP}{tag}", key.as_str())
}

/// Type tag and order-preserving text of `value`: byte-wise order of the text is value order.
/// `None` for a bool, a list or a map, which have no range index.
fn ordered(value: &Value) -> Option<(char, String)> {
    match value {
        // Flipping the sign bit maps i64 order onto u64 order; fixed-width hex keeps it.
        Value::Int(i) => Some(('I', format!("{:016x}", (*i as u64) ^ (1 << 63)))),
        // Negative floats' bits run against their order, so flip them all; for the others the
        // sign bit alone, as for integers.
        Value::Float(f) => {
            let bits = f.get().to_bits();
            let ordered = if bits >> 63 == 1 {
                !bits
            } else {
                bits ^ (1 << 63)
            };
            Some(('F', format!("{ordered:016x}")))
        }
        Value::Str(s) => Some(('S', s.clone())),
        Value::Bool(_) | Value::List(_) | Value::Map(_) => None,
    }
}

/// The item that makes `vertex` findable by a range over `key`; `None` for a bool, list or map.
/// A text value must not contain [`END`].
pub fn range_key(key: &PropertyKey, value: &Value, vertex: &VertexId) -> Option<Key> {
    let (tag, text) = ordered(value)?;
    Some(Key {
        pk: range_partition(key, tag),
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

/// The range index items of `key` whose value satisfies `predicate`. `None` if the range
/// index cannot answer it: `Neq`, a bool, list or map, mixed types, or text containing [`END`].
pub fn range_of(key: &PropertyKey, predicate: &Predicate) -> Option<KeyRange> {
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
    Some(KeyRange {
        pk: range_partition(key, tag),
        from,
        to,
    })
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

fn closure_partition(tree: &TreeName, ancestor: &VertexId) -> String {
    format!("T{SEP}{}{SEP}{}", tree.as_str(), escape(ancestor.as_str()))
}

/// The item recording that `descendant`, labelled `label`, lies `depth` levels below
/// `ancestor` in `tree`. The depth is fixed-width, so a label's descendants sort by depth;
/// a tree is far less than 1,000 levels deep (a transaction holds at most 100 operations).
pub fn closure_key(
    tree: &TreeName,
    ancestor: &VertexId,
    label: &Label,
    depth: usize,
    descendant: &VertexId,
) -> Key {
    Key {
        pk: closure_partition(tree, ancestor),
        sk: format!(
            "{}{SEP}{depth:03}{SEP}{}",
            label.as_str(),
            escape(descendant.as_str())
        ),
    }
}

/// Partition and sort-key prefix matching `ancestor`'s descendants in `tree`, of one vertex
/// label or all (an empty prefix: the whole partition).
pub fn closure_prefix(tree: &TreeName, ancestor: &VertexId, label: Option<&Label>) -> Key {
    Key {
        pk: closure_partition(tree, ancestor),
        // The trailing separator stops label `site` from matching `sitex`.
        sk: label.map_or_else(String::new, |l| format!("{}{SEP}", l.as_str())),
    }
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
    /// Out-edge items in the `labels` index: by edge partition, then their source's path.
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

/// A vertex as an index holds it: its key, label, properties and path, not yet validated; or an
/// out-edge item, with no label (its label is in its key) and its source's path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexItem {
    pub key: Key,
    pub label: Option<String>,
    pub properties: BTreeMap<String, Value>,
    pub path: TreePath,
}

/// The longest sort key DynamoDB takes, in bytes: the limit of a path.
pub const MAX_PATH: usize = 1024;

/// A ULID: a 48-bit time in milliseconds and 80 random bits, made by storage, never by logic.
/// A path component needs only to differ from its siblings'; the order does not matter.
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
    /// The path of a child under a parent at `above`, or under a root, by the child's `ulid`:
    /// its 26 characters led by their count in base 36, `q`.
    pub fn below(above: Option<&TreePath>, ulid: Ulid) -> Self {
        let above = above.map_or("", TreePath::as_str);
        Self(format!("{above}q{ulid}"))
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

/// The tree and head of a subtree partition; `None` if it is not one.
pub fn head_of_subtree(partition: &str) -> Option<(TreeName, VertexId)> {
    let (tree, head) = partition.strip_prefix("S#")?.split_once(SEP)?;
    Some((TreeName::parse(tree).ok()?, id_of(head)?))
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

/// The vertex a vertex key names; `None` if the key is not a vertex key.
pub fn vertex_from_key(key: &Key) -> Option<VertexId> {
    (key.sk == "V").then_some(())?;
    id_of(key.pk.strip_prefix("V#")?)
}

/// The vertex a membership key belongs to; `None` if the key is not a membership key.
pub fn vertex_from_membership_key(key: &Key) -> Option<VertexId> {
    TreeName::parse(key.sk.strip_prefix("T#")?).ok()?;
    id_of(key.pk.strip_prefix("V#")?)
}

/// The descendant a closure item records; `None` if the key is not a closure key.
pub fn descendant_from_closure_key(key: &Key) -> Option<VertexId> {
    key.pk.strip_prefix("T#")?;
    let mut parts = key.sk.split(SEP);
    Label::parse(parts.next()?).ok()?;
    let depth = parts.next()?;
    if depth.len() != 3 || !depth.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let descendant = id_of(parts.next()?)?;
    parts.next().is_none().then_some(descendant)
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
        let item = index_key(&age(), &Value::Int(42), &alice).unwrap();
        assert_eq!(item, key("P#age#I#42", "V#alice"));
        let prefix = index_prefix(&age(), &Value::Int(42)).unwrap();
        assert_eq!(prefix.pk, item.pk);
        assert!(item.sk.starts_with(&prefix.sk));
        assert!(!prefix.sk.is_empty());
        assert_eq!(vertex_from_index_key(&item), Some(alice));
    }

    #[test]
    fn values_of_different_types_or_keys_have_different_index_partitions() {
        let name = PropertyKey::parse("name").unwrap();
        let partitions = [
            index_prefix(&age(), &Value::Int(42)).unwrap().pk,
            index_prefix(&age(), &Value::Str("42".into())).unwrap().pk,
            index_prefix(&age(), &Value::Int(-42)).unwrap().pk,
            index_prefix(&age(), &Value::Bool(true)).unwrap().pk,
            index_prefix(&age(), &Value::Str("true".into())).unwrap().pk,
            index_prefix(&name, &Value::Int(42)).unwrap().pk,
            index_prefix(&name, &Value::Str("a#b".into())).unwrap().pk,
            index_prefix(&name, &Value::Str("a".into())).unwrap().pk,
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

    /// Range items sorted by sort key, decoded back to their vertex ids.
    fn ids_in_sort_key_order(items: &[(Value, &str)]) -> Vec<String> {
        let mut keys: Vec<Key> = items
            .iter()
            .map(|(value, id)| range_key(&age(), value, &VertexId::parse(id).unwrap()).unwrap())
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
            range_key(&age(), &Value::Int(-1), &alice),
            Some(key("R#age#I", "7fffffffffffffff\0alice"))
        );
        assert_eq!(
            range_key(&age(), &Value::Str("a#".into()), &alice),
            Some(key("R#age#S", "a#\0alice"))
        );
        assert_eq!(range_key(&age(), &Value::Bool(true), &alice), None);
    }

    #[test]
    fn a_key_that_is_not_a_range_key_points_at_no_vertex() {
        assert_eq!(vertex_from_range_key(&key("P#age#I#42", "V#bob")), None);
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
                    .map(move |id| (value, range_key(&age(), value, id).unwrap()))
            })
            .collect();
        for predicate in predicates(values) {
            let range = range_of(&age(), &predicate).unwrap();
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
        let open_above = range_of(&age(), &Predicate::Gte(Value::Int(-1))).unwrap();
        let expected = KeyRange {
            pk: "R#age#I".into(),
            from: Some("7fffffffffffffff\0".into()),
            to: None,
        };
        assert_eq!(open_above, expected);
        let open_below = range_of(&age(), &Predicate::Lte(Value::Str("a#".into()))).unwrap();
        let expected = KeyRange {
            pk: "R#age#S".into(),
            from: None,
            to: Some("a#\u{1}".into()),
        };
        assert_eq!(open_below, expected);
    }

    /// Neq, bools, mixed types and text containing the terminator have no range.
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
            assert_eq!(range_of(&age(), &predicate), None, "{predicate:?}");
        }
    }

    /// Given between(31, 30), then the range is empty, so no query is made for it;
    /// between(30, 30) is not, though it matches nothing.
    #[test]
    fn a_between_with_its_bounds_reversed_is_empty() {
        let between =
            |lo, hi| range_of(&age(), &Predicate::Between(Value::Int(lo), Value::Int(hi)));
        assert!(between(31, 30).unwrap().is_empty());
        assert!(!between(30, 30).unwrap().is_empty());
        assert!(!between(30, 31).unwrap().is_empty());
    }

    fn tree() -> TreeName {
        TreeName::parse("org").unwrap()
    }

    #[test]
    fn a_closure_item_is_keyed_by_tree_and_ancestor_then_label_depth_and_descendant() {
        let (acme, kim) = (
            VertexId::parse("acme").unwrap(),
            VertexId::parse("kim").unwrap(),
        );
        let site = Label::parse("site").unwrap();
        let item = closure_key(&tree(), &acme, &site, 2, &kim);
        assert_eq!(item, key("T#org#acme", "site#002#kim"));
        assert_eq!(descendant_from_closure_key(&item), Some(kim));
    }

    /// Given descendants of acme labelled site, sitex and sit, and a descendant of acmex, when
    /// the closure prefixes of acme are built, then the label prefix matches exactly the site
    /// items, and the unlabelled one every item of acme's partition but none of acmex's.
    #[test]
    fn a_closure_prefix_matches_exactly_its_ancestor_and_label() {
        let id = |s: &str| VertexId::parse(s).unwrap();
        let l = |s: &str| Label::parse(s).unwrap();
        let items = [
            closure_key(&tree(), &id("acme"), &l("site"), 1, &id("a")),
            closure_key(&tree(), &id("acme"), &l("site"), 12, &id("b")),
            closure_key(&tree(), &id("acme"), &l("sitex"), 1, &id("c")),
            closure_key(&tree(), &id("acme"), &l("sit"), 1, &id("d")),
            closure_key(&tree(), &id("acmex"), &l("site"), 1, &id("e")),
            closure_key(
                &TreeName::parse("meters").unwrap(),
                &id("acme"),
                &l("site"),
                1,
                &id("f"),
            ),
        ];
        let under = |prefix: Key| {
            let found = items
                .iter()
                .filter(|k| k.pk == prefix.pk && k.sk.starts_with(&prefix.sk));
            found
                .filter_map(descendant_from_closure_key)
                .collect::<Vec<_>>()
        };
        let sites = closure_prefix(&tree(), &id("acme"), Some(&l("site")));
        assert_eq!(sites, key("T#org#acme", "site#"));
        assert_eq!(under(sites), [id("a"), id("b")]);
        let all = closure_prefix(&tree(), &id("acme"), None);
        assert_eq!(all, key("T#org#acme", ""));
        assert_eq!(under(all), [id("a"), id("b"), id("c"), id("d")]);
    }

    /// Given a stored path of two ordinal components of an earlier layout, `13` and `214`
    /// Then it parses, and so does a child's path below it by a ULID; only a non-empty sequence
    /// of components parses as a path.
    #[test]
    fn a_tree_path_extends_its_parents_and_parses_only_whole_components() {
        let old = TreePath::parse("13214").unwrap();
        let below = TreePath::below(Some(&old), Ulid::new(0, 40));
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
        let child = TreePath::below(Some(&parent), ulid);
        assert_eq!(child.as_str(), "1010q01aryz6s410000000000000001");
        assert_eq!(TreePath::parse(child.as_str()), Some(child.clone()));
        assert_eq!(TreePath::below(None, ulid).as_str().len(), 27);
        let new = &child.as_str()[4..];
        for old in ["10", "1z", "210", "d3w5e11264sgsf"] {
            assert!(!new.starts_with(old) && !old.starts_with(new), "{old}");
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
        assert_eq!(
            head_of_subtree(&subtree_partition(&tree, &b)),
            Some((tree, b))
        );
        assert_eq!(head_of_subtree("L#loc#acme#site"), None);
        assert_eq!(head_of_subtree("S#acme"), None);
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
        for (tree, head) in &pairs {
            let parsed = head_of_subtree(&subtree_partition(tree, head));
            assert_eq!(parsed, Some((tree.clone(), head.clone())));
        }
        keys.sort();
        keys.dedup();
        assert_eq!(keys.len(), 4 * pairs.len());
    }

    /// Given descendants of one label at depths 96, 10, 2 and 1, with ids running against
    /// depth, when their closure items are sorted by sort key, then they come nearest first.
    #[test]
    fn closure_items_of_a_label_sort_by_depth() {
        let acme = VertexId::parse("acme").unwrap();
        let site = Label::parse("site").unwrap();
        let mut keys: Vec<Key> = [(96, "a"), (10, "b"), (2, "c"), (1, "d")]
            .map(|(depth, id)| {
                closure_key(&tree(), &acme, &site, depth, &VertexId::parse(id).unwrap())
            })
            .into();
        keys.sort();
        let ids: Vec<VertexId> = keys
            .iter()
            .filter_map(descendant_from_closure_key)
            .collect();
        assert_eq!(
            ids,
            ["d", "c", "b", "a"].map(|s| VertexId::parse(s).unwrap())
        );
    }

    #[test]
    fn a_key_that_is_not_a_closure_key_records_no_descendant() {
        for (pk, sk) in [
            ("V#acme", "site#001#kim"),
            ("T#org#acme", "site#01#kim"),
            ("T#org#acme", "site#0x1#kim"),
            ("T#org#acme", "site#001"),
            ("T#org#acme", "site#001#kim#x"),
            ("T#org#acme", "#001#kim"),
        ] {
            assert_eq!(descendant_from_closure_key(&key(pk, sk)), None, "{pk} {sk}");
        }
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
                let closure = closure_key(&tree(), a, &knows, 7, b);
                assert_eq!(descendant_from_closure_key(&closure), Some(b.clone()));
            }
            for value in [Value::Int(-1), Value::Str("a#b".into())] {
                let index = index_key(&age(), &value, a).unwrap();
                assert_eq!(vertex_from_index_key(&index).as_ref(), Some(a));
                let range = range_key(&age(), &value, a).unwrap();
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

    /// Given hostile ids, then no two share a vertex or closure partition, and no vertex item,
    /// whatever its id looks like, decodes as an edge or matches an edge prefix.
    #[test]
    fn hostile_ids_keep_their_partitions_apart() {
        let ids = hostile_ids();
        let vertices: std::collections::BTreeSet<String> =
            ids.iter().map(|id| vertex_key(id).pk).collect();
        assert_eq!(vertices.len(), ids.len());
        let closures: std::collections::BTreeSet<String> = (ids.iter())
            .map(|id| closure_prefix(&tree(), id, None).pk)
            .collect();
        assert_eq!(closures.len(), ids.len());
        for id in &ids {
            for direction in [Direction::Out, Direction::In] {
                assert_eq!(edge_from_key(direction, &vertex_key(id)), None);
                let prefix = edge_prefix(direction, id, None);
                assert!(!vertex_key(id).sk.starts_with(&prefix.sk));
            }
        }
    }

    /// Given ids holding NUL and \u{1}, the characters of the range bounds, then the range of a
    /// predicate still holds exactly the items whose value satisfies it.
    #[test]
    fn range_bounds_hold_for_hostile_ids() {
        let int = Value::Int;
        for id in hostile_ids() {
            let items = [29, 30, 31].map(|i| (int(i), range_key(&age(), &int(i), &id).unwrap()));
            for predicate in predicates(&[int(29), int(30), int(31)]) {
                let range = range_of(&age(), &predicate).unwrap();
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

    /// Given 1 as an integer and as a float, then their index items differ; a float's index
    /// value is its shortest text, its range value its ordered bits; -0.0 is 0.0 in both.
    #[test]
    fn a_float_is_indexed_apart_from_the_integer_of_the_same_value() {
        let alice = VertexId::parse("alice").unwrap();
        assert_eq!(
            index_key(&age(), &float(1.0), &alice).unwrap(),
            key("P#age#F#1e0", "V#alice")
        );
        assert_eq!(
            index_key(&age(), &Value::Int(1), &alice).unwrap().pk,
            "P#age#I#1"
        );
        assert_eq!(
            index_prefix(&age(), &float(0.1)).unwrap().pk,
            "P#age#F#1e-1"
        );
        assert_eq!(
            index_key(&age(), &float(-0.0), &alice).unwrap(),
            index_key(&age(), &float(0.0), &alice).unwrap()
        );
        assert_eq!(
            range_key(&age(), &float(1.0), &alice),
            Some(key("R#age#F", "bff0000000000000\0alice"))
        );
        assert_eq!(
            range_key(&age(), &float(-1.0), &alice),
            Some(key("R#age#F", "400fffffffffffff\0alice"))
        );
        assert_eq!(
            range_key(&age(), &float(-0.0), &alice),
            Some(key("R#age#F", "8000000000000000\0alice"))
        );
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

    /// Given a between from an integer to a float, then the range index cannot answer it.
    #[test]
    fn a_between_of_an_integer_and_a_float_has_no_range() {
        let between = Predicate::Between(Value::Int(0), float(1.0));
        assert_eq!(range_of(&age(), &between), None);
        let both = Predicate::Between(float(0.0), float(1.0));
        assert_eq!(range_of(&age(), &both).unwrap().pk, "R#age#F");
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
            assert_eq!(index_key(&age(), &value, &alice), None);
            assert_eq!(index_prefix(&age(), &value), None);
            assert_eq!(range_key(&age(), &value, &alice), None);
            for predicate in [Predicate::Eq(value.clone()), Predicate::Gte(value.clone())] {
                assert_eq!(range_of(&age(), &predicate), None);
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
