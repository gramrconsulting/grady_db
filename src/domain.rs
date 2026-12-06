//! Domain types. Values are parsed once at the boundary; holding one proves it is valid.

use std::collections::{BTreeMap, BTreeSet};

/// Separates key segments; labels, property keys and tree names may not contain it, so prefix
/// queries cannot over-match. Vertex ids may: the keys escape them.
pub const SEP: char = '#';

/// The attribute names grady keeps for itself, short to keep items small; a property key may
/// not be one. Its per-tree names contain [`SEP`], so no property key can equal them either.
pub const RESERVED: [&str; 11] = [
    "pk", "sk", "lbl", "dgr", "rev", "crtd", "tpth", "sbtr", "lblx", "prnt", "chld",
];

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ParseError {
    #[error("{0} must not be empty")]
    Empty(&'static str),
    #[error("{0} must not contain '#': {1}")]
    ContainsSeparator(&'static str, String),
    #[error("{0} is a name grady keeps for its own attributes")]
    Reserved(String),
    #[error("a float must be finite, not {0}")]
    NotFinite(String),
    #[error("tree {0:?} is declared twice")]
    TreeTwice(TreeName),
    #[error("tree {0:?} is indexed by path twice")]
    PathIndexedTwice(TreeName),
    #[error("trees {0:?} and {1:?} both index an edge label; an out-edge item holds one")]
    EdgeLabelsOverlap(TreeName, TreeName),
}

fn segment(kind: &'static str, s: &str) -> Result<String, ParseError> {
    if s.is_empty() {
        Err(ParseError::Empty(kind))
    } else if s.contains(SEP) {
        Err(ParseError::ContainsSeparator(kind, s.to_owned()))
    } else {
        Ok(s.to_owned())
    }
}

/// Any non-empty text: ids come from data, so the keys escape them (`keys::escape`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct VertexId(String);

impl VertexId {
    pub fn parse(s: &str) -> Result<Self, ParseError> {
        if s.is_empty() {
            return Err(ParseError::Empty("vertex id"));
        }
        Ok(Self(s.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Label(String);

impl Label {
    pub fn parse(s: &str) -> Result<Self, ParseError> {
        segment("label", s).map(Self)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The name of a declared tree (see [`Trees`]).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TreeName(String);

impl TreeName {
    pub fn parse(s: &str) -> Result<Self, ParseError> {
        segment("tree name", s).map(Self)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PropertyKey(String);

impl PropertyKey {
    pub fn parse(s: &str) -> Result<Self, ParseError> {
        let key = segment("property key", s)?;
        match RESERVED.contains(&key.as_str()) {
            true => Err(ParseError::Reserved(key)),
            false => Ok(Self(key)),
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// A finite float. NaN and the infinities are refused (no DynamoDB or JSON number holds them)
/// and -0.0 is 0.0, so floats are totally ordered and equal exactly when their bits are.
#[derive(Debug, Clone, Copy)]
pub struct Float(f64);

impl Float {
    pub fn parse(f: f64) -> Result<Self, ParseError> {
        if !f.is_finite() {
            return Err(ParseError::NotFinite(f.to_string()));
        }
        // Adding 0.0 turns -0.0 into 0.0 and leaves every other value as it is.
        Ok(Self(f + 0.0))
    }

    pub fn get(self) -> f64 {
        self.0
    }
}

impl PartialEq for Float {
    fn eq(&self, other: &Self) -> bool {
        self.0.to_bits() == other.0.to_bits()
    }
}

impl Eq for Float {}

impl std::hash::Hash for Float {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.0.to_bits().hash(state);
    }
}

impl PartialOrd for Float {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Float {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // Numeric order, as there is no NaN and no -0.0.
        self.0.total_cmp(&other.0)
    }
}

/// Ordered totally, for sorting values of mixed types: by type first (bool, integer, float,
/// string, list, map), then by value: false before true, numbers numerically, strings
/// byte-wise, lists and maps element by element. The variant order defines the type order.
/// Integers and floats are separate types: `Int(1)` and `Float(1.0)` are different values and
/// never compare in a predicate. Lists and maps are payload: equal when equal throughout, never
/// ordered by a predicate, never indexed.
// shortcut: no depth limit and empty map keys allowed, DynamoDB refuses both (over 32 levels) as a storage error; check them in logic when data has them.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Value {
    Bool(bool),
    Int(i64),
    Float(Float),
    Str(String),
    List(Vec<Value>),
    Map(BTreeMap<String, Value>),
}

pub type Properties = BTreeMap<PropertyKey, Value>;

/// The value indexes a declared property key has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexKind {
    Equality,
    Range,
    Both,
}

impl IndexKind {
    pub fn equality(self) -> bool {
        matches!(self, Self::Equality | Self::Both)
    }

    pub fn range(self) -> bool {
        matches!(self, Self::Range | Self::Both)
    }
}

/// The caller's index declaration: a plain value passed to each call, never stored.
pub type Indexes = BTreeMap<PropertyKey, IndexKind>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Vertex {
    pub id: VertexId,
    pub label: Label,
    pub properties: Properties,
}

/// Gremlin's comparison predicates. Only values of one type compare (int with int, float with
/// float, string with string; bool, list and map with their own type for `Eq` and `Neq` only);
/// any other pairing, int with float included, does not match.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Predicate {
    Eq(Value),
    Neq(Value),
    Gt(Value),
    Gte(Value),
    Lt(Value),
    Lte(Value),
    /// Lower bound inclusive, upper exclusive, as Gremlin's `P.between`.
    Between(Value, Value),
}

impl Predicate {
    /// Whether `value` satisfies the predicate.
    pub fn test(&self, value: &Value) -> bool {
        use std::cmp::Ordering::{Equal, Greater, Less};
        let order = |bound: &Value| match (value, bound) {
            (Value::Int(a), Value::Int(b)) => Some(a.cmp(b)),
            (Value::Float(a), Value::Float(b)) => Some(a.cmp(b)),
            (Value::Str(a), Value::Str(b)) => Some(a.cmp(b)),
            _ => None,
        };
        let same_type =
            |bound: &Value| std::mem::discriminant(value) == std::mem::discriminant(bound);
        match self {
            Self::Eq(b) => value == b,
            Self::Neq(b) => same_type(b) && value != b,
            Self::Gt(b) => order(b) == Some(Greater),
            Self::Gte(b) => matches!(order(b), Some(Greater | Equal)),
            Self::Lt(b) => order(b) == Some(Less),
            Self::Lte(b) => matches!(order(b), Some(Less | Equal)),
            Self::Between(lo, hi) => {
                matches!(order(lo), Some(Greater | Equal)) && order(hi) == Some(Less)
            }
        }
    }
}

/// The direction of a sort, as Gremlin's `Order.asc` and `Order.desc`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Order {
    Asc,
    Desc,
}

/// A set of edge labels: every label, some labels, or the labels starting with a prefix, less
/// any excluded or not kept by `only`. Built from a [`Label`] (that one) or `None` (every label) too. A hop follows
/// these labels; a tree declares its edges with them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Labels {
    pub(crate) select: Select,
    pub(crate) except: BTreeSet<Label>,
    pub(crate) only: Option<BTreeSet<Label>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Select {
    All,
    AnyOf(BTreeSet<Label>),
    Prefix(Label),
}

impl Labels {
    /// Every label: one query per vertex and direction.
    pub fn all() -> Self {
        Self::selecting(Select::All)
    }

    /// No label: follows no edge.
    pub fn none() -> Self {
        Self::any_of([])
    }

    /// Any of these labels, each counted once: one query per distinct label, vertex and
    /// direction, run concurrently. No label follows no edge and makes no query.
    pub fn any_of(labels: impl IntoIterator<Item = Label>) -> Self {
        Self::selecting(Select::AnyOf(labels.into_iter().collect()))
    }

    /// Every label starting with `prefix`, `prefix` itself included: one query per vertex and
    /// direction, as the labels share a sort-key prefix. A prefix is a valid label: no `#`.
    pub fn prefix(prefix: Label) -> Self {
        Self::selecting(Select::Prefix(prefix))
    }

    /// These labels left out: the query is the same, the edges are dropped in memory.
    pub fn except(mut self, labels: impl IntoIterator<Item = Label>) -> Self {
        self.except.extend(labels);
        self
    }

    /// Only these labels kept: the same queries, the other edges dropped in memory (for
    /// `any_of`, the others are not queried). `Labels::all().only(labels)` is one query per
    /// vertex and direction however many labels: cheaper than `any_of` where a vertex has few
    /// edges in that direction.
    pub fn only(mut self, labels: impl IntoIterator<Item = Label>) -> Self {
        let labels: BTreeSet<Label> = labels.into_iter().collect();
        self.only = Some(match self.only {
            Some(kept) => kept.intersection(&labels).cloned().collect(),
            None => labels,
        });
        self
    }

    /// Whether the set holds no label for certain: some labels, none of them kept.
    pub(crate) fn is_none(&self) -> bool {
        matches!(&self.select, Select::AnyOf(labels) if !labels.iter().any(|l| self.contains(l)))
    }

    /// Whether `label` is one of the set.
    pub fn contains(&self, label: &Label) -> bool {
        let selected = match &self.select {
            Select::All => true,
            Select::AnyOf(labels) => labels.contains(label),
            Select::Prefix(prefix) => label.as_str().starts_with(prefix.as_str()),
        };
        let kept = self.only.as_ref().is_none_or(|only| only.contains(label));
        selected && kept && !self.except.contains(label)
    }

    /// Whether some label is in both sets.
    pub(crate) fn overlaps(&self, other: &Labels) -> bool {
        let shared = |l: &&Label| self.contains(l) && other.contains(l);
        match (self.listed(), other.listed()) {
            (Some(listed), _) | (_, Some(listed)) => listed.iter().any(|l| shared(&l)),
            // Two infinite sets less finitely many labels share infinitely many, unless their
            // prefixes diverge.
            _ => match (&self.select, &other.select) {
                (Select::Prefix(a), Select::Prefix(b)) => {
                    let (a, b) = (a.as_str(), b.as_str());
                    a.starts_with(b) || b.starts_with(a)
                }
                _ => true,
            },
        }
    }

    /// The candidates of a finite set, which `any_of` or `only` make it; `None` if infinite.
    fn listed(&self) -> Option<&BTreeSet<Label>> {
        match &self.select {
            Select::AnyOf(labels) => Some(labels),
            _ => self.only.as_ref(),
        }
    }

    fn selecting(select: Select) -> Self {
        Self {
            select,
            except: BTreeSet::new(),
            only: None,
        }
    }
}

impl From<Label> for Labels {
    fn from(label: Label) -> Self {
        Self::any_of([label])
    }
}

impl From<Option<Label>> for Labels {
    fn from(label: Option<Label>) -> Self {
        label.map_or_else(Self::all, Self::from)
    }
}

/// Which end of a tree edge is the parent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Parent {
    Source,
    Target,
}

/// A declared tree: the edges of these labels, the parent at the `parent` end. A vertex has at
/// most one parent in a tree and there are no cycles: the tree is a forest. Each vertex
/// `partition_depth` levels below a root shares an index partition with everything under it; 0
/// is one partition per root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tree {
    pub edges: Labels,
    pub parent: Parent,
    pub partition_depth: usize,
    /// The edge labels whose out-edges are indexed by their source's path, so the edges of one
    /// label from a whole subtree are one query; [`Labels::none`] for none.
    pub edge_labels: Labels,
}

/// The caller's tree declaration: a plain value passed to each call, never stored. Each tree is
/// named once, and an edge label is in the `edge_labels` of one tree at most, as an out-edge
/// item holds one place in the labels index.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Trees(BTreeMap<TreeName, Tree>);

impl Trees {
    pub fn new() -> Self {
        Self::default()
    }

    /// Refuses a tree named twice ([`ParseError::TreeTwice`]) and two trees sharing an edge
    /// label in their `edge_labels` ([`ParseError::EdgeLabelsOverlap`]).
    pub fn parse(trees: impl IntoIterator<Item = (TreeName, Tree)>) -> Result<Self, ParseError> {
        let mut parsed = BTreeMap::new();
        for (name, tree) in trees {
            if parsed.contains_key(&name) {
                return Err(ParseError::TreeTwice(name));
            }
            let overlap = |(_, o): &(&TreeName, &Tree)| o.edge_labels.overlaps(&tree.edge_labels);
            if let Some((other, _)) = parsed.iter().find(overlap) {
                return Err(ParseError::EdgeLabelsOverlap(other.clone(), name));
            }
            parsed.insert(name, tree);
        }
        Ok(Self(parsed))
    }

    pub fn get(&self, tree: &TreeName) -> Option<&Tree> {
        self.0.get(tree)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&TreeName, &Tree)> {
        self.0.iter()
    }
}

/// A declared tree indexed by path instead of closure items (several: [`PathIndexes`]): its
/// descendants and children are read from three GSIs the table must have, shared by all (see
/// docs/storage-layout.md), eventually consistent. Each vertex `partition_depth` levels below a
/// root shares an index partition with everything under it; 0 is one partition per root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PathIndex {
    pub tree: TreeName,
    pub partition_depth: usize,
    /// The edge labels whose out-edges are indexed by their source's path, so the edges of one
    /// label from a whole subtree are one query; [`Labels::none`] for none.
    pub edge_labels: Labels,
}

/// The declared trees indexed by path, each once. An edge label is declared in the
/// `edge_labels` of one at most, as an out-edge item holds one place in the labels index.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PathIndexes(BTreeMap<TreeName, PathIndex>);

impl PathIndexes {
    /// Refuses a tree given twice ([`ParseError::PathIndexedTwice`]) and two indexes sharing
    /// an edge label ([`ParseError::EdgeLabelsOverlap`]).
    pub fn parse(indexes: impl IntoIterator<Item = PathIndex>) -> Result<Self, ParseError> {
        let mut parsed = BTreeMap::new();
        for index in indexes {
            if parsed.contains_key(&index.tree) {
                return Err(ParseError::PathIndexedTwice(index.tree));
            }
            let overlap = |o: &&PathIndex| o.edge_labels.overlaps(&index.edge_labels);
            if let Some(other) = parsed.values().find(overlap) {
                return Err(ParseError::EdgeLabelsOverlap(
                    other.tree.clone(),
                    index.tree,
                ));
            }
            parsed.insert(index.tree.clone(), index);
        }
        Ok(Self(parsed))
    }

    /// The index of `tree`, if it is indexed by path.
    pub fn get(&self, tree: &TreeName) -> Option<&PathIndex> {
        self.0.get(tree)
    }

    /// The index whose `edge_labels` declare `label`, if any.
    pub fn of_edge_label(&self, label: &Label) -> Option<&PathIndex> {
        self.0.values().find(|i| i.edge_labels.contains(label))
    }

    pub fn iter(&self) -> impl Iterator<Item = &PathIndex> {
        self.0.values()
    }
}

/// Every declared tree, indexed by path with its own settings.
impl From<&Trees> for PathIndexes {
    fn from(trees: &Trees) -> Self {
        let index = |(tree, t): (&TreeName, &Tree)| PathIndex {
            tree: tree.clone(),
            partition_depth: t.partition_depth,
            edge_labels: t.edge_labels.clone(),
        };
        Self(
            trees
                .iter()
                .map(|(name, t)| (name.clone(), index((name, t))))
                .collect(),
        )
    }
}

impl From<PathIndex> for PathIndexes {
    fn from(index: PathIndex) -> Self {
        Self(BTreeMap::from([(index.tree.clone(), index)]))
    }
}

/// Identified by (source, label, target): no parallel edges, no separate edge id.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Edge {
    pub source: VertexId,
    pub label: Label,
    pub target: VertexId,
}

/// An edge with its properties. Its identity is `edge` alone: properties never tell edges apart.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdgeWithProperties {
    pub edge: Edge,
    pub properties: Properties,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    Out,
    In,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_plain_id_and_label_parse_to_themselves() {
        assert_eq!(VertexId::parse("alice").unwrap().as_str(), "alice");
        assert_eq!(Label::parse("knows").unwrap().as_str(), "knows");
    }

    #[test]
    fn an_empty_id_or_label_is_rejected() {
        assert_eq!(VertexId::parse(""), Err(ParseError::Empty("vertex id")));
        assert_eq!(Label::parse(""), Err(ParseError::Empty("label")));
        assert_eq!(
            PropertyKey::parse(""),
            Err(ParseError::Empty("property key"))
        );
    }

    fn indexed(tree: &str, labels: Labels) -> PathIndex {
        PathIndex {
            tree: TreeName::parse(tree).unwrap(),
            partition_depth: 0,
            edge_labels: labels,
        }
    }

    fn named(labels: &[&str]) -> Labels {
        Labels::any_of(labels.iter().map(|l| Label::parse(l).unwrap()))
    }

    /// Given path indexes of org and sites declaring the edge labels weight and feeds apart,
    /// then both parse and each is found by its tree and its edge label.
    #[test]
    fn path_indexes_of_distinct_edge_labels_parse() {
        let parsed = PathIndexes::parse([
            indexed("org", named(&["weight"])),
            indexed("sites", named(&["feeds"])),
        ])
        .unwrap();

        let org = TreeName::parse("org").unwrap();
        assert_eq!(parsed.get(&org).map(|i| &i.tree), Some(&org));
        let feeds = parsed.of_edge_label(&Label::parse("feeds").unwrap());
        assert_eq!(feeds.map(|i| i.tree.as_str()), Some("sites"));
        assert_eq!(parsed.iter().count(), 2);
    }

    /// Given a tree indexed twice, or two trees declaring a shared edge label (listed, all, or
    /// prefixes one of which extends the other), then the declaration is refused.
    #[test]
    fn a_tree_indexed_twice_or_a_shared_edge_label_is_refused() {
        let tree = |t| TreeName::parse(t).unwrap();
        let twice = PathIndexes::parse([
            indexed("org", Labels::none()),
            indexed("org", Labels::none()),
        ]);
        assert_eq!(twice, Err(ParseError::PathIndexedTwice(tree("org"))));
        let prefix = |p| Labels::prefix(Label::parse(p).unwrap());
        for (a, b) in [
            (named(&["weight", "feeds"]), named(&["weight"])),
            (Labels::all(), named(&["weight"])),
            (Labels::all().except(named_list(&["feeds"])), Labels::all()),
            (prefix("we"), prefix("weight")),
            (Labels::all().only(named_list(&["weight"])), prefix("w")),
        ] {
            let refused = PathIndexes::parse([indexed("org", a), indexed("sites", b)]);
            assert_eq!(
                refused,
                Err(ParseError::EdgeLabelsOverlap(tree("org"), tree("sites")))
            );
        }
    }

    /// Given edge label sets with no label in common, then two trees may declare them.
    #[test]
    fn disjoint_edge_label_sets_parse() {
        let prefix = |p| Labels::prefix(Label::parse(p).unwrap());
        for (a, b) in [
            (
                Labels::all().except(named_list(&["weight"])),
                named(&["weight"]),
            ),
            (prefix("weight"), prefix("feeds")),
            (Labels::all().only(named_list(&["feeds"])), prefix("w")),
            (Labels::none(), Labels::all()),
        ] {
            assert!(PathIndexes::parse([indexed("org", a), indexed("sites", b)]).is_ok());
        }
    }

    fn declared(tree: &str, labels: Labels) -> (TreeName, Tree) {
        let tree_of = Tree {
            edges: Labels::none(),
            parent: Parent::Source,
            partition_depth: 0,
            edge_labels: labels,
        };
        (TreeName::parse(tree).unwrap(), tree_of)
    }

    /// Given trees org and sites declaring the edge labels weight and feeds apart, then both
    /// parse and each is found by its name.
    #[test]
    fn trees_of_distinct_edge_labels_parse() {
        let parsed = Trees::parse([
            declared("org", named(&["weight"])),
            declared("sites", named(&["feeds"])),
        ])
        .unwrap();

        assert_eq!(
            parsed.get(&TreeName::parse("sites").unwrap()),
            Some(&declared("sites", named(&["feeds"])).1)
        );
        assert_eq!(parsed.iter().count(), 2);
    }

    /// Given a tree declared twice, or two trees declaring a shared edge label (listed, all, or
    /// prefixes one of which extends the other), then the declaration is refused; disjoint edge
    /// label sets parse.
    #[test]
    fn a_tree_declared_twice_or_a_shared_edge_label_is_refused() {
        let tree = |t| TreeName::parse(t).unwrap();
        let twice = Trees::parse([
            declared("org", Labels::none()),
            declared("org", Labels::none()),
        ]);
        assert_eq!(twice, Err(ParseError::TreeTwice(tree("org"))));
        let prefix = |p| Labels::prefix(Label::parse(p).unwrap());
        for (a, b) in [
            (named(&["weight", "feeds"]), named(&["weight"])),
            (Labels::all(), named(&["weight"])),
            (Labels::all().except(named_list(&["feeds"])), Labels::all()),
            (prefix("we"), prefix("weight")),
            (Labels::all().only(named_list(&["weight"])), prefix("w")),
        ] {
            let refused = Trees::parse([declared("org", a), declared("sites", b)]);
            assert_eq!(
                refused,
                Err(ParseError::EdgeLabelsOverlap(tree("org"), tree("sites")))
            );
        }
        for (a, b) in [
            (
                Labels::all().except(named_list(&["weight"])),
                named(&["weight"]),
            ),
            (prefix("weight"), prefix("feeds")),
            (Labels::all().only(named_list(&["feeds"])), prefix("w")),
            (Labels::none(), Labels::all()),
        ] {
            assert!(Trees::parse([declared("org", a), declared("sites", b)]).is_ok());
        }
    }

    fn named_list(labels: &[&str]) -> Vec<Label> {
        labels.iter().map(|l| Label::parse(l).unwrap()).collect()
    }

    /// Given a bound of 30, when values just below, at and just above it are tested,
    /// then each predicate matches exactly its side of the bound.
    #[test]
    fn integer_predicates_hold_at_their_bounds() {
        use Predicate::*;
        let int = Value::Int;
        let cases = [
            (Eq(int(30)), [false, true, false]),
            (Neq(int(30)), [true, false, true]),
            (Gt(int(30)), [false, false, true]),
            (Gte(int(30)), [false, true, true]),
            (Lt(int(30)), [true, false, false]),
            (Lte(int(30)), [true, true, false]),
            (Between(int(30), int(31)), [false, true, false]),
            (Between(int(29), int(30)), [true, false, false]),
        ];
        for (p, expected) in cases {
            let got = [29, 30, 31].map(|i| p.test(&int(i)));
            assert_eq!(got, expected, "{p:?}");
        }
        assert!(Lt(int(i64::MIN + 1)).test(&int(i64::MIN)));
        assert!(Gt(int(-1)).test(&int(0)));
    }

    /// Given the bound "b", strings compare byte-wise: "a#" and "a" sort below it,
    /// "b" is equal and "b#" and "ba" above it.
    #[test]
    fn string_predicates_compare_byte_wise() {
        use Predicate::*;
        let s = |x: &str| Value::Str(x.into());
        let values = ["a", "a#", "b", "b#", "ba"].map(s);
        let cases = [
            (Gt(s("b")), [false, false, false, true, true]),
            (Gte(s("b")), [false, false, true, true, true]),
            (Lt(s("b")), [true, true, false, false, false]),
            (Lte(s("b")), [true, true, true, false, false]),
            (Between(s("a#"), s("b#")), [false, true, true, false, false]),
        ];
        for (p, expected) in cases {
            assert_eq!(values.clone().map(|v| p.test(&v)), expected, "{p:?}");
        }
    }

    /// Given a predicate on one type, when a value of another type is tested,
    /// then it does not match, not even `Neq`; bools support only `Eq` and `Neq`.
    #[test]
    fn a_predicate_on_another_type_does_not_match() {
        use Predicate::*;
        let text = Value::Str("42".into());
        for p in [
            Eq(Value::Int(42)),
            Neq(Value::Int(7)),
            Gte(Value::Int(0)),
            Lte(Value::Int(100)),
            Between(Value::Int(0), Value::Str("z".into())),
        ] {
            assert!(!p.test(&text), "{p:?}");
        }
        assert!(Eq(Value::Bool(true)).test(&Value::Bool(true)));
        assert!(Neq(Value::Bool(true)).test(&Value::Bool(false)));
        assert!(!Gt(Value::Bool(false)).test(&Value::Bool(true)));
    }

    /// Given values of every type, when sorted, then bools come first (false before true),
    /// then integers in numeric order, then strings in byte order.
    #[test]
    fn values_are_ordered_by_type_then_value() {
        let s = |x: &str| Value::Str(x.into());
        let mut values = vec![
            s("a"),
            Value::Int(10),
            Value::Bool(true),
            s("Z"),
            Value::Int(-3),
            s("10"),
            Value::Bool(false),
            Value::Int(9),
        ];
        values.sort();
        let expected = vec![
            Value::Bool(false),
            Value::Bool(true),
            Value::Int(-3),
            Value::Int(9),
            Value::Int(10),
            s("10"),
            s("Z"),
            s("a"),
        ];
        assert_eq!(values, expected);
    }

    fn float(f: f64) -> Value {
        Value::Float(Float::parse(f).unwrap())
    }

    /// Given NaN and the infinities, then they are refused; -0.0 becomes 0.0, and the extremes
    /// of f64 (largest, smallest normal, smallest subnormal) are kept exactly.
    #[test]
    fn a_float_is_finite_with_one_zero() {
        for f in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert_eq!(Float::parse(f), Err(ParseError::NotFinite(f.to_string())));
        }
        let zero = Float::parse(-0.0).unwrap();
        assert_eq!(zero, Float::parse(0.0).unwrap());
        assert_eq!(zero.get().to_bits(), 0);
        let subnormal = f64::from_bits(1);
        for f in [
            f64::MAX,
            f64::MIN,
            f64::MIN_POSITIVE,
            subnormal,
            -subnormal,
            0.1,
        ] {
            assert_eq!(Float::parse(f).unwrap().get().to_bits(), f.to_bits());
        }
    }

    /// Given floats from the most negative to the largest, then they sort numerically, after
    /// every integer and before every string; -0.0 and 0.0 are one value.
    #[test]
    fn floats_sort_numerically_between_integers_and_strings() {
        let subnormal = f64::from_bits(1);
        let mut values = vec![
            float(1.0),
            Value::Str(String::new()),
            float(-subnormal),
            float(f64::MAX),
            float(0.0),
            Value::Int(i64::MAX),
            float(f64::MIN),
            float(subnormal),
            float(-1.5),
            float(f64::MIN_POSITIVE),
        ];
        values.sort();
        let expected = vec![
            Value::Int(i64::MAX),
            float(f64::MIN),
            float(-1.5),
            float(-subnormal),
            float(-0.0),
            float(subnormal),
            float(f64::MIN_POSITIVE),
            float(1.0),
            float(f64::MAX),
            Value::Str(String::new()),
        ];
        assert_eq!(values, expected);
    }

    /// Given a bound of 1.5, when floats just below, at and just above it are tested, then each
    /// predicate matches exactly its side of the bound; an integer never compares with a float.
    #[test]
    fn float_predicates_hold_at_their_bounds_and_ignore_integers() {
        use Predicate::*;
        let below = f64::from_bits(1.5f64.to_bits() - 1);
        let above = f64::from_bits(1.5f64.to_bits() + 1);
        let cases = [
            (Eq(float(1.5)), [false, true, false]),
            (Neq(float(1.5)), [true, false, true]),
            (Gt(float(1.5)), [false, false, true]),
            (Gte(float(1.5)), [false, true, true]),
            (Lt(float(1.5)), [true, false, false]),
            (Lte(float(1.5)), [true, true, false]),
            (Between(float(1.5), float(above)), [false, true, false]),
        ];
        for (p, expected) in cases {
            assert_eq!(
                [below, 1.5, above].map(|f| p.test(&float(f))),
                expected,
                "{p:?}"
            );
        }
        assert!(Eq(float(-0.0)).test(&float(0.0)));
        for p in [Eq(Value::Int(1)), Neq(Value::Int(2)), Gte(Value::Int(0))] {
            assert!(!p.test(&float(1.0)), "{p:?}");
        }
        for p in [Eq(float(1.0)), Neq(float(2.0)), Lt(float(9.0))] {
            assert!(!p.test(&Value::Int(1)), "{p:?}");
        }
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

    /// Given lists and maps, nested, then they are equal when equal throughout: order matters
    /// in a list, not in a map, and an integer inside never equals a float inside.
    #[test]
    fn nested_values_are_equal_when_equal_throughout() {
        let inner = || {
            map(&[
                ("lat", float(52.5)),
                ("tags", list(&[Value::Str("a".into())])),
            ])
        };
        assert_eq!(
            list(&[inner(), Value::Int(1)]),
            list(&[inner(), Value::Int(1)])
        );
        assert_ne!(
            list(&[Value::Int(1), inner()]),
            list(&[inner(), Value::Int(1)])
        );
        assert_eq!(
            map(&[("a", Value::Int(1)), ("b", Value::Bool(true))]),
            map(&[("b", Value::Bool(true)), ("a", Value::Int(1))])
        );
        assert_ne!(list(&[Value::Int(1)]), list(&[float(1.0)]));
        assert_ne!(
            map(&[("a", Value::Int(1))]),
            map(&[("a", Value::Int(1)), ("b", Value::Int(1))])
        );
    }

    /// Given values of every type, when sorted, then lists come after strings and maps last;
    /// lists compare element by element (a prefix first), maps entry by entry.
    #[test]
    fn lists_and_maps_sort_after_strings() {
        let mut values = vec![
            map(&[("a", Value::Int(2))]),
            list(&[Value::Int(1), Value::Int(2)]),
            Value::Str("z".into()),
            map(&[("a", Value::Int(1))]),
            list(&[]),
            list(&[Value::Int(1)]),
            Value::Bool(false),
            list(&[Value::Int(2)]),
        ];
        values.sort();
        let expected = vec![
            Value::Bool(false),
            Value::Str("z".into()),
            list(&[]),
            list(&[Value::Int(1)]),
            list(&[Value::Int(1), Value::Int(2)]),
            list(&[Value::Int(2)]),
            map(&[("a", Value::Int(1))]),
            map(&[("a", Value::Int(2))]),
        ];
        assert_eq!(values, expected);
    }

    /// Given a list and a map, then `Eq` and `Neq` compare them structurally with values of
    /// their own type, and no ordering predicate ever matches them.
    #[test]
    fn only_eq_and_neq_match_nested_values() {
        use Predicate::*;
        let pair = || list(&[Value::Int(1), Value::Int(2)]);
        let point = || map(&[("x", Value::Int(1))]);
        assert!(Eq(pair()).test(&pair()));
        assert!(Neq(list(&[Value::Int(1)])).test(&pair()));
        assert!(!Neq(pair()).test(&pair()));
        assert!(!Neq(point()).test(&pair()));
        assert!(Eq(point()).test(&point()));
        for p in [
            Gt(list(&[])),
            Gte(pair()),
            Lte(pair()),
            Lt(list(&[Value::Int(9)])),
            Between(list(&[]), list(&[Value::Int(9)])),
            Gte(point()),
        ] {
            assert!(!p.test(&pair()), "{p:?}");
            assert!(!p.test(&point()), "{p:?}");
        }
    }

    /// Given has_site, has_, has, hasx and knows, then every label is in `all`, a set holds its
    /// members, a prefix the labels starting with it (itself included), `except` takes
    /// labels out of each and `only` keeps just its labels (two `only` keep what both list).
    #[test]
    fn a_label_set_contains_its_labels_less_the_excepted() {
        let l = |s: &str| Label::parse(s).unwrap();
        let labels = ["has_site", "has_", "has", "hasx", "knows"].map(l);
        let has = || Labels::prefix(l("has_"));
        let cases = [
            (Labels::all(), [true, true, true, true, true]),
            (
                Labels::all().except([l("knows")]),
                [true, true, true, true, false],
            ),
            (
                Labels::any_of([l("has"), l("knows")]),
                [false, false, true, false, true],
            ),
            (has(), [true, true, false, false, false]),
            (
                has().except([l("has_site")]),
                [false, true, false, false, false],
            ),
            (Labels::from(None), [true, true, true, true, true]),
            (Labels::from(l("hasx")), [false, false, false, true, false]),
            (
                Labels::all().only([l("has"), l("knows")]),
                [false, false, true, false, true],
            ),
            (
                has()
                    .only([l("has_site"), l("knows")])
                    .only([l("has_site"), l("has")]),
                [true, false, false, false, false],
            ),
        ];
        for (set, expected) in cases {
            assert_eq!(
                labels.clone().map(|label| set.contains(&label)),
                expected,
                "{set:?}"
            );
        }
    }

    /// Given text with the key separator, then it is refused as a label, property key or tree
    /// name (chosen by programmers), but is a valid vertex id (data, escaped in keys).
    #[test]
    fn the_key_separator_is_rejected_in_labels_but_not_in_ids() {
        for id in ["a#b", "#", "%23", "a\0|b"] {
            assert_eq!(VertexId::parse(id).unwrap().as_str(), id);
        }
        assert_eq!(
            PropertyKey::parse("a#"),
            Err(ParseError::ContainsSeparator("property key", "a#".into()))
        );
        assert_eq!(
            TreeName::parse("#org"),
            Err(ParseError::ContainsSeparator("tree name", "#org".into()))
        );
        assert_eq!(
            Label::parse("knows#"),
            Err(ParseError::ContainsSeparator("label", "knows#".into()))
        );
    }

    /// Given each name grady keeps for its attributes, then it is refused as a property key;
    /// the same name in another case, or as a label, is fine.
    #[test]
    fn a_reserved_attribute_name_is_no_property_key() {
        for name in RESERVED {
            assert_eq!(
                PropertyKey::parse(name),
                Err(ParseError::Reserved(name.into()))
            );
        }
        assert_eq!(PropertyKey::parse("PK").unwrap().as_str(), "PK");
        assert_eq!(PropertyKey::parse("label").unwrap().as_str(), "label");
        assert_eq!(Label::parse("lbl").unwrap().as_str(), "lbl");
    }
}
