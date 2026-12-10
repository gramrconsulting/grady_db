//! Gremlin-like traversals: a start set and a list of steps, run one frontier at a time.
//! Pure, like `logic`: storage comes in as closures.
//!
//! Traversers sit on vertices or on edges; the type says which ([`OnVertex`], [`OnEdge`]), so a
//! step that makes no sense there does not compile. Results are a bag: a vertex reached twice
//! comes back twice.
//!
//! Result order is unspecified, except after [`Traversal::order`]: it sorts the traversers, and
//! the steps after it that move none keep their relative order (filters keep it, `dedup` keeps
//! the first traverser per element, `limit(n)` the first n), so the terminals return them in
//! that order. A step that moves traversers (`out`, `in_v`, `repeat`, ...) makes it
//! unspecified again.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::marker::PhantomData;
use std::sync::Arc;

use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;

pub use crate::domain::Labels;
use crate::domain::{
    Direction, Edge, EdgeWithProperties, Indexes, Label, Order, Predicate, Properties, PropertyKey,
    Select, TreeName, Trees, Value, Vertex, VertexId, same_value,
};
use crate::keys::{
    EdgeItem, IndexItem, IndexQuery, Key, KeyRange, Record, TreeIndex, TreePath,
    children_partition, children_prefix, edge_item_direction, edge_key, edge_label_prefix,
    edge_partition, edge_prefix, index_prefix, label_partition, range_of, subtree_partition,
    vertex_from_index_key, vertex_from_membership_key, vertex_from_range_key,
};
use crate::logic::{self, Ancestry, GraphError, StoreError, get_vertices, storage};

/// Storage calls of one run in flight at once, nested fan-outs included.
const CONCURRENCY: usize = 16;

/// Most vertices read in one storage call: DynamoDB's limit for BatchGetItem.
const BATCH_SIZE: usize = 100;

const OUT: &[Direction] = &[Direction::Out];
const IN: &[Direction] = &[Direction::In];
const BOTH: &[Direction] = &[Direction::Out, Direction::In];

/// The traversers of a [`Traversal`] or [`Body`] sit on vertices.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OnVertex;

/// The traversers of a [`Traversal`] or [`Body`] sit on edges.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OnEdge;

impl Labels {
    /// The sort-key prefixes of `vertex`'s edges in `direction` to query, one per call.
    pub(crate) fn prefixes(&self, direction: Direction, vertex: &VertexId) -> Vec<Key> {
        match &self.select {
            Select::All => vec![edge_prefix(direction, vertex, None)],
            Select::AnyOf(labels) => (labels.iter().filter(|label| self.contains(label)))
                .map(|label| edge_prefix(direction, vertex, Some(label)))
                .collect(),
            Select::Prefix(prefix) => vec![edge_label_prefix(direction, vertex, prefix)],
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Step {
    /// From each vertex to its edges in these directions, of the labels selected.
    Edges(&'static [Direction], Labels, EdgeInPath),
    /// From each vertex to its edges in these directions, of these labels, whose other end is
    /// one of these vertices: read by key, as each such edge is known in full.
    EdgesWith(
        &'static [Direction],
        BTreeSet<Label>,
        BTreeSet<VertexId>,
        EdgeInPath,
    ),
    InV,
    OutV,
    OtherV,
    BothV,
    Dedup,
    Limit(usize),
    HasLabel(Label),
    Has(PropertyKey, Value),
    HasWhere(PropertyKey, Predicate),
    HasKey(PropertyKey),
    HasNot(PropertyKey),
    /// Keeps the traversers on one of these vertices, by id alone.
    HasId(BTreeSet<VertexId>),
    /// Keeps the traversers from whose element the sub-traversal yields something.
    Where(Vec<Step>),
    /// Keeps the traversers from whose element the sub-traversal yields nothing.
    Not(Vec<Step>),
    /// Each branch applied to the traversers; the result is all branches' results.
    Union(Vec<Vec<Step>>),
    SimplePath,
    Order(PropertyKey, Order),
    /// From each vertex to each of its ancestors in the tree.
    Ancestors(TreeName),
    /// From each vertex to each of its descendants in the tree, of one vertex label or all.
    Descendants(TreeName, Option<Label>),
    /// From each vertex to the nearest of itself and its ancestors in the tree from which the
    /// sub-traversal yields something.
    Nearest(TreeName, Vec<Step>),
    /// From each vertex to each of its children in the tree, of one vertex label or all.
    Children(TreeName, Option<Label>),
    /// From each vertex to the out-edges of the label from it and from its descendants in the
    /// tree.
    SubtreeOutE(TreeName, Label),
}

/// Whether an edge step adds the edge to the path: `out_e` does, `out` adds only the vertex
/// it reaches, as in Gremlin.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EdgeInPath {
    Added,
    Skipped,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Start {
    Ids(Vec<VertexId>),
    Unchecked(Vec<VertexId>),
    // One per shard of the index.
    Has(Vec<Key>),
    Range(Vec<KeyRange>),
}

/// What a traversal is made of: a plain step, or a bounded repeat of plain steps.
/// A repeat holds only [`Step`]s, so repeats cannot nest.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Stage {
    Step(Step),
    Repeat { body: Vec<Step>, repeat: Repeat },
}

/// How a repeat ends and what it returns. Every form has a bound on its rounds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Repeat {
    rounds: usize,
    ends: Ends,
    once: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Ends {
    /// The traversers the last round leaves.
    Last,
    /// The traversers after each round.
    Emit,
    /// The start traversers and those after each round.
    EmitFirst,
    /// After each round, the traversers whose vertex passes every filter; the others go on.
    Until(Vec<Step>),
}

/// The condition of [`Repeat::until`]: vertex filters that must all hold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Until(Vec<Step>);

impl Until {
    pub(crate) fn empty() -> Self {
        Self(Vec::new())
    }

    /// Holds for a vertex with this label.
    pub fn has_label(self, label: Label) -> Self {
        self.then(Step::HasLabel(label))
    }

    /// Holds for a vertex whose property `key` equals `value`.
    pub fn has(self, key: PropertyKey, value: Value) -> Self {
        self.then(Step::Has(key, value))
    }

    /// Holds for a vertex whose property `key` satisfies `predicate`.
    pub fn has_where(self, key: PropertyKey, predicate: Predicate) -> Self {
        self.then(Step::HasWhere(key, predicate))
    }

    /// Holds for a vertex that has the property `key`, whatever its value.
    pub fn has_key(self, key: PropertyKey) -> Self {
        self.then(Step::HasKey(key))
    }

    /// Holds for a vertex that lacks the property `key`.
    pub fn has_not(self, key: PropertyKey) -> Self {
        self.then(Step::HasNot(key))
    }

    /// Holds for a vertex whose id is one of `ids`; reads nothing.
    pub fn has_id(self, ids: impl IntoIterator<Item = VertexId>) -> Self {
        self.then(Step::HasId(ids.into_iter().collect()))
    }

    fn then(mut self, step: Step) -> Self {
        self.0.push(step);
        self
    }
}

impl Repeat {
    /// `rounds` applications of the body; the result is what the last one leaves.
    pub fn times(rounds: usize) -> Self {
        Self::ending(Ends::Last, rounds)
    }

    /// Up to `rounds` applications; the result is the traversers after each, as a bag.
    pub fn emit(rounds: usize) -> Self {
        Self::ending(Ends::Emit, rounds)
    }

    /// Gremlin's `emit().repeat(body).times(rounds)`: like [`emit`](Self::emit), with the start
    /// traversers in the result too.
    pub fn emit_first(rounds: usize) -> Self {
        Self::ending(Ends::EmitFirst, rounds)
    }

    /// Gremlin's `repeat(body).until(condition)`, bounded: after each round, the traversers whose
    /// vertex satisfies `condition` leave the loop as results and the others go on. Traversers
    /// still in the loop after `max_rounds` are dropped (Gremlin has no bound). The start
    /// traversers are not tested.
    pub fn until(condition: impl FnOnce(Until) -> Until, max_rounds: usize) -> Self {
        Self::ending(Ends::Until(condition(Until::empty()).0), max_rounds)
    }

    /// Takes each vertex at most once over the whole repeat, start included: a traverser on a
    /// vertex already taken, in an earlier round or earlier in the same round, is dropped, so
    /// it is neither expanded nor returned again. A breadth-first search: each reachable vertex
    /// is queried once per direction in all. Unlike `dedup` in the body (one round) or
    /// `simple_path` (one traverser's path), it remembers every vertex of every round.
    pub fn visit_once(mut self) -> Self {
        self.once = true;
        self
    }

    fn ending(ends: Ends, rounds: usize) -> Self {
        Self {
            rounds,
            ends,
            once: false,
        }
    }
}

/// The branches of a [`Traversal::union`]: each starts on the traversers' element kind `At`
/// and ends on `To`, the same for all.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Union<At, To>(Vec<Vec<Step>>, PhantomData<(At, To)>);

impl<At, To> Union<At, To> {
    pub(crate) fn empty() -> Self {
        Self(Vec::new(), PhantomData)
    }

    /// Adds a branch; `|b| b` is the identity, the traverser itself.
    pub fn branch(mut self, branch: impl FnOnce(Body<At>) -> Body<To>) -> Self {
        self.0.push(branch(Body::empty()).0);
        self
    }
}

/// The step of a union built by `branches`.
fn union<At, To>(branches: impl FnOnce(Union<At, To>) -> Union<At, To>) -> Step {
    Step::Union(branches(Union::empty()).0)
}

/// The step of an edge hop read by key: from each vertex to its edges of `labels` whose other
/// end is one of `others`.
fn with(
    directions: &'static [Direction],
    labels: impl IntoIterator<Item = Label>,
    others: impl IntoIterator<Item = VertexId>,
    in_path: EdgeInPath,
) -> Step {
    let (labels, others) = (labels.into_iter().collect(), others.into_iter().collect());
    Step::EdgesWith(directions, labels, others, in_path)
}

/// The steps from edges that `Body` and `Traversal` share; `$vertices` is the builder on vertices.
macro_rules! edge_steps {
    ($vertices:ty) => {
        /// Moves to each edge's target.
        pub fn in_v(self) -> $vertices {
            self.to(Step::InV)
        }

        /// Moves to each edge's source.
        pub fn out_v(self) -> $vertices {
            self.to(Step::OutV)
        }

        /// Moves to the end the traverser did not come from; for a self-loop, the same vertex.
        pub fn other_v(self) -> $vertices {
            self.to(Step::OtherV)
        }

        /// Moves to both ends, source then target: two traversers per edge.
        pub fn both_v(self) -> $vertices {
            self.to(Step::BothV)
        }
    };
}

/// A traversal, built step by step and run with [`ids`] or [`vertices`] while its traversers
/// are on vertices, and with [`edges`] while they are on edges.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Traversal<At = OnVertex> {
    start: Start,
    stages: Vec<Stage>,
    /// Set by [`Traversal::indexed`]: which tree's path an edge's source is given.
    trees: Trees,
    at: PhantomData<At>,
}

/// The steps a [`Traversal::repeat`] applies each round. It has no `repeat` of its own,
/// so a body cannot hold another repeat. Like a traversal, it may pass through edges, but
impl Body {
    /// The condition of a body that holds only filters, which the handle's types guarantee.
    pub(crate) fn into_until(self) -> Until {
        Until(self.0)
    }
}

/// `repeat` takes only a body that ends on vertices.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Body<At = OnVertex>(Vec<Step>, PhantomData<At>);

impl<At> Body<At> {
    pub(crate) fn empty() -> Self {
        Self(Vec::new(), PhantomData)
    }

    /// Keeps one traverser at each vertex, or at each edge (source, label, target).
    pub fn dedup(self) -> Self {
        self.then(Step::Dedup)
    }

    /// Keeps `n` traversers, unspecified which.
    pub fn limit(self, n: usize) -> Self {
        self.then(Step::Limit(n))
    }

    /// Keeps the vertices, or edges, with this label.
    pub fn has_label(self, label: Label) -> Self {
        self.then(Step::HasLabel(label))
    }

    /// Keeps the vertices, or edges, whose property `key` equals `value`; one without the key
    /// is dropped.
    pub fn has(self, key: PropertyKey, value: Value) -> Self {
        self.then(Step::Has(key, value))
    }

    /// Keeps the vertices, or edges, whose property `key` satisfies `predicate`; one without
    /// the key is dropped.
    pub fn has_where(self, key: PropertyKey, predicate: Predicate) -> Self {
        self.then(Step::HasWhere(key, predicate))
    }

    /// Keeps the vertices, or edges, that have the property `key`, whatever its value.
    pub fn has_key(self, key: PropertyKey) -> Self {
        self.then(Step::HasKey(key))
    }

    /// Keeps the vertices, or edges, that lack the property `key`.
    pub fn has_not(self, key: PropertyKey) -> Self {
        self.then(Step::HasNot(key))
    }

    /// Keeps the traversers from whose element `sub` yields something (see [`Traversal::where_`]).
    pub fn where_<To>(self, sub: impl FnOnce(Body<At>) -> Body<To>) -> Self {
        self.then(Step::Where(sub(Body::empty()).0))
    }

    /// Keeps the traversers from whose element `sub` yields nothing (see [`Traversal::not`]).
    pub fn not<To>(self, sub: impl FnOnce(Body<At>) -> Body<To>) -> Self {
        self.then(Step::Not(sub(Body::empty()).0))
    }

    /// The results of every branch together (see [`Traversal::union`]).
    pub fn union<To>(self, branches: impl FnOnce(Union<At, To>) -> Union<At, To>) -> Body<To> {
        self.to(union(branches))
    }

    /// Keeps the traversers whose path visits no element twice: stops a repeat going round
    /// a cycle.
    pub fn simple_path(self) -> Self {
        self.then(Step::SimplePath)
    }

    fn then(mut self, step: Step) -> Self {
        self.0.push(step);
        self
    }

    fn to<Next>(mut self, step: Step) -> Body<Next> {
        self.0.push(step);
        Body(self.0, PhantomData)
    }
}

impl Body {
    /// Keeps the traversers whose vertex id is one of `ids` (see [`Traversal::has_id`]).
    pub fn has_id(self, ids: impl IntoIterator<Item = VertexId>) -> Self {
        self.then(Step::HasId(ids.into_iter().collect()))
    }

    /// Moves along edges to the vertices at their other end; the path records only the vertex.
    fn hop(self, directions: &'static [Direction], labels: Labels) -> Self {
        let edges: Body<OnEdge> = self.to(Step::Edges(directions, labels, EdgeInPath::Skipped));
        edges.other_v()
    }

    /// Moves along outgoing edges of `labels` (see [`Labels`]).
    pub fn out(self, labels: impl Into<Labels>) -> Self {
        self.hop(OUT, labels.into())
    }

    /// Moves along incoming edges of `labels` (see [`Labels`]).
    pub fn in_(self, labels: impl Into<Labels>) -> Self {
        self.hop(IN, labels.into())
    }

    /// Moves along outgoing and incoming edges; a self-loop yields its vertex twice.
    pub fn both(self, labels: impl Into<Labels>) -> Self {
        self.hop(BOTH, labels.into())
    }

    /// Moves onto the outgoing edges of `labels` (see [`Labels`]).
    pub fn out_e(self, labels: impl Into<Labels>) -> Body<OnEdge> {
        self.to(Step::Edges(OUT, labels.into(), EdgeInPath::Added))
    }

    /// Moves onto the incoming edges of `labels` (see [`Labels`]).
    pub fn in_e(self, labels: impl Into<Labels>) -> Body<OnEdge> {
        self.to(Step::Edges(IN, labels.into(), EdgeInPath::Added))
    }

    /// Moves onto the outgoing and incoming edges; a self-loop is reached twice.
    pub fn both_e(self, labels: impl Into<Labels>) -> Body<OnEdge> {
        self.to(Step::Edges(BOTH, labels.into(), EdgeInPath::Added))
    }

    /// Moves onto the outgoing edges of `labels` whose target is one of `targets`, read by
    /// key: no query, whatever the vertices' degrees (see [`Traversal::out_e_to`]).
    pub fn out_e_to(
        self,
        labels: impl IntoIterator<Item = Label>,
        targets: impl IntoIterator<Item = VertexId>,
    ) -> Body<OnEdge> {
        self.to(with(OUT, labels, targets, EdgeInPath::Added))
    }

    /// Moves onto the incoming edges of `labels` whose source is one of `sources`, read by key.
    pub fn in_e_from(
        self,
        labels: impl IntoIterator<Item = Label>,
        sources: impl IntoIterator<Item = VertexId>,
    ) -> Body<OnEdge> {
        self.to(with(IN, labels, sources, EdgeInPath::Added))
    }

    /// Moves onto the edges of `labels` in both directions whose other end is one of `others`,
    /// read by key; a self-loop is reached twice, once per direction.
    pub fn both_e_with(
        self,
        labels: impl IntoIterator<Item = Label>,
        others: impl IntoIterator<Item = VertexId>,
    ) -> Body<OnEdge> {
        self.to(with(BOTH, labels, others, EdgeInPath::Added))
    }

    /// Moves to those of `targets` that an outgoing edge of `labels` leads to, read by key;
    /// the path records only the vertex.
    pub fn out_to(
        self,
        labels: impl IntoIterator<Item = Label>,
        targets: impl IntoIterator<Item = VertexId>,
    ) -> Self {
        let edges: Body<OnEdge> = self.to(with(OUT, labels, targets, EdgeInPath::Skipped));
        edges.other_v()
    }

    /// Moves to those of `sources` that an incoming edge of `labels` comes from, read by key;
    /// the path records only the vertex.
    pub fn in_from(
        self,
        labels: impl IntoIterator<Item = Label>,
        sources: impl IntoIterator<Item = VertexId>,
    ) -> Self {
        let edges: Body<OnEdge> = self.to(with(IN, labels, sources, EdgeInPath::Skipped));
        edges.other_v()
    }

    /// Moves to those of `others` joined to the vertex by an edge of `labels` in either
    /// direction, read by key; the path records only the vertex.
    pub fn both_with(
        self,
        labels: impl IntoIterator<Item = Label>,
        others: impl IntoIterator<Item = VertexId>,
    ) -> Self {
        let edges: Body<OnEdge> = self.to(with(BOTH, labels, others, EdgeInPath::Skipped));
        edges.other_v()
    }

    /// Moves to each ancestor in `tree` (see [`Traversal::ancestors`]).
    pub fn ancestors(self, tree: TreeName) -> Self {
        self.then(Step::Ancestors(tree))
    }

    /// Moves to each descendant in `tree` (see [`Traversal::descendants`]).
    pub fn descendants(self, tree: TreeName, label: Option<Label>) -> Self {
        self.then(Step::Descendants(tree, label))
    }

    /// Moves to each child in `tree` (see [`Traversal::children`]).
    pub fn children(self, tree: TreeName, label: Option<Label>) -> Self {
        self.then(Step::Children(tree, label))
    }

    /// Moves onto the out-edges of `label` from the vertex and its descendants in `tree` (see
    /// [`Traversal::subtree_out_e`]).
    pub fn subtree_out_e(self, tree: TreeName, label: Label) -> Body<OnEdge> {
        self.to(Step::SubtreeOutE(tree, label))
    }

    /// Moves to the nearest vertex in `tree` from which `sub` yields something (see
    /// [`Traversal::nearest`]).
    pub fn nearest<To>(self, tree: TreeName, sub: impl FnOnce(Body) -> Body<To>) -> Self {
        self.then(Step::Nearest(tree, sub(Body::empty()).0))
    }
}

impl Body<OnEdge> {
    edge_steps!(Body);
}

impl<At> Traversal<At> {
    /// Keeps one traverser at each vertex, or at each edge (source, label, target): the first,
    /// in the order of a preceding [`order`](Self::order).
    pub fn dedup(self) -> Self {
        self.then(Step::Dedup)
    }

    /// Keeps `n` traversers: the first n after [`order`](Self::order), so `order(..).limit(n)`
    /// is a top n; otherwise unspecified which. Steps before it still read everything they match.
    pub fn limit(self, n: usize) -> Self {
        self.then(Step::Limit(n))
    }

    /// Sorts the traversers by the property `key` of their vertex or edge, stably; one without
    /// the key is dropped. Values of different types sort by type first (see [`Value`]).
    /// Vertices are read once per run, as for filters; edges need no storage call.
    /// Not available in a repeat body.
    pub fn order(self, key: PropertyKey, order: Order) -> Self {
        self.then(Step::Order(key, order))
    }

    /// Keeps the vertices, or edges, with this label.
    pub fn has_label(self, label: Label) -> Self {
        self.then(Step::HasLabel(label))
    }

    /// Keeps the vertices, or edges, whose property `key` equals `value`; one without the key is
    /// dropped. On edges it reads nothing: their properties came with them.
    pub fn has(self, key: PropertyKey, value: Value) -> Self {
        self.then(Step::Has(key, value))
    }

    /// Keeps the vertices, or edges, whose property `key` satisfies `predicate`; one without the
    /// key is dropped, also for `Neq`. On edges it reads nothing: their properties came with them.
    pub fn has_where(self, key: PropertyKey, predicate: Predicate) -> Self {
        self.then(Step::HasWhere(key, predicate))
    }

    /// Keeps the vertices, or edges, that have the property `key`, whatever its value, as
    /// Gremlin's `has(key)`. On edges it reads nothing.
    pub fn has_key(self, key: PropertyKey) -> Self {
        self.then(Step::HasKey(key))
    }

    /// Keeps the vertices, or edges, that lack the property `key`, as Gremlin's `hasNot(key)`.
    /// A vertex that does not exist is dropped, as by every vertex filter. On edges it reads
    /// nothing.
    pub fn has_not(self, key: PropertyKey) -> Self {
        self.then(Step::HasNot(key))
    }

    /// Keeps the traversers from whose element the sub-traversal `sub` yields at least one
    /// traverser, as Gremlin's `where(traversal)`. `sub` runs once per distinct element, not
    /// per traverser, all elements together hop by hop (one query per distinct vertex and
    /// direction, the run's vertex cache); an element whose sub-traversers are all gone costs
    /// nothing more. Inside `sub`, `dedup` and `limit` act per element and `simple_path`
    /// sees the path from the element. A filter: it keeps the order of [`order`](Self::order)
    /// and adds nothing to the path.
    pub fn where_<To>(self, sub: impl FnOnce(Body<At>) -> Body<To>) -> Self {
        self.then(Step::Where(sub(Body::empty()).0))
    }

    /// Keeps the traversers from whose element the sub-traversal `sub` yields nothing, as
    /// Gremlin's `not(traversal)`; costs as [`where_`](Self::where_). `not(|b| b.has_label(l))`
    /// is the negative label filter.
    pub fn not<To>(self, sub: impl FnOnce(Body<At>) -> Body<To>) -> Self {
        self.then(Step::Not(sub(Body::empty()).0))
    }

    /// Gremlin's `union(a, b, ...)`: applies each branch to the traversers and returns all
    /// branches' results as one bag, so a traverser reached by two branches comes twice. Paths
    /// go on through the branch taken. The cost is the sum of the branches (each queries its
    /// own hops), with the run's vertex cache shared. The order after it is unspecified.
    pub fn union<To>(self, branches: impl FnOnce(Union<At, To>) -> Union<At, To>) -> Traversal<To> {
        self.to(union(branches))
    }

    /// Keeps the traversers whose path visits no element twice, as Gremlin's `simplePath()`.
    /// It makes the run track paths; no storage call.
    pub fn simple_path(self) -> Self {
        self.then(Step::SimplePath)
    }

    fn then(mut self, step: Step) -> Self {
        self.stages.push(Stage::Step(step));
        self
    }

    /// Adds a step that moves the traversers to the other kind of element.
    fn to<Next>(self, step: Step) -> Traversal<Next> {
        let mut stages = self.stages;
        stages.push(Stage::Step(step));
        Traversal {
            start: self.start,
            stages,
            trees: self.trees,
            at: PhantomData,
        }
    }
}

impl<At> Traversal<At> {
    /// This traversal with its tree steps reading the indexes of the trees `trees` declares. A
    /// `descendants`, `children` or `subtree_out_e` step in any other tree refuses the run
    /// ([`GraphError::NotPathIndexed`]).
    pub fn indexed(mut self, trees: &Trees) -> Self {
        self.trees = trees.clone();
        self
    }

    /// The refusal of a tree step the declared trees do not answer.
    fn undeclared(&self) -> Option<GraphError> {
        self.stages.iter().find_map(|stage| match stage {
            Stage::Step(step) => undeclared(std::slice::from_ref(step), &self.trees),
            Stage::Repeat { body, .. } => undeclared(body, &self.trees),
        })
    }

    /// Whether a step looks at paths, so the run must track them.
    fn needs_paths(&self) -> bool {
        self.stages.iter().any(|stage| match stage {
            Stage::Step(step) => looks_at_paths(std::slice::from_ref(step)),
            Stage::Repeat { body, .. } => looks_at_paths(body),
        })
    }
}

fn undeclared(steps: &[Step], trees: &Trees) -> Option<GraphError> {
    steps.iter().find_map(|step| match step {
        Step::Descendants(tree, _) | Step::Children(tree, _) | Step::SubtreeOutE(tree, _)
            if trees.get(tree).is_none() =>
        {
            Some(GraphError::NotPathIndexed(tree.clone()))
        }
        Step::SubtreeOutE(tree, label)
            if trees
                .get(tree)
                .is_some_and(|t| !t.edge_labels.contains(label)) =>
        {
            Some(GraphError::NotEdgeIndexed(label.clone()))
        }
        Step::Where(sub) | Step::Not(sub) | Step::Nearest(_, sub) => undeclared(sub, trees),
        Step::Union(branches) => branches.iter().find_map(|b| undeclared(b, trees)),
        _ => None,
    })
}

/// Whether `steps` look at the run's paths; a `where_` or `not` tracks paths of its own.
fn looks_at_paths(steps: &[Step]) -> bool {
    steps.iter().any(|step| match step {
        Step::SimplePath => true,
        Step::Union(branches) => branches.iter().any(|branch| looks_at_paths(branch)),
        _ => false,
    })
}

impl Traversal {
    fn starting(start: Start) -> Self {
        Self {
            start,
            stages: Vec::new(),
            trees: Trees::default(),
            at: PhantomData,
        }
    }

    /// Starts at the vertices with these ids; ids of vertices that do not exist are dropped.
    pub fn v(ids: impl IntoIterator<Item = VertexId>) -> Self {
        Self::starting(Start::Ids(ids.into_iter().collect()))
    }

    /// Starts at the vertices with these ids without reading them: for ids known to exist.
    /// An unknown id flows on as if it existed until a step reads it: a hop finds no edges for
    /// it, a vertex filter and `vertices` drop it, but `ids` and `paths` return it as it is.
    pub fn v_unchecked(ids: impl IntoIterator<Item = VertexId>) -> Self {
        Self::starting(Start::Unchecked(ids.into_iter().collect()))
    }

    /// Starts at every vertex whose property `key` equals `value`, read from the value index.
    /// Refused unless `indexes` declares an equality index on `key`: there is no scan to fall back on.
    /// Refused for a list or a map, which are not indexed ([`GraphError::NotIndexable`]).
    ///
    /// Finds only vertices added with `key` declared; reads the whole index partition, one per
    /// shard, and one per shard of each earlier count the declaration names (`Indexes::was`).
    pub fn v_has(indexes: &Indexes, key: PropertyKey, value: Value) -> Result<Self, GraphError> {
        if !indexes.get(&key).is_some_and(|k| k.equality()) {
            return Err(GraphError::NotIndexed(key));
        }
        let counts = std::iter::once(indexes.shards(&key)).chain(indexes.earlier(&key));
        let prefixes = counts.map(|shards| index_prefix(&key, &value, shards));
        let prefixes: Option<Vec<Vec<Key>>> = prefixes.collect();
        let prefixes = prefixes.ok_or(GraphError::NotIndexable(value))?;
        Ok(Self::starting(Start::Has(prefixes.concat())))
    }

    /// Starts at every vertex whose property `key` satisfies `predicate`, read from the range
    /// index with one paged query per shard, earlier counts included. Refused unless `indexes` declares a range index on `key`,
    /// and for a predicate the index cannot answer (`Neq`, a bool, a number with a string, text with NUL):
    /// there is no scan to fall back on.
    ///
    /// Finds only vertices added with `key` range-declared; results are not in value order.
    pub fn v_has_where(
        indexes: &Indexes,
        key: PropertyKey,
        predicate: Predicate,
    ) -> Result<Self, GraphError> {
        if !indexes.get(&key).is_some_and(|k| k.range()) {
            return Err(GraphError::NotIndexed(key));
        }
        let counts = std::iter::once(indexes.shards(&key)).chain(indexes.earlier(&key));
        let ranges: Option<Vec<Vec<KeyRange>>> = counts
            .map(|shards| range_of(&key, &predicate, shards))
            .collect();
        let ranges = ranges.ok_or(GraphError::NotRangeIndexable(predicate))?;
        Ok(Self::starting(Start::Range(ranges.concat())))
    }

    /// Keeps the traversers whose vertex id is one of `ids`, as Gremlin's `hasId`. It reads
    /// nothing, so an unchecked id of no vertex passes if listed. The negative form is
    /// `not(|b| b.has_id(ids))`; on edges, `where_(|e| e.out_v().has_id(ids))` tests the source.
    pub fn has_id(self, ids: impl IntoIterator<Item = VertexId>) -> Self {
        self.then(Step::HasId(ids.into_iter().collect()))
    }

    /// Applies the body `times` times, each to the traversers the last round left; the result
    /// is what the last round leaves. `times` is mandatory: 0 changes nothing, and the repeat
    /// stops early once no traverser is left.
    pub fn repeat(self, body: impl FnOnce(Body) -> Body, times: usize) -> Self {
        self.repeat_with(body, Repeat::times(times))
    }

    /// Like [`repeat`](Self::repeat), but the result is every round's traversers together: after
    /// 1, 2, ..., `times` applications, as a bag. The start traversers are not part of it.
    pub fn repeat_emit(self, body: impl FnOnce(Body) -> Body, times: usize) -> Self {
        self.repeat_with(body, Repeat::emit(times))
    }

    /// Applies the body round after round, as [`Repeat`] describes; stops early once no
    /// traverser is left. Condition reads go through the per-run cache, as filters do.
    pub fn repeat_with(mut self, body: impl FnOnce(Body) -> Body, repeat: Repeat) -> Self {
        let body = body(Body::empty()).0;
        self.stages.push(Stage::Repeat { body, repeat });
        self
    }

    /// Moves along edges to the vertices at their other end; the path records only the vertex.
    fn hop(self, directions: &'static [Direction], labels: Labels) -> Self {
        let edges: Traversal<OnEdge> =
            self.to(Step::Edges(directions, labels, EdgeInPath::Skipped));
        edges.other_v()
    }

    /// Moves along outgoing edges of `labels` (see [`Labels`]):
    /// `out_e(label).in_v()`, but its path records only the vertex reached.
    pub fn out(self, labels: impl Into<Labels>) -> Self {
        self.hop(OUT, labels.into())
    }

    /// Moves along incoming edges of `labels` (see [`Labels`]):
    /// `in_e(label).out_v()`, but its path records only the vertex reached.
    pub fn in_(self, labels: impl Into<Labels>) -> Self {
        self.hop(IN, labels.into())
    }

    /// Moves along outgoing and incoming edges; a self-loop yields its vertex twice:
    /// `both_e(label).other_v()`, but its path records only the vertex reached.
    pub fn both(self, labels: impl Into<Labels>) -> Self {
        self.hop(BOTH, labels.into())
    }

    /// Moves onto the outgoing edges of `labels` (see [`Labels`]).
    pub fn out_e(self, labels: impl Into<Labels>) -> Traversal<OnEdge> {
        self.to(Step::Edges(OUT, labels.into(), EdgeInPath::Added))
    }

    /// Moves onto the incoming edges of `labels` (see [`Labels`]).
    pub fn in_e(self, labels: impl Into<Labels>) -> Traversal<OnEdge> {
        self.to(Step::Edges(IN, labels.into(), EdgeInPath::Added))
    }

    /// Moves onto the outgoing and incoming edges; a self-loop is reached twice, once per direction.
    pub fn both_e(self, labels: impl Into<Labels>) -> Traversal<OnEdge> {
        self.to(Step::Edges(BOTH, labels.into(), EdgeInPath::Added))
    }

    /// Moves onto the outgoing edges of `labels` whose target is one of `targets`, read by
    /// key, as Gremlin's `outE(labels).where(inV().hasId(targets))` but with no query: each
    /// candidate edge (vertex, label, target) is one key, so n distinct vertices cost
    /// n * labels * targets keys in batches of 100, whatever their degrees, and keys read
    /// before in the run are not read again. `labels` is an explicit set: a prefix or all labels
    /// cannot be enumerated. An empty set of labels or targets makes no call.
    pub fn out_e_to(
        self,
        labels: impl IntoIterator<Item = Label>,
        targets: impl IntoIterator<Item = VertexId>,
    ) -> Traversal<OnEdge> {
        self.to(with(OUT, labels, targets, EdgeInPath::Added))
    }

    /// Moves onto the incoming edges of `labels` whose source is one of `sources`, read by key.
    pub fn in_e_from(
        self,
        labels: impl IntoIterator<Item = Label>,
        sources: impl IntoIterator<Item = VertexId>,
    ) -> Traversal<OnEdge> {
        self.to(with(IN, labels, sources, EdgeInPath::Added))
    }

    /// Moves onto the edges of `labels` in both directions whose other end is one of `others`,
    /// read by key; a self-loop is reached twice, once per direction.
    pub fn both_e_with(
        self,
        labels: impl IntoIterator<Item = Label>,
        others: impl IntoIterator<Item = VertexId>,
    ) -> Traversal<OnEdge> {
        self.to(with(BOTH, labels, others, EdgeInPath::Added))
    }

    /// Moves to those of `targets` that an outgoing edge of `labels` leads to, read by key;
    /// the path records only the vertex.
    pub fn out_to(
        self,
        labels: impl IntoIterator<Item = Label>,
        targets: impl IntoIterator<Item = VertexId>,
    ) -> Self {
        let edges: Traversal<OnEdge> = self.to(with(OUT, labels, targets, EdgeInPath::Skipped));
        edges.other_v()
    }

    /// Moves to those of `sources` that an incoming edge of `labels` comes from, read by key;
    /// the path records only the vertex.
    pub fn in_from(
        self,
        labels: impl IntoIterator<Item = Label>,
        sources: impl IntoIterator<Item = VertexId>,
    ) -> Self {
        let edges: Traversal<OnEdge> = self.to(with(IN, labels, sources, EdgeInPath::Skipped));
        edges.other_v()
    }

    /// Moves to those of `others` joined to the vertex by an edge of `labels` in either
    /// direction, read by key; the path records only the vertex.
    pub fn both_with(
        self,
        labels: impl IntoIterator<Item = Label>,
        others: impl IntoIterator<Item = VertexId>,
    ) -> Self {
        let edges: Traversal<OnEdge> = self.to(with(BOTH, labels, others, EdgeInPath::Skipped));
        edges.other_v()
    }

    /// Moves each traverser to each of its vertex's ancestors in the declared tree `tree`, as
    /// stored on the vertex: no edge query, only the vertex read (through the per-run cache).
    /// A vertex with no parent there, or that does not exist, yields nothing. The path records
    /// only the ancestor reached.
    pub fn ancestors(self, tree: TreeName) -> Self {
        self.then(Step::Ancestors(tree))
    }

    /// Moves each traverser to each descendant of its vertex in the declared tree `tree`, of
    /// the vertex label `label` or of any, read from the tree's path index (see
    /// [`Traversal::indexed`]) with their labels and properties, eventually consistent; any
    /// other tree refuses the run ([`GraphError::NotPathIndexed`]). The path records only the
    /// descendant reached.
    pub fn descendants(self, tree: TreeName, label: Option<Label>) -> Self {
        self.then(Step::Descendants(tree, label))
    }

    /// Moves each traverser to each child of its vertex in the path-indexed tree `tree`, of the
    /// vertex label `label` or of any: one query of the children index per distinct vertex,
    /// which brings each child's label and properties, so no vertex is read. Any other tree
    /// refuses the run ([`GraphError::NotPathIndexed`]): follow its edges with a hop there.
    /// The path records only the child reached.
    pub fn children(self, tree: TreeName, label: Option<Label>) -> Self {
        self.then(Step::Children(tree, label))
    }

    /// Moves each traverser onto the out-edges of `label` from its vertex and from each of its
    /// descendants in the path-indexed tree `tree`, which must declare the label in its
    /// `edge_labels` ([`GraphError::NotEdgeIndexed`]; [`GraphError::NotPathIndexed`] for
    /// another tree). Read from the `labels` index with their properties, as
    /// [`descendants`](Self::descendants) reads vertices: for a vertex at the partition depth the
    /// read of the starts and, beside it, one query. The edges of a root, which has no path, are
    /// not indexed. The path records only the edge; [`edges_with_paths`] returns each source's
    /// path.
    pub fn subtree_out_e(self, tree: TreeName, label: Label) -> Traversal<OnEdge> {
        self.to(Step::SubtreeOutE(tree, label))
    }

    /// Moves each traverser to the nearest vertex from which `sub` yields something, as
    /// [`where_`](Self::where_) decides: its own vertex first, then its ancestors in the
    /// declared tree `tree`, nearest first (Gremlin's `until(sub).repeat(<to the parent>)`).
    /// A traverser with no such vertex is dropped. Costs the start vertices' read (through the
    /// per-run cache) and `sub` once per distinct candidate, all together; no walk up. The
    /// path records the vertex reached, unless it is the traverser's own.
    pub fn nearest<To>(self, tree: TreeName, sub: impl FnOnce(Body) -> Body<To>) -> Self {
        self.then(Step::Nearest(tree, sub(Body::empty()).0))
    }
}

impl Traversal<OnEdge> {
    edge_steps!(Traversal);
}

/// An edge traverser: the edge, and the direction it was reached in (`Out`: from its source).
type EdgeAt = (EdgeWithProperties, Direction);

/// One element of a path: a vertex, or an edge by its identity.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Element {
    Vertex(VertexId),
    Edge(Edge),
}

/// A traverser's path, newest element first, sharing its prefix with the traversers it split
/// from. `None` when the run tracks no paths, so such a run builds none.
type Path = Option<Arc<Visit>>;

// shortcut: a path is dropped recursively, so one of ~100k elements may overflow the stack;
// drop it iteratively if repeats get that deep.
#[derive(Debug)]
struct Visit {
    element: Element,
    before: Path,
    /// Which element of a `where_`/`not` the traverser comes from; 0 in the main run.
    origin: usize,
}

/// The path of a traverser starting at `id`, if paths are tracked.
fn begin(id: &VertexId, track: bool) -> Path {
    track
        .then(|| rooted(Element::Vertex(id.clone()), 0))
        .flatten()
}

/// The path of a sub-traverser starting at `element`, tagged with its `origin`.
fn rooted(element: Element, origin: usize) -> Path {
    Some(Arc::new(Visit {
        element,
        before: None,
        origin,
    }))
}

/// `path` extended by `element`, which is built only if paths are tracked.
fn visit(path: &Path, element: impl FnOnce() -> Element) -> Path {
    let before = path.clone();
    path.as_ref().map(|at| {
        Arc::new(Visit {
            element: element(),
            before,
            origin: at.origin,
        })
    })
}

fn origin(path: &Path) -> usize {
    path.as_ref().map_or(0, |at| at.origin)
}

/// The first `n` traversers of each origin, in order.
fn limited<T>(traversers: Vec<(T, Path)>, n: usize) -> Vec<(T, Path)> {
    let mut taken: HashMap<usize, usize> = HashMap::new();
    let mut fits = |path: &Path| {
        let count = taken.entry(origin(path)).or_default();
        *count += 1;
        *count <= n
    };
    traversers
        .into_iter()
        .filter(|(_, path)| fits(path))
        .collect()
}

/// Whether `path` visits no element twice.
fn is_simple(path: &Path) -> bool {
    let (mut seen, mut at) = (HashSet::new(), path.as_deref());
    while let Some(visit) = at {
        if !seen.insert(&visit.element) {
            return false;
        }
        at = visit.before.as_deref();
    }
    true
}

/// The elements of `path`, oldest first.
fn elements(path: &Path) -> Vec<Element> {
    let mut elements = Vec::new();
    let mut at = path.as_deref();
    while let Some(visit) = at {
        elements.push(visit.element.clone());
        at = visit.before.as_deref();
    }
    elements.reverse();
    elements
}

/// The traversers between two steps, each with its path: all on vertices or all on edges, as
/// the types ensure.
#[derive(Debug, Clone)]
enum Frontier {
    Vertices(Vec<(VertexId, Path)>),
    Edges(Vec<(EdgeAt, Path)>),
}

impl Frontier {
    // An empty frontier may be of either kind: a union without branches has no kind.
    fn vertices(self) -> Vec<(VertexId, Path)> {
        match self {
            Self::Vertices(ids) => ids,
            Self::Edges(edges) if edges.is_empty() => Vec::new(),
            Self::Edges(_) => unreachable!("a Traversal<OnVertex> ends on vertices"),
        }
    }

    fn edges(self) -> Vec<(EdgeAt, Path)> {
        match self {
            Self::Edges(edges) => edges,
            Self::Vertices(ids) if ids.is_empty() => Vec::new(),
            Self::Vertices(_) => unreachable!("a Traversal<OnEdge> ends on edges"),
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Vertices(ids) => ids.len(),
            Self::Edges(edges) => edges.len(),
        }
    }

    fn is_empty(&self) -> bool {
        match self {
            Self::Vertices(ids) => ids.is_empty(),
            Self::Edges(edges) => edges.is_empty(),
        }
    }

    /// The origins of the traversers' paths (see [`Visit`]).
    fn origins(&self) -> HashSet<usize> {
        match self {
            Self::Vertices(ids) => ids.iter().map(|(_, path)| origin(path)).collect(),
            Self::Edges(edges) => edges.iter().map(|(_, path)| origin(path)).collect(),
        }
    }

    fn paths(&self) -> Vec<Vec<Element>> {
        match self {
            Self::Vertices(ids) => ids.iter().map(|(_, path)| elements(path)).collect(),
            Self::Edges(edges) => edges.iter().map(|(_, path)| elements(path)).collect(),
        }
    }
}

/// The index query of a graph with no path-indexed tree, for the terminals' `query_index_fn`:
/// it finds nothing.
pub fn no_tree_index(_: IndexQuery) -> std::future::Ready<Result<Vec<IndexItem>, StoreError>> {
    std::future::ready(Ok(Vec::new()))
}

/// Vertices read during one run.
#[derive(Default)]
struct Cache {
    /// `None` for an id with no vertex.
    vertices: HashMap<VertexId, Option<Vertex>>,
    /// The ancestors of each vertex read from its item, in each tree where it has a parent; a
    /// vertex known only from a tree index has no entry.
    ancestors: HashMap<VertexId, Ancestry>,
    /// The path of each vertex read in each tree, from its item or a tree index.
    paths: HashMap<VertexId, BTreeMap<TreeName, TreePath>>,
    /// Edge items read by key; `None` for a key with no item.
    edges: HashMap<Key, Option<EdgeWithProperties>>,
}

fn distinct<'a>(ids: impl IntoIterator<Item = &'a VertexId>) -> Vec<&'a VertexId> {
    let mut ids: Vec<&VertexId> = ids.into_iter().collect();
    ids.sort();
    ids.dedup();
    ids
}

/// Runs `call` on every input, at most [`CONCURRENCY`] at once; the outputs come in any order.
/// Inputs collected up front and a plain poll loop keep the future `Send`; stream closures over
/// borrowed items do not ("implementation of `FnOnce` is not general enough").
async fn bounded<I, T, E, F, Fut>(inputs: Vec<I>, call: F) -> Result<Vec<T>, E>
where
    F: Fn(I) -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    let mut inputs = inputs.into_iter();
    let mut running: FuturesUnordered<Fut> = inputs.by_ref().take(CONCURRENCY).map(&call).collect();
    let mut outputs = Vec::new();
    while let Some(output) = running.next().await {
        outputs.push(output?);
        running.extend(inputs.next().map(&call));
    }
    Ok(outputs)
}

/// Lets at most [`CONCURRENCY`] storage calls of one run be in flight, however its fan-outs nest:
/// [`bounded`] caps each fan-out, but one inside another multiplies the caps.
#[derive(Default)]
struct Limit(std::sync::Mutex<(usize, Vec<std::task::Waker>)>);

/// A storage call's place in a [`Limit`], given back when the call ends or is dropped.
struct Permit<'a>(&'a Limit);

impl Limit {
    /// `call` with each call under this limit.
    fn on<'a, A, F, Fut>(&'a self, call: &'a F) -> impl Fn(A) -> Limited<'a, A, F, Fut> + 'a
    where
        F: Fn(A) -> Fut,
    {
        move |arg| Limited {
            limit: self,
            call,
            arg: Some(arg),
            running: None,
            _permit: None,
        }
    }
}

/// A storage call that waits for a place in its [`Limit`] before it is made. The call is
/// boxed so this future stays `Unpin`; one allocation is nothing beside a network call.
struct Limited<'a, A, F, Fut> {
    limit: &'a Limit,
    call: &'a F,
    arg: Option<A>,
    running: Option<std::pin::Pin<Box<Fut>>>,
    _permit: Option<Permit<'a>>,
}
impl<A: Unpin, F, Fut> Future for Limited<'_, A, F, Fut>
where
    F: Fn(A) -> Fut,
    Fut: Future,
{
    type Output = Fut::Output;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context,
    ) -> std::task::Poll<Fut::Output> {
        let this = self.get_mut();
        if let Some(arg) = this.arg.take() {
            {
                let mut state = this.limit.0.lock().unwrap();
                if state.0 == CONCURRENCY {
                    state.1.push(cx.waker().clone());
                    this.arg = Some(arg);
                    return std::task::Poll::Pending;
                }
                state.0 += 1;
            }
            this._permit = Some(Permit(this.limit));
            this.running = Some(Box::pin((this.call)(arg)));
        }
        let running = this
            .running
            .as_mut()
            .expect("a limited call polled after it ended");
        running.as_mut().poll(cx)
    }
}

impl Drop for Permit<'_> {
    // Every waiter is woken, as one woken alone may have been dropped meanwhile.
    fn drop(&mut self) {
        let waiting = {
            let mut state = self.0.0.lock().unwrap();
            state.0 -= 1;
            std::mem::take(&mut state.1)
        };
        waiting.into_iter().for_each(std::task::Waker::wake);
    }
}

/// Reads the vertices of `ids` that are not cached yet, each once, in batches of distinct ids.
async fn load<'a, G, GF>(
    cache: &mut Cache,
    ids: impl IntoIterator<Item = &'a VertexId>,
    get_vertices_fn: &G,
) -> Result<(), GraphError>
where
    G: Fn(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
{
    let missing = (distinct(ids).into_iter())
        .filter(|id| !cache.vertices.contains_key(*id))
        .collect();
    read(cache, missing, get_vertices_fn).await
}

/// As [`load`], for a step that needs each vertex's place in the trees: a vertex cached from a
/// tree index has none yet, so it is read too.
async fn load_placed<'a, G, GF>(
    cache: &mut Cache,
    ids: impl IntoIterator<Item = &'a VertexId>,
    get_vertices_fn: &G,
) -> Result<(), GraphError>
where
    G: Fn(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
{
    let missing = (distinct(ids).into_iter())
        .filter(|id| !cache.ancestors.contains_key(*id))
        .collect();
    read(cache, missing, get_vertices_fn).await
}

async fn read<G, GF>(
    cache: &mut Cache,
    missing: Vec<&VertexId>,
    get_vertices_fn: &G,
) -> Result<(), GraphError>
where
    G: Fn(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
{
    let batches = missing.chunks(BATCH_SIZE).map(<[_]>::to_vec).collect();
    let read = bounded(batches, |batch: Vec<&VertexId>| async move {
        get_vertices(&batch, get_vertices_fn).await
    })
    .await?;
    for (id, found) in read.into_iter().flatten() {
        let (vertex, ancestry, paths) = match found {
            Some(placed) => (Some(placed.vertex), placed.ancestry, placed.paths),
            None => (None, Ancestry::new(), BTreeMap::new()),
        };
        cache.ancestors.insert(id.clone(), ancestry);
        cache.paths.insert(id.clone(), paths);
        cache.vertices.insert(id, vertex);
    }
    Ok(())
}

/// The query of the whole partition `head` heads in `tree`, of `label` or any, under `prefix`.
fn partition_query(
    tree: &TreeName,
    head: &VertexId,
    label: Option<&Label>,
    prefix: &str,
) -> IndexQuery {
    let (index, partition) = match label {
        Some(l) => (TreeIndex::Labels, label_partition(tree, head, l)),
        None => (TreeIndex::Subtree, subtree_partition(tree, head)),
    };
    IndexQuery {
        index,
        partition,
        prefix: prefix.to_owned(),
    }
}

/// The vertices the children index holds down to `levels` levels below `start`, a level at a
/// time: each level's vertices with their ids.
async fn levels_below<X, XF>(
    tree: &TreeName,
    start: &VertexId,
    levels: usize,
    query_index_fn: &X,
) -> Result<Vec<Vec<(VertexId, IndexItem)>>, GraphError>
where
    X: Fn(IndexQuery) -> XF,
    XF: Future<Output = Result<Vec<IndexItem>, StoreError>>,
{
    let corrupt = || GraphError::CorruptVertex(start.clone());
    let (mut found, mut level) = (Vec::new(), vec![start.clone()]);
    for _ in 0..levels {
        let children = bounded(level, |parent| async move {
            let query = IndexQuery {
                index: TreeIndex::Children,
                partition: children_partition(tree, &parent),
                prefix: String::new(),
            };
            query_index_fn(query).await.map_err(storage)
        });
        let children: Vec<(VertexId, IndexItem)> = (children.await?.into_iter().flatten())
            .map(|child| {
                Ok((
                    vertex_from_membership_key(&child.key).ok_or_else(corrupt)?,
                    child,
                ))
            })
            .collect::<Result<_, GraphError>>()?;
        level = children.iter().map(|(id, _)| id.clone()).collect();
        found.push(children);
    }
    Ok(found)
}

/// The vertices the path-indexed tree holds below `start`, a vertex above the partition depth:
/// the children index is followed down `levels` levels, and the partition each vertex there
/// heads is read whole.
async fn below<X, XF>(
    tree: &TreeName,
    start: &VertexId,
    levels: usize,
    label: Option<&Label>,
    query_index_fn: &X,
) -> Result<Vec<IndexItem>, GraphError>
where
    X: Fn(IndexQuery) -> XF,
    XF: Future<Output = Result<Vec<IndexItem>, StoreError>>,
{
    let mut levels = levels_below(tree, start, levels, query_index_fn).await?;
    // Each vertex of the last level heads a partition, which holds it too.
    let heads = levels
        .pop()
        .unwrap_or_default()
        .into_iter()
        .map(|(id, _)| id);
    let whole = bounded(heads.collect(), |head| async move {
        let query = partition_query(tree, &head, label, "");
        query_index_fn(query).await.map_err(storage)
    });
    let wanted = |c: &IndexItem| label.is_none_or(|l| Some(l.as_str()) == c.label.as_deref());
    let mut found: Vec<IndexItem> = (levels.into_iter().flatten())
        .map(|(_, item)| item)
        .filter(wanted)
        .collect();
    found.extend(whole.await?.into_iter().flatten());
    Ok(found)
}

/// Where each vertex of `ids` read into `cache` stands in `tree`: its ancestors and its path.
fn places<'a>(
    ids: &'a [(VertexId, Path)],
    cache: &Cache,
    tree: &TreeName,
) -> HashMap<&'a VertexId, (Vec<VertexId>, Option<TreePath>)> {
    (ids.iter())
        .filter(|(id, _)| cache.vertices[id].is_some())
        .map(|(id, _)| {
            let above = cache.ancestors.get(id).and_then(|a| a.get(tree));
            let above = above.cloned().unwrap_or_default();
            let path = cache.paths.get(id).and_then(|p| p.get(tree));
            (id, (above, path.cloned()))
        })
        .collect()
}

/// The query of the out-edges of `label` in the partition `head` heads in `tree`, under `prefix`.
fn edge_query(tree: &TreeName, head: &VertexId, label: &Label, prefix: &str) -> IndexQuery {
    IndexQuery {
        index: TreeIndex::Edges,
        partition: edge_partition(tree, head, label),
        prefix: prefix.to_owned(),
    }
}

/// The out-edges of `label` from each traverser's vertex and its descendants in the path-indexed
/// `tree`, from the labels index, as [`Step::Descendants`] finds vertices: the partition a
/// start at the partition depth heads, guessed beside the read of the starts; below that depth
/// the part of its head's partition under its path; above it, its own partition and that of
/// each vertex below it down to the depth. Only the edge item the tree indexes now (`used`)
/// counts. Each source's path is cached.
async fn subtree_edges<G, GF, X, XF>(
    frontier: &[(VertexId, Path)],
    (depth, used): (usize, Direction),
    tree: &TreeName,
    label: &Label,
    get_vertices_fn: &G,
    query_index_fn: &X,
    cache: &mut Cache,
) -> Result<Vec<(EdgeAt, Path)>, GraphError>
where
    G: Fn(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
    X: Fn(IndexQuery) -> XF,
    XF: Future<Output = Result<Vec<IndexItem>, StoreError>>,
{
    let query = async |query| query_index_fn(query).await.map_err(storage);
    let starts = distinct(frontier.iter().map(|(id, _)| id));
    // Only a start whose place is not read yet needs the guess beside its read.
    let unplaced = (starts.into_iter())
        .filter(|id| !cache.ancestors.contains_key(*id))
        .collect();
    let guessed = bounded(unplaced, |start| async move {
        Ok::<_, GraphError>((start, query(edge_query(tree, start, label, "")).await?))
    });
    let placed = load_placed(cache, frontier.iter().map(|(id, _)| id), get_vertices_fn);
    let (guessed, ()) = futures_util::future::try_join(guessed, placed).await?;
    let guessed: HashMap<&VertexId, Vec<IndexItem>> = guessed.into_iter().collect();
    let places = places(frontier, cache, tree);
    let (places, guessed) = (&places, &guessed);
    let starts = distinct(frontier.iter().map(|(id, _)| id));
    let found = bounded(starts, |start| async move {
        let Some((above, path)) = places.get(start) else {
            return Ok::<_, GraphError>((start, Vec::new()));
        };
        let own = async || match guessed.get(start) {
            Some(found) => Ok(found.clone()),
            None => query(edge_query(tree, start, label, "")).await,
        };
        let found = match above.len().cmp(&depth) {
            std::cmp::Ordering::Equal => own().await?,
            // Below the partition depth: the part of its head's partition under its path.
            std::cmp::Ordering::Greater => {
                let path = (path.as_ref()).ok_or(GraphError::CorruptVertex(start.clone()))?;
                query(edge_query(tree, &above[depth], label, path.as_str())).await?
            }
            // Above it: each vertex down to the depth heads a partition of its own; a root's own
            // edges are not indexed.
            std::cmp::Ordering::Less => {
                let mut found = match above.is_empty() {
                    true => Vec::new(),
                    false => own().await?,
                };
                let levels = levels_below(tree, start, depth - above.len(), query_index_fn).await?;
                let heads = levels.into_iter().flatten().map(|(id, _)| id).collect();
                let more = bounded(heads, |head| async move {
                    query(edge_query(tree, &head, label, "")).await
                });
                found.extend(more.await?.into_iter().flatten());
                found
            }
        };
        Ok((start, found))
    });
    let mut reached: HashMap<&VertexId, Vec<EdgeWithProperties>> = HashMap::new();
    for (start, items) in found.await? {
        let mut edges = Vec::with_capacity(items.len());
        for item in items {
            let stored = EdgeItem {
                key: item.key,
                properties: item.properties,
            };
            // A second tree declaring the label indexes the in-edge item.
            // An item the tree no longer uses keeps keys from an earlier declaration.
            let on = edge_item_direction(&stored.key);
            if on != used {
                continue;
            }
            let edge = logic::edge_with_properties(on, stored)?;
            let paths = cache.paths.entry(edge.edge.source.clone()).or_default();
            paths.insert(tree.clone(), item.path);
            edges.push(edge);
        }
        reached.insert(start, edges);
    }
    let reach = |path: &Path, e: &EdgeWithProperties| {
        let path = visit(path, || Element::Edge(e.edge.clone()));
        ((e.clone(), Direction::Out), path)
    };
    Ok((frontier.iter())
        .flat_map(|(id, path)| {
            reached[id]
                .iter()
                .map(|e| reach(path, e))
                .collect::<Vec<_>>()
        })
        .collect())
}

/// Each traverser replaced by what `find` yields for its vertex from a tree index, each distinct
/// vertex asked once. The vertices found are cached with their label and properties, so a
/// later step or the terminal reads none of them.
async fn from_index<'a, F, Fut>(
    frontier: &'a [(VertexId, Path)],
    tree: &TreeName,
    cache: &mut Cache,
    find: F,
) -> Result<Vec<(VertexId, Path)>, GraphError>
where
    F: Fn(&'a VertexId) -> Fut,
    Fut: Future<Output = Result<Vec<IndexItem>, GraphError>>,
{
    let starts = distinct(frontier.iter().map(|(id, _)| id));
    let found = bounded(starts, |start| {
        let found = find(start);
        async move { Ok::<_, GraphError>((start, found.await?)) }
    });
    let mut reached: HashMap<&VertexId, Vec<VertexId>> = HashMap::new();
    for (start, items) in found.await? {
        let mut ids = Vec::with_capacity(items.len());
        for item in items {
            let (vertex, path) = logic::indexed_vertex(item)?;
            ids.push(vertex.id.clone());
            let paths = cache.paths.entry(vertex.id.clone()).or_default();
            paths.insert(tree.clone(), path);
            cache
                .vertices
                .entry(vertex.id.clone())
                .or_insert(Some(vertex));
        }
        reached.insert(start, ids);
    }
    let mut next = Vec::new();
    for (id, path) in frontier {
        let reach = |d: &VertexId| (d.clone(), visit(path, || Element::Vertex(d.clone())));
        next.extend(reached[id].iter().map(reach));
    }
    Ok(next)
}

/// One hop onto edges: every traverser is replaced by its vertex's edges. Each distinct vertex
/// is queried once per direction, however many traversers sit on it.
async fn expand<E, EF>(
    frontier: &[(VertexId, Path)],
    directions: &[Direction],
    labels: &Labels,
    in_path: EdgeInPath,
    query_edges_fn: &E,
) -> Result<Vec<(EdgeAt, Path)>, GraphError>
where
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
{
    let lookups: Vec<(&VertexId, Direction, Key)> = distinct(frontier.iter().map(|(id, _)| id))
        .into_iter()
        .flat_map(|vertex| directions.iter().map(move |direction| (vertex, *direction)))
        .flat_map(|(vertex, direction)| {
            let prefixes = labels.prefixes(direction, vertex);
            prefixes
                .into_iter()
                .map(move |prefix| (vertex, direction, prefix))
        })
        .collect();
    let queried = bounded(lookups, |(vertex, direction, prefix)| async move {
        let edges = logic::edges_under(direction, prefix, query_edges_fn).await?;
        Ok::<_, GraphError>(((vertex, direction as usize), edges))
    })
    .await?;
    // Distinct labels have disjoint prefixes, so no edge is found twice.
    let mut found: HashMap<(&VertexId, usize), Vec<EdgeWithProperties>> = HashMap::new();
    for (lookup, edges) in queried {
        let admitted = edges.into_iter().filter(|e| labels.contains(&e.edge.label));
        found.entry(lookup).or_default().extend(admitted);
    }
    let traversers = frontier.iter().flat_map(|(vertex, path)| {
        let found = &found;
        directions.iter().flat_map(move |direction| {
            (found.get(&(vertex, *direction as usize)).into_iter())
                .flatten()
                .map(move |edge| {
                    let path = match in_path {
                        EdgeInPath::Added => visit(path, || Element::Edge(edge.edge.clone())),
                        EdgeInPath::Skipped => path.clone(),
                    };
                    ((edge.clone(), *direction), path)
                })
        })
    });
    Ok(traversers.collect())
}

/// The item key of each edge of `labels` in `directions` between `vertex` and one of `others`,
/// with the direction it is read in.
fn candidates<'a>(
    vertex: &'a VertexId,
    directions: &'a [Direction],
    labels: &'a BTreeSet<Label>,
    others: &'a BTreeSet<VertexId>,
) -> impl Iterator<Item = (Key, Direction)> + 'a {
    let product = directions.iter().flat_map(move |direction| {
        (labels.iter()).flat_map(move |label| others.iter().map(move |o| (*direction, label, o)))
    });
    product.map(move |(direction, label, other)| {
        let (source, target) = match direction {
            Direction::Out => (vertex, other),
            Direction::In => (other, vertex),
        };
        let edge = Edge {
            source: source.clone(),
            label: label.clone(),
            target: target.clone(),
        };
        (edge_key(direction, &edge), direction)
    })
}

/// One hop onto the edges of `labels` between each traverser's vertex and one of `others`,
/// read by key: the candidate items not read yet in this run, each once, in batches of
/// distinct keys. A vertex's degree costs nothing.
async fn between<B, BF>(
    frontier: &[(VertexId, Path)],
    directions: &[Direction],
    labels: &BTreeSet<Label>,
    others: &BTreeSet<VertexId>,
    in_path: EdgeInPath,
    cache: &mut Cache,
    get_edges_fn: &B,
) -> Result<Vec<(EdgeAt, Path)>, GraphError>
where
    B: Fn(Vec<Key>) -> BF,
    BF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
{
    let wanted: BTreeMap<Key, Direction> = distinct(frontier.iter().map(|(id, _)| id))
        .into_iter()
        .flat_map(|vertex| candidates(vertex, directions, labels, others))
        .filter(|(key, _)| !cache.edges.contains_key(key))
        .collect();
    let keys: Vec<Key> = wanted.keys().cloned().collect();
    let batches = keys.chunks(BATCH_SIZE).map(<[_]>::to_vec).collect();
    let read = bounded(batches, get_edges_fn).await.map_err(storage)?;
    cache.edges.extend(keys.into_iter().map(|key| (key, None)));
    for item in read.into_iter().flatten() {
        // Items returned but not requested are ignored, as for vertices.
        if let Some(&direction) = wanted.get(&item.key) {
            let key = item.key.clone();
            let edge = logic::edge_with_properties(direction, item)?;
            cache.edges.insert(key, Some(edge));
        }
    }
    let mut reached = Vec::new();
    for (vertex, path) in frontier {
        for (key, direction) in candidates(vertex, directions, labels, others) {
            if let Some(Some(edge)) = cache.edges.get(&key) {
                let path = match in_path {
                    EdgeInPath::Added => visit(path, || Element::Edge(edge.edge.clone())),
                    EdgeInPath::Skipped => path.clone(),
                };
                reached.push(((edge.clone(), direction), path));
            }
        }
    }
    Ok(reached)
}

/// The label and properties of each traverser's element, in order; a vertex that does not
/// exist is left out. Vertices are read through the cache, edges carry their own.
async fn described<G, GF>(
    frontier: Frontier,
    cache: &mut Cache,
    get_vertices_fn: &G,
) -> Result<Vec<(Label, Properties)>, GraphError>
where
    G: Fn(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
{
    Ok(match frontier {
        Frontier::Vertices(ids) => {
            load(cache, ids.iter().map(|(id, _)| id), get_vertices_fn).await?;
            let vertex = |(id, _): (VertexId, Path)| cache.vertices[&id].clone();
            (ids.into_iter().filter_map(vertex))
                .map(|v| (v.label, v.properties))
                .collect()
        }
        Frontier::Edges(edges) => (edges.into_iter())
            .map(|((e, _), _)| (e.edge.label, e.properties))
            .collect(),
    })
}

/// The traversers whose vertex satisfies `keep`.
async fn filter<G, GF>(
    frontier: Vec<(VertexId, Path)>,
    cache: &mut Cache,
    get_vertices_fn: &G,
    keep: impl Fn(&Vertex) -> bool,
) -> Result<Vec<(VertexId, Path)>, GraphError>
where
    G: Fn(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
{
    load(cache, frontier.iter().map(|(id, _)| id), get_vertices_fn).await?;
    Ok(frontier
        .into_iter()
        .filter(|(id, _)| cache.vertices[id].as_ref().is_some_and(&keep))
        .collect())
}

/// Whether `vertex` passes the vertex filter `step`.
fn holds(step: &Step, label: &Label, properties: &Properties) -> bool {
    match step {
        Step::HasLabel(wanted) => label == wanted,
        Step::Has(key, value) => properties.get(key).is_some_and(|x| same_value(x, value)),
        Step::HasWhere(key, predicate) => properties.get(key).is_some_and(|x| predicate.test(x)),
        Step::HasKey(key) => properties.contains_key(key),
        Step::HasNot(key) => !properties.contains_key(key),
        step => unreachable!("{step:?} is no filter"),
    }
}

/// How many times each group comes.
fn tally<K: Ord>(groups: impl IntoIterator<Item = K>) -> BTreeMap<K, usize> {
    let mut counts = BTreeMap::new();
    for group in groups {
        *counts.entry(group).or_default() += 1;
    }
    counts
}

/// The traversers whose element has a value, stably sorted by it; the others are dropped.
fn sorted<T>(traversers: Vec<T>, value: impl Fn(&T) -> Option<Value>, order: Order) -> Vec<T> {
    let mut kept: Vec<(Value, T)> = (traversers.into_iter())
        .filter_map(|t| Some((value(&t)?, t)))
        .collect();
    kept.sort_by(|(a, _), (b, _)| match order {
        Order::Asc => a.cmp(b),
        Order::Desc => b.cmp(a),
    });
    kept.into_iter().map(|(_, t)| t).collect()
}

/// The storage closures that a run calls many times, bound once for the steps below.
struct Stores<'a, E, G, B, Q, X> {
    query_edges_fn: &'a E,
    get_vertices_fn: &'a G,
    get_edges_fn: &'a B,
    query_prefix_fn: &'a Q,
    query_index_fn: &'a X,
    trees: &'a Trees,
}

impl<E, EF, G, GF, B, BF, Q, QF, X, XF> Stores<'_, E, G, B, Q, X>
where
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    G: Fn(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
    B: Fn(Vec<Key>) -> BF,
    BF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    Q: Fn(Key) -> QF,
    QF: Future<Output = Result<Vec<Key>, StoreError>>,
    X: Fn(IndexQuery) -> XF,
    XF: Future<Output = Result<Vec<IndexItem>, StoreError>>,
{
    /// The declared `tree`; the run refuses an undeclared one before any step.
    fn declared(&self, tree: &TreeName) -> Result<&crate::domain::Tree, GraphError> {
        (self.trees.get(tree)).ok_or_else(|| GraphError::NotPathIndexed(tree.clone()))
    }

    /// One step applied to a frontier. Filters, `dedup` and `limit` keep the frontier's order
    /// (`dedup` the first traverser per element, `limit` the first n): `order` relies on it.
    async fn apply(
        &self,
        step: &Step,
        frontier: Frontier,
        cache: &mut Cache,
    ) -> Result<Frontier, GraphError> {
        let Self {
            query_edges_fn,
            get_vertices_fn,
            get_edges_fn,
            query_index_fn,
            ..
        } = *self;
        use Frontier::{Edges, Vertices};
        if frontier.is_empty() {
            return Ok(frontier);
        }
        let keep = |edges: Vec<(EdgeAt, Path)>, test: &dyn Fn(&EdgeWithProperties) -> bool| {
            Edges(edges.into_iter().filter(|((e, _), _)| test(e)).collect())
        };
        let reach = |id: VertexId, path: &Path| {
            let path = visit(path, || Element::Vertex(id.clone()));
            (id, path)
        };
        let ends = |edges: Vec<(EdgeAt, Path)>, end: fn(EdgeAt) -> VertexId| {
            Vertices(
                edges
                    .into_iter()
                    .map(|(at, path)| reach(end(at), &path))
                    .collect(),
            )
        };
        Ok(match (step, frontier) {
            (Step::Edges(directions, labels, in_path), Vertices(ids)) => {
                Edges(expand(&ids, directions, labels, *in_path, query_edges_fn).await?)
            }
            (Step::EdgesWith(directions, labels, others, in_path), Vertices(ids)) => {
                let found = between(
                    &ids,
                    directions,
                    labels,
                    others,
                    *in_path,
                    cache,
                    get_edges_fn,
                );
                Edges(found.await?)
            }
            (Step::InV, Edges(edges)) => ends(edges, |(e, _)| e.edge.target),
            (Step::OutV, Edges(edges)) => ends(edges, |(e, _)| e.edge.source),
            (Step::OtherV, Edges(edges)) => ends(edges, |(e, from)| match from {
                Direction::Out => e.edge.target,
                Direction::In => e.edge.source,
            }),
            (Step::BothV, Edges(edges)) => Vertices(
                edges
                    .into_iter()
                    .flat_map(|((e, _), path)| {
                        [e.edge.source, e.edge.target].map(|id| reach(id, &path))
                    })
                    .collect(),
            ),
            (Step::Dedup, Vertices(ids)) => {
                let mut seen = HashSet::new();
                Vertices(
                    ids.into_iter()
                        .filter(|(id, path)| seen.insert((origin(path), id.clone())))
                        .collect(),
                )
            }
            (Step::Limit(n), Vertices(ids)) => Vertices(limited(ids, *n)),
            (Step::Dedup, Edges(edges)) => {
                let mut seen = HashSet::new();
                Edges(
                    edges
                        .into_iter()
                        .filter(|((e, _), path)| seen.insert((origin(path), e.edge.clone())))
                        .collect(),
                )
            }
            (Step::Limit(n), Edges(edges)) => Edges(limited(edges, *n)),
            (Step::Union(branches), frontier) => {
                let mut found = Vec::new();
                for branch in branches {
                    let mut reached = frontier.clone();
                    for step in branch {
                        let next = self.apply(step, reached, cache);
                        reached = Box::pin(next).await?;
                    }
                    found.push(reached);
                }
                joined(found)
            }
            (Step::Where(sub), frontier) => self.sifted(sub, true, frontier, cache).await?,
            (Step::Not(sub), frontier) => self.sifted(sub, false, frontier, cache).await?,
            (Step::Order(key, order), Vertices(ids)) => {
                load(cache, ids.iter().map(|(id, _)| id), get_vertices_fn).await?;
                let value = |(id, _): &(VertexId, Path)| {
                    cache.vertices[id].as_ref()?.properties.get(key).cloned()
                };
                Vertices(sorted(ids, value, *order))
            }
            (Step::Order(key, order), Edges(edges)) => Edges(sorted(
                edges,
                |((e, _), _)| e.properties.get(key).cloned(),
                *order,
            )),
            (Step::Ancestors(tree), Vertices(ids)) => {
                load_placed(cache, ids.iter().map(|(id, _)| id), get_vertices_fn).await?;
                let mut above = Vec::new();
                for (id, path) in &ids {
                    let ancestors = cache.ancestors.get(id).and_then(|a| a.get(tree));
                    above.extend((ancestors.into_iter().flatten()).map(|a| reach(a.clone(), path)));
                }
                Vertices(above)
            }
            (Step::Nearest(tree, sub), Vertices(ids)) => {
                load_placed(cache, ids.iter().map(|(id, _)| id), get_vertices_fn).await?;
                // Each traverser's candidates: its vertex, then its ancestors nearest first.
                let chains: Vec<Vec<VertexId>> = (ids.iter())
                    .map(|(id, _)| {
                        let above = cache.ancestors.get(id).and_then(|a| a.get(tree));
                        let above = above.into_iter().flatten().rev();
                        std::iter::once(id).chain(above).cloned().collect()
                    })
                    .collect();
                let candidates = distinct(chains.iter().flatten()).into_iter();
                let candidates = Vertices(candidates.map(|id| (id.clone(), None)).collect());
                let passed = self.sifted(sub, true, candidates, cache);
                let passed: HashSet<VertexId> = (Box::pin(passed).await?.vertices().into_iter())
                    .map(|(id, _)| id)
                    .collect();
                let nearest = |((id, path), chain): ((VertexId, Path), Vec<VertexId>)| {
                    let found = chain.into_iter().find(|c| passed.contains(c))?;
                    Some(match found == id {
                        true => (id, path),
                        false => reach(found, &path),
                    })
                };
                Vertices(ids.into_iter().zip(chains).filter_map(nearest).collect())
            }
            (Step::Descendants(tree, label), Vertices(ids)) => {
                let (depth, label) = (self.declared(tree)?.partition_depth, label.as_ref());
                // A start at the partition depth heads a partition: that is read whole beside the
                // read of a start not placed yet, which tells whether it was the right guess.
                let unplaced = (distinct(ids.iter().map(|(id, _)| id)).into_iter())
                    .filter(|id| !cache.ancestors.contains_key(*id))
                    .collect();
                let guessed = bounded(unplaced, |start| async move {
                    let query = partition_query(tree, start, label, "");
                    let found = query_index_fn(query).await.map_err(storage)?;
                    Ok::<_, GraphError>((start, found))
                });
                let placed = load_placed(cache, ids.iter().map(|(id, _)| id), get_vertices_fn);
                let (guessed, ()) = futures_util::future::try_join(guessed, placed).await?;
                let guessed: HashMap<&VertexId, Vec<IndexItem>> = guessed.into_iter().collect();
                let places = places(&ids, cache, tree);
                let (places, guessed) = (&places, &guessed);
                let found = from_index(&ids, tree, cache, |start| async move {
                    let Some((above, path)) = places.get(start) else {
                        return Ok(Vec::new());
                    };
                    let mut found = match above.len().cmp(&depth) {
                        std::cmp::Ordering::Equal => match guessed.get(start) {
                            Some(found) => found.clone(),
                            None => {
                                let query = partition_query(tree, start, label, "");
                                query_index_fn(query).await.map_err(storage)?
                            }
                        },
                        // Below the partition depth: the part of its head's partition under its path.
                        std::cmp::Ordering::Greater => {
                            // A vertex with ancestors has a path.
                            let path = path
                                .as_ref()
                                .ok_or(GraphError::CorruptVertex(start.clone()))?;
                            let query = partition_query(tree, &above[depth], label, path.as_str());
                            query_index_fn(query).await.map_err(storage)?
                        }
                        std::cmp::Ordering::Less => {
                            below(tree, start, depth - above.len(), label, query_index_fn).await?
                        }
                    };
                    found.retain(|item| Some(&item.path) != path.as_ref());
                    Ok(found)
                });
                Vertices(found.await?)
            }
            (Step::Children(tree, label), Vertices(ids)) => {
                let label = label.as_ref();
                let found = from_index(&ids, tree, cache, |parent| async move {
                    let query = IndexQuery {
                        index: TreeIndex::Children,
                        partition: children_partition(tree, parent),
                        prefix: children_prefix(label),
                    };
                    query_index_fn(query).await.map_err(storage)
                });
                Vertices(found.await?)
            }
            (Step::SubtreeOutE(tree, label), Vertices(ids)) => {
                let found = subtree_edges(
                    &ids,
                    (
                        self.declared(tree)?.partition_depth,
                        self.trees.edge_item(tree, label),
                    ),
                    tree,
                    label,
                    get_vertices_fn,
                    query_index_fn,
                    cache,
                );
                Edges(found.await?)
            }
            (Step::HasId(wanted), Vertices(ids)) => Vertices(
                ids.into_iter()
                    .filter(|(id, _)| wanted.contains(id))
                    .collect(),
            ),
            (Step::SimplePath, Vertices(ids)) => Vertices(
                ids.into_iter()
                    .filter(|(_, path)| is_simple(path))
                    .collect(),
            ),
            (Step::SimplePath, Edges(edges)) => Edges(
                edges
                    .into_iter()
                    .filter(|(_, path)| is_simple(path))
                    .collect(),
            ),
            (
                Step::HasLabel(_)
                | Step::Has(..)
                | Step::HasWhere(..)
                | Step::HasKey(_)
                | Step::HasNot(_),
                frontier,
            ) => match frontier {
                Edges(edges) => keep(edges, &|e| holds(step, &e.edge.label, &e.properties)),
                Vertices(ids) => {
                    let kept = filter(ids, cache, get_vertices_fn, |v| {
                        holds(step, &v.label, &v.properties)
                    });
                    Vertices(kept.await?)
                }
            },
            (step, frontier) => unreachable!("the builder types rule out {step:?} on {frontier:?}"),
        })
    }

    /// Runs `traversal` with every storage call of its steps under one [`Limit`].
    async fn run<At, R, RF>(
        &self,
        traversal: &Traversal<At>,
        query_range_fn: R,
        track: bool,
    ) -> Result<(Frontier, Cache), GraphError>
    where
        R: Fn(KeyRange) -> RF,
        RF: Future<Output = Result<Vec<Key>, StoreError>>,
    {
        let limit = &Limit::default();
        let limited = Stores {
            query_edges_fn: &limit.on(self.query_edges_fn),
            get_vertices_fn: &limit.on(self.get_vertices_fn),
            get_edges_fn: &limit.on(self.get_edges_fn),
            query_prefix_fn: &limit.on(self.query_prefix_fn),
            query_index_fn: &limit.on(self.query_index_fn),
            trees: self.trees,
        };
        limited
            .walk(traversal, limit.on(&query_range_fn), track)
            .await
    }

    async fn walk<At, R, RF>(
        &self,
        traversal: &Traversal<At>,
        query_range_fn: R,
        track: bool,
    ) -> Result<(Frontier, Cache), GraphError>
    where
        R: Fn(KeyRange) -> RF,
        RF: Future<Output = Result<Vec<Key>, StoreError>>,
    {
        if let Some(refused) = traversal.undeclared() {
            return Err(refused);
        }
        let mut cache = Cache::default();
        let start: Vec<VertexId> = match &traversal.start {
            Start::Ids(ids) => {
                load(&mut cache, ids, self.get_vertices_fn).await?;
                ids.iter()
                    .filter(|id| cache.vertices[*id].is_some())
                    .cloned()
                    .collect()
            }
            Start::Unchecked(ids) => ids.clone(),
            // Index items are written with their vertex, so the vertices need no existence read.
            Start::Has(prefixes) => once_each(
                bounded(prefixes.clone(), self.query_prefix_fn)
                    .await
                    .map_err(storage)?
                    .into_iter()
                    .flatten()
                    .map(|k| vertex_from_index_key(&k).ok_or(GraphError::CorruptKey(k)))
                    .collect::<Result<_, _>>()?,
            ),
            Start::Range(ranges) => {
                let ranges = ranges.iter().filter(|r| !r.is_empty()).cloned().collect();
                let found = bounded(ranges, query_range_fn)
                    .await
                    .map_err(storage)?
                    .into_iter()
                    .flatten()
                    .map(|k| vertex_from_range_key(&k).ok_or(GraphError::CorruptKey(k)))
                    .collect::<Result<_, _>>()?;
                once_each(found)
            }
        };
        let track = track || traversal.needs_paths();
        let start = start.into_iter().map(|id| {
            let path = begin(&id, track);
            (id, path)
        });
        let mut frontier = Frontier::Vertices(start.collect());
        for stage in &traversal.stages {
            match stage {
                Stage::Step(step) => {
                    frontier = self.apply(step, frontier, &mut cache).await?;
                }
                Stage::Repeat { body, repeat } => {
                    let start = frontier.vertices();
                    let found = self.looped(body, repeat, start, &mut cache);
                    frontier = Frontier::Vertices(found.await?);
                }
            }
        }
        Ok((frontier, cache))
    }

    /// A repeat stage: the body applied round after round to `start`, as `repeat` says.
    async fn looped(
        &self,
        body: &[Step],
        repeat: &Repeat,
        start: Vec<(VertexId, Path)>,
        cache: &mut Cache,
    ) -> Result<Vec<(VertexId, Path)>, GraphError> {
        let mut taken = HashSet::new();
        let mut fresh = |traversers: Vec<(VertexId, Path)>| match repeat.once {
            true => (traversers.into_iter())
                .filter(|(id, _)| taken.insert(id.clone()))
                .collect(),
            false => traversers,
        };
        let mut current = fresh(start);
        let mut found = match repeat.ends {
            Ends::EmitFirst => current.clone(),
            _ => Vec::new(),
        };
        for _ in 0..repeat.rounds {
            if current.is_empty() {
                break;
            }
            let mut frontier = Frontier::Vertices(current);
            for step in body {
                frontier = self.apply(step, frontier, cache).await?;
            }
            current = fresh(frontier.vertices());
            match &repeat.ends {
                Ends::Last => {}
                Ends::Emit | Ends::EmitFirst => found.extend(current.iter().cloned()),
                Ends::Until(condition) => {
                    // An id test needs no read.
                    if condition.iter().any(|step| !matches!(step, Step::HasId(_))) {
                        load(
                            cache,
                            current.iter().map(|(id, _)| id),
                            self.get_vertices_fn,
                        )
                        .await?;
                    }
                    let done = |(id, _): &(VertexId, Path)| {
                        condition.iter().all(|step| match step {
                            Step::HasId(ids) => ids.contains(id),
                            step => cache.vertices[id]
                                .as_ref()
                                .is_some_and(|v| holds(step, &v.label, &v.properties)),
                        })
                    };
                    let (done, rest) = current.into_iter().partition(done);
                    found.extend(done);
                    current = rest;
                }
            }
        }
        Ok(match repeat.ends {
            Ends::Last => current,
            Ends::Emit | Ends::EmitFirst | Ends::Until(_) => found,
        })
    }

    /// The traversers for which `sub`, started from their element, yields something (`wanted`)
    /// or nothing (not `wanted`). One sub-traverser per distinct element (an edge with the
    /// direction it was reached in), its index as the origin of its path; all of them go through
    /// `sub` step by step, so an element whose sub-traversers are gone is decided and costs no
    /// further call.
    async fn sifted(
        &self,
        sub: &[Step],
        wanted: bool,
        frontier: Frontier,
        cache: &mut Cache,
    ) -> Result<Frontier, GraphError> {
        let (origins, firsts) = match &frontier {
            Frontier::Vertices(ids) => numbered(ids.iter().map(|(id, _)| id)),
            Frontier::Edges(edges) => {
                numbered(edges.iter().map(|((e, from), _)| (&e.edge, *from as usize)))
            }
        };
        let heads = match &frontier {
            Frontier::Vertices(ids) => Frontier::Vertices(
                (firsts.iter().enumerate())
                    .map(|(i, &at)| {
                        (
                            ids[at].0.clone(),
                            rooted(Element::Vertex(ids[at].0.clone()), i),
                        )
                    })
                    .collect(),
            ),
            Frontier::Edges(edges) => Frontier::Edges(
                (firsts.iter().enumerate())
                    .map(|(i, &at)| {
                        let edge = edges[at].0.clone();
                        let path = rooted(Element::Edge(edge.0.edge.clone()), i);
                        (edge, path)
                    })
                    .collect(),
            ),
        };
        let mut reached = heads;
        for step in sub {
            if reached.is_empty() {
                break;
            }
            reached = Box::pin(self.apply(step, reached, cache)).await?;
        }
        let reached: HashSet<usize> = reached.origins();
        let mut keep = origins.into_iter().map(|o| reached.contains(&o) == wanted);
        Ok(match frontier {
            Frontier::Vertices(ids) => {
                Frontier::Vertices(ids.into_iter().filter(|_| keep.next().unwrap()).collect())
            }
            Frontier::Edges(edges) => {
                Frontier::Edges(edges.into_iter().filter(|_| keep.next().unwrap()).collect())
            }
        })
    }
}

/// The traversers of all `parts`, which are of one kind unless empty.
fn joined(parts: Vec<Frontier>) -> Frontier {
    let mut parts = parts.into_iter().filter(|part| !part.is_empty());
    let mut all = parts.next().unwrap_or(Frontier::Vertices(Vec::new()));
    for part in parts {
        match (&mut all, part) {
            (Frontier::Vertices(all), Frontier::Vertices(more)) => all.extend(more),
            (Frontier::Edges(all), Frontier::Edges(more)) => all.extend(more),
            _ => unreachable!("the builder types make all branches end on one kind"),
        }
    }
    all
}

/// Numbers distinct keys in order of first appearance: each key's number, and where each
/// number first appears.
fn numbered<K: Eq + std::hash::Hash>(keys: impl Iterator<Item = K>) -> (Vec<usize>, Vec<usize>) {
    let (mut index, mut firsts) = (HashMap::new(), Vec::new());
    let numbers = (keys.enumerate())
        .map(|(at, key)| {
            *index.entry(key).or_insert_with(|| {
                firsts.push(at);
                firsts.len() - 1
            })
        })
        .collect();
    (numbers, firsts)
}

/// `ids` without repeats: a vertex mid-migration can be in an old and a new shard layout.
fn once_each(mut ids: Vec<VertexId>) -> Vec<VertexId> {
    let mut seen = BTreeSet::new();
    ids.retain(|id| seen.insert(id.clone()));
    ids
}

/// Runs `traversal` and returns the ids of the vertices it ends on. `query_edges_fn` is the
/// storage closure of `logic::edges`; `get_vertices_fn` takes at most 100 distinct vertex
/// keys and returns the records of those that exist, each with its key; `get_edges_fn` takes at
/// most 100 distinct edge item keys and returns the items that exist, for hops by key. All
/// three are called many times, never with no key. `query_prefix_fn` returns every key under a prefix: for an index
/// start. `query_range_fn` returns every key of a [`KeyRange`], called once per shard, for a
/// range start.
pub async fn ids<E, EF, G, GF, B, BF, Q, QF, X, XF, R, RF>(
    traversal: &Traversal,
    query_edges_fn: E,
    get_vertices_fn: G,
    get_edges_fn: B,
    query_prefix_fn: Q,
    query_index_fn: X,
    query_range_fn: R,
) -> Result<Vec<VertexId>, GraphError>
where
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    G: Fn(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
    B: Fn(Vec<Key>) -> BF,
    BF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    Q: Fn(Key) -> QF,
    QF: Future<Output = Result<Vec<Key>, StoreError>>,
    X: Fn(IndexQuery) -> XF,
    XF: Future<Output = Result<Vec<IndexItem>, StoreError>>,
    R: Fn(KeyRange) -> RF,
    RF: Future<Output = Result<Vec<Key>, StoreError>>,
{
    let stores = Stores {
        query_edges_fn: &query_edges_fn,
        get_vertices_fn: &get_vertices_fn,
        get_edges_fn: &get_edges_fn,
        query_prefix_fn: &query_prefix_fn,
        query_index_fn: &query_index_fn,
        trees: &traversal.trees,
    };
    let (found, _) = stores.run(traversal, query_range_fn, false).await?;
    Ok(found.vertices().into_iter().map(|(id, _)| id).collect())
}

/// Like [`ids`], but returns the vertices with their labels and properties.
pub async fn vertices<E, EF, G, GF, B, BF, Q, QF, X, XF, R, RF>(
    traversal: &Traversal,
    query_edges_fn: E,
    get_vertices_fn: G,
    get_edges_fn: B,
    query_prefix_fn: Q,
    query_index_fn: X,
    query_range_fn: R,
) -> Result<Vec<Vertex>, GraphError>
where
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    G: Fn(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
    B: Fn(Vec<Key>) -> BF,
    BF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    Q: Fn(Key) -> QF,
    QF: Future<Output = Result<Vec<Key>, StoreError>>,
    X: Fn(IndexQuery) -> XF,
    XF: Future<Output = Result<Vec<IndexItem>, StoreError>>,
    R: Fn(KeyRange) -> RF,
    RF: Future<Output = Result<Vec<Key>, StoreError>>,
{
    let stores = Stores {
        query_edges_fn: &query_edges_fn,
        get_vertices_fn: &get_vertices_fn,
        get_edges_fn: &get_edges_fn,
        query_prefix_fn: &query_prefix_fn,
        query_index_fn: &query_index_fn,
        trees: &traversal.trees,
    };
    let (found, mut cache) = stores.run(traversal, query_range_fn, false).await?;
    let found = found.vertices();
    load(&mut cache, found.iter().map(|(id, _)| id), &get_vertices_fn).await?;
    Ok(found
        .iter()
        .filter_map(|(id, _)| cache.vertices[id].clone())
        .collect())
}

/// Like [`ids`], for a traversal ending on edges: returns the edges with their properties,
/// which arrived with them, so no storage call is added.
pub async fn edges<E, EF, G, GF, B, BF, Q, QF, X, XF, R, RF>(
    traversal: &Traversal<OnEdge>,
    query_edges_fn: E,
    get_vertices_fn: G,
    get_edges_fn: B,
    query_prefix_fn: Q,
    query_index_fn: X,
    query_range_fn: R,
) -> Result<Vec<EdgeWithProperties>, GraphError>
where
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    G: Fn(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
    B: Fn(Vec<Key>) -> BF,
    BF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    Q: Fn(Key) -> QF,
    QF: Future<Output = Result<Vec<Key>, StoreError>>,
    X: Fn(IndexQuery) -> XF,
    XF: Future<Output = Result<Vec<IndexItem>, StoreError>>,
    R: Fn(KeyRange) -> RF,
    RF: Future<Output = Result<Vec<Key>, StoreError>>,
{
    let found = edges_with_paths(
        traversal,
        query_edges_fn,
        get_vertices_fn,
        get_edges_fn,
        query_prefix_fn,
        query_index_fn,
        query_range_fn,
    );
    Ok(found.await?.into_iter().map(|(edge, _)| edge).collect())
}

/// Like [`edges`], each edge with its source's path in the tree whose path index declares its
/// label, where the run learnt it: from [`Traversal::subtree_out_e`], or from a read of the
/// source; `None` otherwise.
/// No storage call is added.
pub async fn edges_with_paths<E, EF, G, GF, B, BF, Q, QF, X, XF, R, RF>(
    traversal: &Traversal<OnEdge>,
    query_edges_fn: E,
    get_vertices_fn: G,
    get_edges_fn: B,
    query_prefix_fn: Q,
    query_index_fn: X,
    query_range_fn: R,
) -> Result<Vec<(EdgeWithProperties, Option<TreePath>)>, GraphError>
where
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    G: Fn(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
    B: Fn(Vec<Key>) -> BF,
    BF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    Q: Fn(Key) -> QF,
    QF: Future<Output = Result<Vec<Key>, StoreError>>,
    X: Fn(IndexQuery) -> XF,
    XF: Future<Output = Result<Vec<IndexItem>, StoreError>>,
    R: Fn(KeyRange) -> RF,
    RF: Future<Output = Result<Vec<Key>, StoreError>>,
{
    let stores = Stores {
        query_edges_fn: &query_edges_fn,
        get_vertices_fn: &get_vertices_fn,
        get_edges_fn: &get_edges_fn,
        query_prefix_fn: &query_prefix_fn,
        query_index_fn: &query_index_fn,
        trees: &traversal.trees,
    };
    let (found, cache) = stores.run(traversal, query_range_fn, false).await?;
    Ok((found.edges().into_iter())
        .map(|((edge, _), _)| {
            // The path in the first tree declaring the label that placed the source.
            let paths = cache.paths.get(&edge.edge.source);
            let mut trees = traversal.trees.of_edge_label(&edge.edge.label);
            let path = trees.find_map(|(name, _)| paths?.get(name)).cloned();
            (edge, path)
        })
        .collect())
}

/// Like [`ids`], for vertex and edge traversals alike: returns the path of each traverser,
/// the elements it visited from its start, as Gremlin's `path()`. A step that moves a
/// traverser adds the element it reaches (`out` the vertex, `out_e` the edge); filters,
/// `dedup` and `limit` add nothing. Tracking paths adds no storage call.
pub async fn paths<At, E, EF, G, GF, B, BF, Q, QF, X, XF, R, RF>(
    traversal: &Traversal<At>,
    query_edges_fn: E,
    get_vertices_fn: G,
    get_edges_fn: B,
    query_prefix_fn: Q,
    query_index_fn: X,
    query_range_fn: R,
) -> Result<Vec<Vec<Element>>, GraphError>
where
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    G: Fn(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
    B: Fn(Vec<Key>) -> BF,
    BF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    Q: Fn(Key) -> QF,
    QF: Future<Output = Result<Vec<Key>, StoreError>>,
    X: Fn(IndexQuery) -> XF,
    XF: Future<Output = Result<Vec<IndexItem>, StoreError>>,
    R: Fn(KeyRange) -> RF,
    RF: Future<Output = Result<Vec<Key>, StoreError>>,
{
    let stores = Stores {
        query_edges_fn: &query_edges_fn,
        get_vertices_fn: &get_vertices_fn,
        get_edges_fn: &get_edges_fn,
        query_prefix_fn: &query_prefix_fn,
        query_index_fn: &query_index_fn,
        trees: &traversal.trees,
    };
    let (found, _) = stores.run(traversal, query_range_fn, true).await?;
    Ok(found.paths())
}

/// Like [`ids`], for vertex and edge traversals alike: the number of traversers, as
/// Gremlin's `count()`. It reads no vertex that no step needs.
pub async fn count<At, E, EF, G, GF, B, BF, Q, QF, X, XF, R, RF>(
    traversal: &Traversal<At>,
    query_edges_fn: E,
    get_vertices_fn: G,
    get_edges_fn: B,
    query_prefix_fn: Q,
    query_index_fn: X,
    query_range_fn: R,
) -> Result<usize, GraphError>
where
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    G: Fn(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
    B: Fn(Vec<Key>) -> BF,
    BF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    Q: Fn(Key) -> QF,
    QF: Future<Output = Result<Vec<Key>, StoreError>>,
    X: Fn(IndexQuery) -> XF,
    XF: Future<Output = Result<Vec<IndexItem>, StoreError>>,
    R: Fn(KeyRange) -> RF,
    RF: Future<Output = Result<Vec<Key>, StoreError>>,
{
    let stores = Stores {
        query_edges_fn: &query_edges_fn,
        get_vertices_fn: &get_vertices_fn,
        get_edges_fn: &get_edges_fn,
        query_prefix_fn: &query_prefix_fn,
        query_index_fn: &query_index_fn,
        trees: &traversal.trees,
    };
    let (found, _) = stores.run(traversal, query_range_fn, false).await?;
    Ok(found.len())
}

/// Like [`ids`], for vertex and edge traversals alike: the value of the property `key` of each
/// traverser's element, as Gremlin's `values(key)`: a bag, in the traversers' order (so
/// specified after [`Traversal::order`]). An element without the key, or a vertex that does
/// not exist, contributes nothing. Vertices are read once per run; edges need no read.
#[allow(clippy::too_many_arguments)]
pub async fn values<At, E, EF, G, GF, B, BF, Q, QF, X, XF, R, RF>(
    traversal: &Traversal<At>,
    key: &PropertyKey,
    query_edges_fn: E,
    get_vertices_fn: G,
    get_edges_fn: B,
    query_prefix_fn: Q,
    query_index_fn: X,
    query_range_fn: R,
) -> Result<Vec<Value>, GraphError>
where
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    G: Fn(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
    B: Fn(Vec<Key>) -> BF,
    BF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    Q: Fn(Key) -> QF,
    QF: Future<Output = Result<Vec<Key>, StoreError>>,
    X: Fn(IndexQuery) -> XF,
    XF: Future<Output = Result<Vec<IndexItem>, StoreError>>,
    R: Fn(KeyRange) -> RF,
    RF: Future<Output = Result<Vec<Key>, StoreError>>,
{
    let stores = Stores {
        query_edges_fn: &query_edges_fn,
        get_vertices_fn: &get_vertices_fn,
        get_edges_fn: &get_edges_fn,
        query_prefix_fn: &query_prefix_fn,
        query_index_fn: &query_index_fn,
        trees: &traversal.trees,
    };
    let (found, mut cache) = stores.run(traversal, query_range_fn, false).await?;
    let found = described(found, &mut cache, &get_vertices_fn).await?;
    Ok(found
        .into_iter()
        .filter_map(|(_, mut properties)| properties.remove(key))
        .collect())
}

/// Like [`values`] for several keys: one row per traverser whose element exists, holding
/// the value of each of `keys` in turn, `None` where the element lacks it.
#[allow(clippy::too_many_arguments)]
pub async fn value_rows<At, E, EF, G, GF, B, BF, Q, QF, X, XF, R, RF>(
    traversal: &Traversal<At>,
    keys: &[PropertyKey],
    query_edges_fn: E,
    get_vertices_fn: G,
    get_edges_fn: B,
    query_prefix_fn: Q,
    query_index_fn: X,
    query_range_fn: R,
) -> Result<Vec<Vec<Option<Value>>>, GraphError>
where
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    G: Fn(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
    B: Fn(Vec<Key>) -> BF,
    BF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    Q: Fn(Key) -> QF,
    QF: Future<Output = Result<Vec<Key>, StoreError>>,
    X: Fn(IndexQuery) -> XF,
    XF: Future<Output = Result<Vec<IndexItem>, StoreError>>,
    R: Fn(KeyRange) -> RF,
    RF: Future<Output = Result<Vec<Key>, StoreError>>,
{
    let stores = Stores {
        query_edges_fn: &query_edges_fn,
        get_vertices_fn: &get_vertices_fn,
        get_edges_fn: &get_edges_fn,
        query_prefix_fn: &query_prefix_fn,
        query_index_fn: &query_index_fn,
        trees: &traversal.trees,
    };
    let (found, mut cache) = stores.run(traversal, query_range_fn, false).await?;
    let found = described(found, &mut cache, &get_vertices_fn).await?;
    let row = |(_, properties): (Label, Properties)| {
        keys.iter()
            .map(|key| properties.get(key).cloned())
            .collect()
    };
    Ok(found.into_iter().map(row).collect())
}

/// Like [`ids`], for vertex and edge traversals alike: how many traversers end on each
/// element, as Gremlin's `groupCount()`. Reads no vertex that no step needs. The elements with
/// the most traversers are a sort of the result away.
pub async fn group_count<At, E, EF, G, GF, B, BF, Q, QF, X, XF, R, RF>(
    traversal: &Traversal<At>,
    query_edges_fn: E,
    get_vertices_fn: G,
    get_edges_fn: B,
    query_prefix_fn: Q,
    query_index_fn: X,
    query_range_fn: R,
) -> Result<BTreeMap<Element, usize>, GraphError>
where
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    G: Fn(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
    B: Fn(Vec<Key>) -> BF,
    BF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    Q: Fn(Key) -> QF,
    QF: Future<Output = Result<Vec<Key>, StoreError>>,
    X: Fn(IndexQuery) -> XF,
    XF: Future<Output = Result<Vec<IndexItem>, StoreError>>,
    R: Fn(KeyRange) -> RF,
    RF: Future<Output = Result<Vec<Key>, StoreError>>,
{
    let stores = Stores {
        query_edges_fn: &query_edges_fn,
        get_vertices_fn: &get_vertices_fn,
        get_edges_fn: &get_edges_fn,
        query_prefix_fn: &query_prefix_fn,
        query_index_fn: &query_index_fn,
        trees: &traversal.trees,
    };
    let (found, _) = stores.run(traversal, query_range_fn, false).await?;
    let groups: Vec<Element> = match found {
        Frontier::Vertices(ids) => ids.into_iter().map(|(id, _)| Element::Vertex(id)).collect(),
        Frontier::Edges(edges) => (edges.into_iter())
            .map(|((e, _), _)| Element::Edge(e.edge))
            .collect(),
    };
    Ok(tally(groups))
}

/// Like [`group_count`], grouped by the label of the traversers' elements, as
/// `groupCount().by(label)`. A vertex that does not exist is not counted. Vertices are read
/// once per run; edges need no read.
pub async fn group_count_by_label<At, E, EF, G, GF, B, BF, Q, QF, X, XF, R, RF>(
    traversal: &Traversal<At>,
    query_edges_fn: E,
    get_vertices_fn: G,
    get_edges_fn: B,
    query_prefix_fn: Q,
    query_index_fn: X,
    query_range_fn: R,
) -> Result<BTreeMap<Label, usize>, GraphError>
where
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    G: Fn(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
    B: Fn(Vec<Key>) -> BF,
    BF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    Q: Fn(Key) -> QF,
    QF: Future<Output = Result<Vec<Key>, StoreError>>,
    X: Fn(IndexQuery) -> XF,
    XF: Future<Output = Result<Vec<IndexItem>, StoreError>>,
    R: Fn(KeyRange) -> RF,
    RF: Future<Output = Result<Vec<Key>, StoreError>>,
{
    let stores = Stores {
        query_edges_fn: &query_edges_fn,
        get_vertices_fn: &get_vertices_fn,
        get_edges_fn: &get_edges_fn,
        query_prefix_fn: &query_prefix_fn,
        query_index_fn: &query_index_fn,
        trees: &traversal.trees,
    };
    let (found, mut cache) = stores.run(traversal, query_range_fn, false).await?;
    let found = described(found, &mut cache, &get_vertices_fn).await?;
    let groups = found.into_iter().map(|(label, _)| label);
    Ok(tally(groups))
}

/// Like [`group_count`], grouped by the value of the property `key`, as
/// `groupCount().by(key)`. An element without the key is not counted.
#[allow(clippy::too_many_arguments)]
pub async fn group_count_by<At, E, EF, G, GF, B, BF, Q, QF, X, XF, R, RF>(
    traversal: &Traversal<At>,
    key: &PropertyKey,
    query_edges_fn: E,
    get_vertices_fn: G,
    get_edges_fn: B,
    query_prefix_fn: Q,
    query_index_fn: X,
    query_range_fn: R,
) -> Result<BTreeMap<Value, usize>, GraphError>
where
    E: Fn(Key) -> EF,
    EF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    G: Fn(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, Record)>, StoreError>>,
    B: Fn(Vec<Key>) -> BF,
    BF: Future<Output = Result<Vec<EdgeItem>, StoreError>>,
    Q: Fn(Key) -> QF,
    QF: Future<Output = Result<Vec<Key>, StoreError>>,
    X: Fn(IndexQuery) -> XF,
    XF: Future<Output = Result<Vec<IndexItem>, StoreError>>,
    R: Fn(KeyRange) -> RF,
    RF: Future<Output = Result<Vec<Key>, StoreError>>,
{
    let stores = Stores {
        query_edges_fn: &query_edges_fn,
        get_vertices_fn: &get_vertices_fn,
        get_edges_fn: &get_edges_fn,
        query_prefix_fn: &query_prefix_fn,
        query_index_fn: &query_index_fn,
        trees: &traversal.trees,
    };
    let (found, mut cache) = stores.run(traversal, query_range_fn, false).await?;
    let found = described(found, &mut cache, &get_vertices_fn).await?;
    let groups = (found.into_iter()).filter_map(|(_, mut properties)| properties.remove(key));
    Ok(tally(groups))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::{Cell, RefCell};
    use std::collections::{BTreeMap, BTreeSet};

    use crate::domain::{Edge, IndexKind};
    use crate::keys::{Place, edge_key, vertex_key};

    /// The fixture graph, counting storage calls.
    ///
    /// People alice (age 42), bob (age 30), carol (age 42) and eve; robot dave (no properties).
    /// alice knows bob (since 2019) and carol (since 2021, close); bob knows dave (since 2022);
    /// carol knows dave (since the text "2020"); alice likes dave (no properties);
    /// eve knows eve (since 2020).
    /// Apart from them, a cycle of people without properties: fay knows gus, gus knows hal,
    /// hal knows fay (no edge properties).
    /// Apart from all of them, labels sharing a prefix: site ivy has_site jon, has_ kim, has lou
    /// and hasx lou (sites without properties, edges without properties).
    struct Store {
        items: BTreeMap<Key, Item>,
        /// Prefix queries, for edges, the value index and the tree indexes alike.
        queries: Cell<usize>,
        /// Vertices read, one per key of a batch.
        gets: Cell<usize>,
        /// The size of each batch read, in call order.
        batches: RefCell<Vec<usize>>,
        /// The size of each batch read of edge items, in call order.
        edge_batches: RefCell<Vec<usize>>,
        ranges: Cell<usize>,
    }

    // Test-sized stores: a vertex item's size does not matter here.
    #[allow(clippy::large_enum_variant)]
    enum Item {
        Vertex(Record),
        Edge(BTreeMap<String, Value>),
        Index,
        /// A vertex's membership item in org, as the path index reads it.
        Member {
            label: String,
            properties: BTreeMap<String, Value>,
            keys: crate::keys::IndexKeys,
        },
    }

    fn v(id: &str) -> VertexId {
        VertexId::parse(id).unwrap()
    }

    fn label(name: &str) -> Label {
        Label::parse(name).unwrap()
    }

    impl Store {
        fn new() -> Self {
            let mut items = BTreeMap::new();
            let vertices = [
                ("alice", "person", Some(42)),
                ("bob", "person", Some(30)),
                ("carol", "person", Some(42)),
                ("eve", "person", None),
                ("dave", "robot", None),
                ("fay", "person", None),
                ("gus", "person", None),
                ("hal", "person", None),
                ("ivy", "site", None),
                ("jon", "site", None),
                ("kim", "site", None),
                ("lou", "site", None),
            ];
            for (id, label, age) in vertices {
                let record = Record {
                    label: label.into(),
                    properties: age
                        .map(|a| ("age".to_owned(), Value::Int(a)))
                        .into_iter()
                        .collect(),
                    degree: 0,
                    revision: 0,
                    born: String::new(),
                    trees: BTreeMap::new(),
                };
                items.insert(vertex_key(&v(id)), Item::Vertex(record));
            }
            let since = |year| ("since".to_owned(), Value::Int(year));
            let edges = [
                ("alice", "knows", "bob", vec![since(2019)]),
                (
                    "alice",
                    "knows",
                    "carol",
                    vec![since(2021), ("close".to_owned(), Value::Bool(true))],
                ),
                ("bob", "knows", "dave", vec![since(2022)]),
                (
                    "carol",
                    "knows",
                    "dave",
                    vec![("since".to_owned(), Value::Str("2020".into()))],
                ),
                ("alice", "likes", "dave", vec![]),
                ("eve", "knows", "eve", vec![since(2020)]),
                ("fay", "knows", "gus", vec![]),
                ("gus", "knows", "hal", vec![]),
                ("hal", "knows", "fay", vec![]),
                ("ivy", "has_site", "jon", vec![]),
                ("ivy", "has_", "kim", vec![]),
                ("ivy", "has", "lou", vec![]),
                ("ivy", "hasx", "lou", vec![]),
            ];
            for (source, name, target, properties) in edges {
                let edge = Edge {
                    source: v(source),
                    label: label(name),
                    target: v(target),
                };
                let properties: BTreeMap<String, Value> = properties.into_iter().collect();
                items.insert(
                    edge_key(Direction::Out, &edge),
                    Item::Edge(properties.clone()),
                );
                items.insert(edge_key(Direction::In, &edge), Item::Edge(properties));
            }
            Self {
                items,
                queries: Cell::new(0),
                gets: Cell::new(0),
                batches: RefCell::new(Vec::new()),
                edge_batches: RefCell::new(Vec::new()),
                ranges: Cell::new(0),
            }
        }

        fn under(&self, prefix: &Key) -> impl Iterator<Item = (&Key, &Item)> {
            (self.items.iter()).filter(|(k, _)| k.pk == prefix.pk && k.sk.starts_with(&prefix.sk))
        }

        async fn query(&self, prefix: Key) -> Result<Vec<Key>, StoreError> {
            self.queries.set(self.queries.get() + 1);
            Ok(self.under(&prefix).map(|(k, _)| k.clone()).collect())
        }

        /// Reads the membership items as the GSIs hold them.
        async fn query_index(&self, query: IndexQuery) -> Result<Vec<IndexItem>, StoreError> {
            self.queries.set(self.queries.get() + 1);
            let member = |(key, item): (&Key, &Item)| {
                let Item::Member {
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
            };
            Ok(self.items.iter().filter_map(member).collect())
        }

        /// Puts `id`'s membership item in org at `path` under `ancestors` (root first), as an
        /// attach writes it with one index partition per root, and returns the path.
        fn place_member(
            &mut self,
            id: &str,
            kind: &str,
            ancestors: &[&str],
            path: String,
            properties: &BTreeMap<String, Value>,
        ) -> Option<crate::keys::TreePath> {
            let (Some(root), Some(parent)) = (ancestors.first(), ancestors.last()) else {
                return None;
            };
            let path = crate::keys::TreePath::parse(&path).unwrap();
            let keys = crate::keys::IndexKeys {
                path: path.clone(),
                subtree: crate::keys::subtree_partition(&org(), &v(root)),
                labels: crate::keys::label_partition(&org(), &v(root), &label(kind)),
                children: crate::keys::children_partition(&org(), &v(parent)),
                sibling: crate::keys::children_sort(&label(kind), &v(id)),
            };
            let item = Item::Member {
                label: kind.into(),
                properties: properties.clone(),
                keys,
            };
            self.items
                .insert(crate::keys::membership_key(&org(), &v(id)), item);
            Some(path)
        }

        async fn query_edges(&self, prefix: Key) -> Result<Vec<EdgeItem>, StoreError> {
            self.queries.set(self.queries.get() + 1);
            let edge = |(key, item): (&Key, &Item)| match item {
                Item::Edge(properties) => Some(EdgeItem {
                    key: key.clone(),
                    properties: properties.clone(),
                }),
                _ => None,
            };
            Ok(self.under(&prefix).filter_map(edge).collect())
        }

        /// Refuses what BatchGetItem refuses: no key, more than 100, or a key twice.
        async fn get(&self, keys: Vec<Key>) -> Result<Vec<(Key, Record)>, StoreError> {
            assert!((1..=100).contains(&keys.len()), "{} keys", keys.len());
            let distinct: BTreeSet<&Key> = keys.iter().collect();
            assert_eq!(distinct.len(), keys.len(), "a key twice in {keys:?}");
            self.gets.set(self.gets.get() + keys.len());
            self.batches.borrow_mut().push(keys.len());
            let vertex = |key: Key| match self.items.get(&key) {
                Some(Item::Vertex(record)) => Some((key, record.clone())),
                _ => None,
            };
            Ok(keys.into_iter().filter_map(vertex).collect())
        }

        /// Refuses what BatchGetItem refuses, as `get` does.
        async fn get_edges(&self, keys: Vec<Key>) -> Result<Vec<EdgeItem>, StoreError> {
            assert!((1..=100).contains(&keys.len()), "{} keys", keys.len());
            let distinct: BTreeSet<&Key> = keys.iter().collect();
            assert_eq!(distinct.len(), keys.len(), "a key twice in {keys:?}");
            self.edge_batches.borrow_mut().push(keys.len());
            let edge = |key: Key| match self.items.get(&key) {
                Some(Item::Edge(properties)) => Some(EdgeItem {
                    key,
                    properties: properties.clone(),
                }),
                _ => None,
            };
            Ok(keys.into_iter().filter_map(edge).collect())
        }

        async fn range(&self, range: KeyRange) -> Result<Vec<Key>, StoreError> {
            self.ranges.set(self.ranges.get() + 1);
            Ok(self
                .items
                .keys()
                .filter(|k| k.pk == range.pk)
                .filter(|k| range.from.as_ref().is_none_or(|from| k.sk >= *from))
                .filter(|k| range.to.as_ref().is_none_or(|to| k.sk <= *to))
                .cloned()
                .collect())
        }

        /// The ids the traversal ends on, sorted: result order is unspecified.
        async fn ids(&self, traversal: Traversal) -> Vec<String> {
            let mut found = self.ordered_ids(traversal).await;
            found.sort();
            found
        }

        /// The ids the traversal ends on, as returned: for traversals that end in order.
        async fn ordered_ids(&self, traversal: Traversal) -> Vec<String> {
            let found = ids(
                &traversal.indexed(&org_indexed()),
                |k| self.query_edges(k),
                |keys| self.get(keys),
                |keys| self.get_edges(keys),
                |k| self.query(k),
                |q| self.query_index(q),
                |r| self.range(r),
            )
            .await
            .unwrap();
            found.iter().map(|id| id.as_str().to_owned()).collect()
        }

        /// The edges the traversal ends on, with their properties, sorted by edge.
        async fn edges(&self, traversal: Traversal<OnEdge>) -> Vec<EdgeWithProperties> {
            let mut found = self.ordered_edges(traversal).await;
            found.sort_by(|a, b| a.edge.cmp(&b.edge));
            found
        }

        /// The edges the traversal ends on, as returned: for traversals that end in order.
        async fn ordered_edges(&self, traversal: Traversal<OnEdge>) -> Vec<EdgeWithProperties> {
            let found = edges(
                &traversal.indexed(&org_indexed()),
                |k| self.query_edges(k),
                |keys| self.get(keys),
                |keys| self.get_edges(keys),
                |k| self.query(k),
                |q| self.query_index(q),
                |r| self.range(r),
            )
            .await;
            found.unwrap()
        }

        /// The edges the traversal ends on, as "source label target", as returned.
        async fn ordered_edge_names(&self, traversal: Traversal<OnEdge>) -> Vec<String> {
            let found = self.ordered_edges(traversal).await;
            found.iter().map(|e| edge_name(&e.edge)).collect()
        }

        /// The edges the traversal ends on, as "source label target", sorted.
        async fn edge_names(&self, traversal: Traversal<OnEdge>) -> Vec<String> {
            let found = self.edges(traversal).await;
            let mut found: Vec<String> = found.iter().map(|e| edge_name(&e.edge)).collect();
            found.sort();
            found
        }

        /// The paths of the traversers, as "alice > alice knows bob > bob", sorted.
        async fn paths<At>(&self, traversal: Traversal<At>) -> Vec<String> {
            let found = paths(
                &traversal.indexed(&org_indexed()),
                |k| self.query_edges(k),
                |keys| self.get(keys),
                |keys| self.get_edges(keys),
                |k| self.query(k),
                |q| self.query_index(q),
                |r| self.range(r),
            )
            .await
            .unwrap();
            let name = |element: &Element| match element {
                Element::Vertex(id) => id.as_str().to_owned(),
                Element::Edge(edge) => edge_name(edge),
            };
            let path = |p: &Vec<Element>| p.iter().map(name).collect::<Vec<_>>().join(" > ");
            let mut found: Vec<String> = found.iter().map(path).collect();
            found.sort();
            found
        }
    }

    fn edge_name(edge: &Edge) -> String {
        let Edge {
            source,
            label,
            target,
        } = edge;
        format!("{} {} {}", source.as_str(), label.as_str(), target.as_str())
    }

    fn start(ids: &[&str]) -> Traversal {
        Traversal::v(ids.iter().map(|id| v(id)))
    }

    #[tokio::test]
    async fn a_start_keeps_the_vertices_that_exist() {
        let store = Store::new();
        assert_eq!(
            store.ids(start(&["alice", "ghost", "dave"])).await,
            vec!["alice", "dave"]
        );
    }

    /// Given alice knows bob and carol and likes dave, when out is taken with and without a label,
    /// then the label narrows it.
    #[tokio::test]
    async fn out_follows_outgoing_edges() {
        let store = Store::new();
        assert_eq!(
            store.ids(start(&["alice"]).out(label("knows"))).await,
            vec!["bob", "carol"]
        );
        assert_eq!(
            store.ids(start(&["alice"]).out(None)).await,
            vec!["bob", "carol", "dave"]
        );
        assert_eq!(
            store.ids(start(&["dave"]).out(None)).await,
            Vec::<String>::new()
        );
    }

    /// Given alice exists and ghost does not, when both are started from unchecked, then nothing
    /// is read at the start and ghost flows on: ids and paths return it, a hop finds no edges for
    /// it, and a vertex filter or the vertices terminal drops it.
    #[tokio::test]
    async fn an_unchecked_start_reads_nothing_and_keeps_unknown_ids() {
        let unchecked = || Traversal::v_unchecked([v("alice"), v("ghost")]);
        let store = Store::new();
        assert_eq!(store.ids(unchecked()).await, vec!["alice", "ghost"]);
        assert_eq!((store.gets.get(), store.queries.get()), (0, 0));
        assert_eq!(store.paths(unchecked()).await, vec!["alice", "ghost"]);

        let store = Store::new();
        assert_eq!(
            store.ids(unchecked().out(knows())).await,
            vec!["bob", "carol"]
        );
        assert_eq!((store.gets.get(), store.queries.get()), (0, 2));

        let store = Store::new();
        let people = unchecked().has_label(label("person"));
        assert_eq!(store.ids(people).await, vec!["alice"]);
        assert_eq!(store.gets.get(), 2);
        let found = vertices(
            &unchecked(),
            |k| store.query_edges(k),
            |keys| store.get(keys),
            |keys| store.get_edges(keys),
            |k| store.query(k),
            no_tree_index,
            |r| store.range(r),
        )
        .await
        .unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].id, v("alice"));
    }

    /// Given alice knows bob and carol and likes dave, when out takes the labels knows and likes,
    /// knows listed twice, then each neighbour comes back once, at one query per distinct label;
    /// no label at all follows no edge and makes no query.
    #[tokio::test]
    async fn a_hop_follows_a_set_of_labels_each_once() {
        let store = Store::new();
        let twice = Labels::any_of([knows(), label("likes"), knows()]);
        assert_eq!(
            store.ids(start(&["alice"]).out(twice.clone())).await,
            vec!["bob", "carol", "dave"]
        );
        assert_eq!((store.gets.get(), store.queries.get()), (1, 2));
        assert_eq!(
            store.edge_names(start(&["dave"]).in_e(twice.clone())).await,
            vec!["alice likes dave", "bob knows dave", "carol knows dave"]
        );
        assert_eq!(
            store.paths(start(&["alice"]).out(twice)).await,
            vec!["alice > bob", "alice > carol", "alice > dave"]
        );

        let store = Store::new();
        assert_eq!(
            store.ids(start(&["alice"]).out(Labels::any_of([]))).await,
            Vec::<String>::new()
        );
        assert_eq!((store.gets.get(), store.queries.get()), (1, 0));
    }

    /// Given ivy has_site jon, has_ kim, has lou and hasx lou, when out takes the prefix has_,
    /// then jon and kim come back, has_ itself included, from one query and no vertex read
    /// beyond the start; in from jon finds ivy the same way.
    #[tokio::test]
    async fn a_label_prefix_follows_exactly_the_labels_starting_with_it() {
        let store = Store::new();
        let has = || Labels::prefix(label("has_"));
        assert_eq!(
            store.ids(start(&["ivy"]).out(has())).await,
            vec!["jon", "kim"]
        );
        assert_eq!((store.gets.get(), store.queries.get()), (1, 1));
        assert_eq!(
            store.edge_names(start(&["ivy"]).out_e(has())).await,
            vec!["ivy has_ kim", "ivy has_site jon"]
        );
        assert_eq!(store.ids(start(&["jon"]).in_(has())).await, vec!["ivy"]);
        assert_eq!(
            store.ids(start(&["lou"]).in_(has())).await,
            Vec::<String>::new()
        );
        assert_eq!(
            store
                .ids(start(&["ivy"]).out(Labels::prefix(label("has"))))
                .await,
            vec!["jon", "kim", "lou", "lou"]
        );
        assert_eq!(
            store.paths(start(&["ivy"]).out(has())).await,
            vec!["ivy > jon", "ivy > kim"]
        );
    }

    /// Given alice knows bob and carol and likes dave, and ivy has_site jon and has_ kim, when
    /// likes or has_site is excepted from every label, a set or a prefix, then the rest come back
    /// from the same one query per vertex, or one fewer for a set.
    #[tokio::test]
    async fn a_hop_leaves_out_the_excepted_labels() {
        let likes = || [label("likes")];
        let store = Store::new();
        assert_eq!(
            store
                .ids(start(&["alice"]).out(Labels::all().except(likes())))
                .await,
            vec!["bob", "carol"]
        );
        assert_eq!(store.queries.get(), 1);

        let store = Store::new();
        let set = Labels::any_of([knows(), label("likes")]).except(likes());
        assert_eq!(
            store.ids(start(&["alice"]).out(set)).await,
            vec!["bob", "carol"]
        );
        assert_eq!(store.queries.get(), 1);

        let store = Store::new();
        let has = Labels::prefix(label("has_")).except([label("has_site")]);
        assert_eq!(
            store.ids(start(&["ivy"]).out(has.clone())).await,
            vec!["kim"]
        );
        assert_eq!(store.queries.get(), 1);
        assert_eq!(
            store.paths(start(&["ivy"]).out(has)).await,
            vec!["ivy > kim"]
        );
    }

    /// Given eve knows herself, when both takes the set of knows alone, then she comes back
    /// once per direction, as with the single label.
    #[tokio::test]
    async fn a_label_set_keeps_a_self_loop_once_per_direction() {
        let store = Store::new();
        assert_eq!(
            store
                .ids(start(&["eve"]).both(Labels::any_of([knows()])))
                .await,
            vec!["eve", "eve"]
        );
    }

    /// Given bob and carol know dave and alice likes him, when in is taken from dave,
    /// then all three come back, or only alice for likes.
    #[tokio::test]
    async fn in_follows_incoming_edges() {
        let store = Store::new();
        assert_eq!(
            store.ids(start(&["dave"]).in_(None)).await,
            vec!["alice", "bob", "carol"]
        );
        assert_eq!(
            store.ids(start(&["dave"]).in_(label("likes"))).await,
            vec!["alice"]
        );
    }

    /// Given alice knows bob and bob knows dave, when both is taken from bob,
    /// then dave (out) and alice (in) come back.
    #[tokio::test]
    async fn both_follows_outgoing_and_incoming_edges() {
        let store = Store::new();
        assert_eq!(
            store.ids(start(&["bob"]).both(label("knows"))).await,
            vec!["alice", "dave"]
        );
    }

    #[tokio::test]
    async fn both_yields_a_self_loop_vertex_twice() {
        let store = Store::new();
        assert_eq!(
            store.ids(start(&["eve"]).both(None)).await,
            vec!["eve", "eve"]
        );
    }

    /// Given two paths from alice to dave over knows, when two hops are taken,
    /// then dave comes back once per path.
    #[tokio::test]
    async fn two_paths_to_a_vertex_yield_it_twice() {
        let store = Store::new();
        let two_hops = start(&["alice"]).out(label("knows")).out(label("knows"));
        assert_eq!(store.ids(two_hops).await, vec!["dave", "dave"]);
    }

    /// Given alice is started from twice, when out is taken, then her neighbours come back
    /// once per traverser, but she is read and queried once.
    #[tokio::test]
    async fn a_vertex_holding_several_traversers_is_read_and_queried_once() {
        let store = Store::new();
        assert_eq!(
            store
                .ids(start(&["alice", "alice"]).out(label("knows")))
                .await,
            vec!["bob", "bob", "carol", "carol"]
        );
        assert_eq!((store.gets.get(), store.queries.get()), (1, 1));
    }

    /// Two hops from alice: one read for the start, one query for alice, one each for bob and carol.
    #[tokio::test]
    async fn a_hop_costs_one_query_per_distinct_vertex() {
        let store = Store::new();
        store
            .ids(start(&["alice"]).out(label("knows")).out(label("knows")))
            .await;
        assert_eq!((store.gets.get(), store.queries.get()), (1, 3));
    }

    #[tokio::test]
    async fn an_empty_frontier_makes_no_storage_calls() {
        let store = Store::new();
        assert_eq!(
            store.ids(start(&["ghost"]).out(None).both(None)).await,
            Vec::<String>::new()
        );
        assert_eq!((store.gets.get(), store.queries.get()), (1, 0));
    }

    #[tokio::test]
    async fn a_storage_failure_stops_the_traversal() {
        let store = Store::new();
        let failed = ids(
            &start(&["alice"]).out(None),
            |_| async { Err(StoreError::Other("throttled".into())) },
            |keys| store.get(keys),
            |keys| store.get_edges(keys),
            |k| store.query(k),
            no_tree_index,
            |r| store.range(r),
        )
        .await;
        assert_eq!(failed, Err(GraphError::Storage("throttled".into())));
    }

    /// Given dave is reached twice, when dedup follows, then he comes back once.
    #[tokio::test]
    async fn dedup_keeps_one_traverser_at_each_vertex() {
        let store = Store::new();
        let reached = start(&["alice"]).out(None).out(None).in_(label("knows"));
        assert_eq!(
            store.ids(reached.clone()).await,
            vec!["bob", "bob", "carol", "carol"]
        );
        assert_eq!(store.ids(reached.dedup()).await, vec!["bob", "carol"]);
    }

    /// Given alice has three neighbours, when the limit is 2, then two of the three come back.
    #[tokio::test]
    async fn limit_keeps_that_many_traversers() {
        let store = Store::new();
        let two = store.ids(start(&["alice"]).out(None).limit(2)).await;
        assert_eq!(two.len(), 2);
        assert!(
            two.iter()
                .all(|id| ["bob", "carol", "dave"].contains(&id.as_str()))
        );
        assert_ne!(two[0], two[1]);
        assert_eq!(
            store.ids(start(&["alice"]).out(None).limit(0)).await,
            Vec::<String>::new()
        );
        assert_eq!(
            store.ids(start(&["alice"]).out(None).limit(9)).await,
            vec!["bob", "carol", "dave"]
        );
    }

    fn age() -> PropertyKey {
        PropertyKey::parse("age").unwrap()
    }

    /// Given alice's neighbours are two people and a robot, when has_label is applied,
    /// then only that label remains.
    #[tokio::test]
    async fn has_label_keeps_vertices_of_that_label() {
        let store = Store::new();
        let neighbours = start(&["alice"]).out(None);
        assert_eq!(
            store
                .ids(neighbours.clone().has_label(label("person")))
                .await,
            vec!["bob", "carol"]
        );
        assert_eq!(
            store.ids(neighbours.has_label(label("robot"))).await,
            vec!["dave"]
        );
    }

    /// Given bob is 30, carol is 42 and dave has no age, when has(age, ..) is applied,
    /// then only an equal value of the same type matches, and dave never does.
    #[tokio::test]
    async fn has_keeps_vertices_whose_property_equals_the_value() {
        let store = Store::new();
        let neighbours = start(&["alice"]).out(None);
        assert_eq!(
            store
                .ids(neighbours.clone().has(age(), Value::Int(42)))
                .await,
            vec!["carol"]
        );
        assert_eq!(
            store
                .ids(neighbours.clone().has(age(), Value::Int(30)))
                .await,
            vec!["bob"]
        );
        assert_eq!(
            store
                .ids(neighbours.clone().has(age(), Value::Str("42".into())))
                .await,
            Vec::<String>::new()
        );
        assert_eq!(
            store.ids(neighbours.has(age(), Value::Int(7))).await,
            Vec::<String>::new()
        );
    }

    /// Given bob is 30, carol is 42, dave has no age and ghost does not exist, when has_key and
    /// has_not look at age, and at colour, which nobody has, then has_key keeps those with the
    /// key and has_not those without it; ghost passes neither, and each vertex is read once.
    #[tokio::test]
    async fn presence_filters_keep_vertices_with_and_without_a_key() {
        let store = Store::new();
        let neighbours = || start(&["alice"]).out(None);
        assert_eq!(
            store.ids(neighbours().has_key(age())).await,
            vec!["bob", "carol"]
        );
        assert_eq!(store.gets.get(), 4);
        assert_eq!(store.ids(neighbours().has_not(age())).await, vec!["dave"]);
        let colour = PropertyKey::parse("colour").unwrap();
        assert_eq!(
            store.ids(neighbours().has_key(colour.clone())).await,
            Vec::<String>::new()
        );
        assert_eq!(
            store.ids(neighbours().has_not(colour)).await,
            vec!["bob", "carol", "dave"]
        );

        let store = Store::new();
        let unchecked = || Traversal::v_unchecked([v("dave"), v("ghost")]);
        assert_eq!(store.ids(unchecked().has_not(age())).await, vec!["dave"]);
        assert_eq!(
            store.ids(unchecked().has_key(age())).await,
            Vec::<String>::new()
        );
    }

    /// Given alice knows bob since 2019 and carol since 2021 (close) and likes dave without
    /// properties, when her edges are filtered by the presence of since and close, then only
    /// the edges' own properties count and no vertex is read beyond alice.
    #[tokio::test]
    async fn presence_filters_keep_edges_with_and_without_a_key() {
        let store = Store::new();
        let edges = || start(&["alice"]).out_e(None);
        assert_eq!(
            store.edge_names(edges().has_key(since())).await,
            vec!["alice knows bob", "alice knows carol"]
        );
        assert_eq!(
            store.edge_names(edges().has_not(since())).await,
            vec!["alice likes dave"]
        );
        let close = PropertyKey::parse("close").unwrap();
        assert_eq!(
            store.edge_names(edges().has_key(close.clone())).await,
            vec!["alice knows carol"]
        );
        assert_eq!(
            store.edge_names(edges().has_not(close)).await,
            vec!["alice knows bob", "alice likes dave"]
        );
        assert_eq!((store.gets.get(), store.queries.get()), (4, 4));
    }

    /// Given alice's neighbours bob and carol (aged) and dave (no age), and the knows edges
    /// alice-bob, alice-carol, bob-dave and carol-dave all carrying since, when presence
    /// filters run in a repeat body and as an until condition, then they filter each round.
    #[tokio::test]
    async fn presence_filters_run_in_repeat_bodies_and_until_conditions() {
        let store = Store::new();
        let dated = |b: Body| b.out_e(knows()).has_key(since()).in_v();
        assert_eq!(
            store.ids(start(&["alice"]).repeat(dated, 2)).await,
            vec!["dave", "dave"]
        );
        let ageless = |b: Body| b.out(None).has_not(age());
        assert_eq!(
            store.ids(start(&["alice"]).repeat_emit(ageless, 2)).await,
            vec!["dave"]
        );
        let no_age = Repeat::until(|c| c.has_not(age()), 3);
        let walk = start(&["alice"]).repeat_with(|b| b.out(None), no_age);
        assert_eq!(store.ids(walk).await, vec!["dave", "dave", "dave"]);
        let aged = Repeat::until(|c| c.has_key(age()), 3);
        let walk = start(&["alice"]).repeat_with(|b| b.out(None), aged);
        assert_eq!(store.ids(walk).await, vec!["bob", "carol"]);
    }

    /// Two filters over alice's three neighbours: alice and each neighbour are read once.
    #[tokio::test]
    async fn a_vertex_is_read_once_per_run_however_many_filters_look_at_it() {
        let store = Store::new();
        let filtered = start(&["alice"])
            .out(None)
            .has_label(label("person"))
            .has(age(), Value::Int(42));
        assert_eq!(store.ids(filtered).await, vec!["carol"]);
        assert_eq!(store.gets.get(), 4);
    }

    /// Given alice knows bob and carol, when the traversal is run for vertices,
    /// then both come back with label and properties, each read once.
    #[tokio::test]
    async fn vertices_returns_labels_and_properties() {
        let store = Store::new();
        let traversal = start(&["alice"]).out(label("knows"));
        let mut found = vertices(
            &traversal,
            |k| store.query_edges(k),
            |keys| store.get(keys),
            |keys| store.get_edges(keys),
            |k| store.query(k),
            no_tree_index,
            |r| store.range(r),
        )
        .await
        .unwrap();
        found.sort_by(|a, b| a.id.cmp(&b.id));

        let person = |id: &str, years| Vertex {
            id: v(id),
            label: label("person"),
            properties: [(age(), Value::Int(years))].into(),
        };
        assert_eq!(found, vec![person("bob", 30), person("carol", 42)]);
        assert_eq!(store.gets.get(), 3);
    }

    /// A store filled through `add_vertex`, so the write side and the index start must agree.
    async fn indexed_people(indexed: &Indexes) -> Store {
        let mut store = Store::new();
        store.items.clear();
        let items = std::cell::RefCell::new(BTreeMap::new());
        let people = [
            ("alice", Value::Int(42), "Alice"),
            ("bob", Value::Int(30), "Bob #1"),
            ("carol", Value::Int(42), "Carol"),
            ("dan", Value::Str("42".into()), "Dan"),
        ];
        for (id, years, name) in people {
            let vertex = Vertex {
                id: v(id),
                label: label("person"),
                properties: [
                    (age(), years),
                    (PropertyKey::parse("name").unwrap(), Value::Str(name.into())),
                    (PropertyKey::parse("shoe").unwrap(), Value::Int(44)),
                ]
                .into(),
            };
            let put = |write: crate::keys::VertexWrite| async {
                let mut items = items.borrow_mut();
                let (key, record, index) = write.record(String::new());
                items.insert(key, Item::Vertex(record));
                items.extend(index.into_iter().map(|k| (k, Item::Index)));
                Ok(())
            };
            crate::logic::add_vertex(&vertex, indexed, put)
                .await
                .unwrap();
        }
        store.items = items.into_inner();
        store
    }

    fn declared(keys: &[&str]) -> Indexes {
        keys.iter()
            .map(|k| (PropertyKey::parse(k).unwrap(), IndexKind::Equality))
            .collect()
    }

    /// Given alice and carol are 42, bob is 30 and dan's age is the text "42", with age indexed,
    /// when a traversal starts from age = 42, then alice and carol are found
    /// with one query and no vertex reads.
    #[tokio::test]
    async fn an_index_start_finds_the_vertices_with_that_value() {
        let indexed = declared(&["age", "name"]);
        let store = indexed_people(&indexed).await;

        let aged = |value| Traversal::v_has(&indexed, age(), value).unwrap();
        assert_eq!(
            store.ids(aged(Value::Int(42))).await,
            vec!["alice", "carol"]
        );
        assert_eq!((store.gets.get(), store.queries.get()), (0, 1));
        assert_eq!(store.ids(aged(Value::Str("42".into()))).await, vec!["dan"]);
        assert_eq!(store.ids(aged(Value::Int(7))).await, Vec::<String>::new());
    }

    #[tokio::test]
    async fn an_index_start_finds_a_text_value_containing_the_separator() {
        let indexed = declared(&["age", "name"]);
        let store = indexed_people(&indexed).await;
        let name = PropertyKey::parse("name").unwrap();

        let named = Traversal::v_has(&indexed, name, Value::Str("Bob #1".into())).unwrap();
        assert_eq!(store.ids(named).await, vec!["bob"]);
    }

    /// Given shoe size is stored but not declared, when a traversal starts from it,
    /// then it is refused instead of returning nothing.
    #[tokio::test]
    async fn an_index_start_on_an_undeclared_key_is_refused() {
        let shoe = PropertyKey::parse("shoe").unwrap();
        assert_eq!(
            Traversal::v_has(&declared(&["age"]), shoe.clone(), Value::Int(44)),
            Err(GraphError::NotIndexed(shoe))
        );
    }

    /// Given the fixture graph plus an index item for alice, when steps follow an index start,
    /// then they run from the vertices it found.
    #[tokio::test]
    async fn steps_follow_an_index_start() {
        let mut store = Store::new();
        store.items.insert(
            crate::keys::index_key(
                &age(),
                &Value::Int(42),
                &v("alice"),
                crate::domain::Shards::ONE,
            )
            .unwrap(),
            Item::Index,
        );

        let indexed = declared(&["age"]);
        let friends = Traversal::v_has(&indexed, age(), Value::Int(42))
            .unwrap()
            .out(label("knows"))
            .has(age(), Value::Int(30));
        assert_eq!(store.ids(friends).await, vec!["bob"]);
    }
    fn knows() -> Label {
        label("knows")
    }

    /// Given alice knows bob and carol, who both know dave, when out(knows) is repeated n times,
    /// then the traversers are those after exactly n hops: 0 leaves alice, 1 bob and carol,
    /// 2 dave twice (once per path), 3 nobody (dave knows no one).
    #[tokio::test]
    async fn repeat_applies_the_body_exactly_n_times() {
        let store = Store::new();
        let hops = |n| start(&["alice"]).repeat(|b| b.out(knows()), n);
        assert_eq!(store.ids(hops(0)).await, vec!["alice"]);
        assert_eq!(store.ids(hops(1)).await, vec!["bob", "carol"]);
        assert_eq!(store.ids(hops(2)).await, vec!["dave", "dave"]);
        assert_eq!(store.ids(hops(3)).await, Vec::<String>::new());
    }

    /// Given times is 0, then the traversers are unchanged and nothing but the start is read.
    #[tokio::test]
    async fn repeat_zero_times_makes_no_storage_calls_beyond_the_start() {
        let store = Store::new();
        store
            .ids(start(&["alice"]).repeat(|b| b.out(knows()), 0))
            .await;
        assert_eq!((store.gets.get(), store.queries.get()), (1, 0));
    }

    /// Given dave knows no one, when the repeat is bounded far beyond that, then it stops
    /// once the frontier is empty: the same calls for 3 rounds and for 50.
    #[tokio::test]
    async fn repeat_stops_early_on_an_empty_frontier() {
        let store = Store::new();
        let hops = |n| start(&["alice"]).repeat(|b| b.out(knows()), n);
        store.ids(hops(3)).await;
        // one read for alice; queries for alice, bob and carol, then dave
        assert_eq!((store.gets.get(), store.queries.get()), (1, 4));

        let store = Store::new();
        store.ids(hops(50)).await;
        assert_eq!((store.gets.get(), store.queries.get()), (1, 4));
    }

    /// Two rounds from alice: one read for the start, one query for alice, one each for bob
    /// and carol; dave holds two traversers at the end but is never queried.
    #[tokio::test]
    async fn a_two_round_repeat_costs_one_query_per_distinct_vertex_and_round() {
        let store = Store::new();
        store
            .ids(start(&["alice"]).repeat(|b| b.out(knows()), 2))
            .await;
        assert_eq!((store.gets.get(), store.queries.get()), (1, 3));
    }

    /// Given eve knows herself, when out(knows) is repeated 3 times, then the bound ends it:
    /// she is the one traverser after every round, and each round queries her once.
    #[tokio::test]
    async fn repeat_over_a_cycle_ends_at_the_bound() {
        let store = Store::new();
        assert_eq!(
            store
                .ids(start(&["eve"]).repeat(|b| b.out(knows()), 3))
                .await,
            vec!["eve"]
        );
        assert_eq!((store.gets.get(), store.queries.get()), (1, 3));
    }

    /// Given a body of in_(knows) then has_label(person), when repeated twice from dave,
    /// then round 1 finds bob and carol and round 2 alice once per path; every vertex is
    /// read once: dave, bob, carol, alice (4 reads), and queried for in_ once per round and
    /// vertex: dave, bob, carol (3 queries).
    #[tokio::test]
    async fn a_body_may_have_several_steps() {
        let store = Store::new();
        let up = start(&["dave"]).repeat(|b| b.in_(knows()).has_label(label("person")), 2);
        assert_eq!(store.ids(up).await, vec!["alice", "alice"]);
        assert_eq!((store.gets.get(), store.queries.get()), (4, 3));
    }

    /// Given alice likes dave, who is known by bob and carol, who are known by alice,
    /// when steps come before and after a repeat, then they run on its input and its output.
    #[tokio::test]
    async fn steps_run_before_and_after_a_repeat() {
        let store = Store::new();
        let traversal = start(&["alice"])
            .out(label("likes"))
            .repeat(|b| b.in_(knows()), 2);
        assert_eq!(store.ids(traversal.clone()).await, vec!["alice", "alice"]);
        assert_eq!(
            store.ids(traversal.dedup().out(knows())).await,
            vec!["bob", "carol"]
        );
    }
    /// Given alice knows bob and carol, who both know dave, when out(knows) is repeated with
    /// emit, then the result is the bag of rounds 1..n, without the start: n = 0 is empty,
    /// 1 is bob and carol, 2 adds dave twice, and 3 adds nothing (dave knows no one).
    #[tokio::test]
    async fn repeat_emit_collects_every_round() {
        let store = Store::new();
        let hops = |n| start(&["alice"]).repeat_emit(|b| b.out(knows()), n);
        assert_eq!(store.ids(hops(0)).await, Vec::<String>::new());
        assert_eq!(store.ids(hops(1)).await, vec!["bob", "carol"]);
        assert_eq!(
            store.ids(hops(2)).await,
            vec!["bob", "carol", "dave", "dave"]
        );
        assert_eq!(
            store.ids(hops(3)).await,
            vec!["bob", "carol", "dave", "dave"]
        );
    }

    /// Emit reads no more than the plain repeat: the same calls for 3 rounds and for 50.
    #[tokio::test]
    async fn repeat_emit_stops_early_on_an_empty_frontier() {
        let store = Store::new();
        store
            .ids(start(&["alice"]).repeat_emit(|b| b.out(knows()), 50))
            .await;
        assert_eq!((store.gets.get(), store.queries.get()), (1, 4));
    }

    /// Given eve knows herself, when repeated with emit, then she comes back once per round;
    /// with both, a self-loop yields her twice per traverser: 2 in round 1, 4 in round 2.
    #[tokio::test]
    async fn repeat_emit_over_a_cycle_ends_at_the_bound() {
        let store = Store::new();
        let looped = start(&["eve"]).repeat_emit(|b| b.out(knows()), 3);
        assert_eq!(store.ids(looped).await, vec!["eve", "eve", "eve"]);
        assert_eq!((store.gets.get(), store.queries.get()), (1, 3));

        let store = Store::new();
        let both = start(&["eve"]).repeat_emit(|b| b.both(knows()), 2);
        assert_eq!(store.ids(both).await, vec!["eve"; 6]);
        // one query per direction in each of the 2 rounds, however many traversers sit on eve
        assert_eq!((store.gets.get(), store.queries.get()), (1, 4));
    }

    /// Given the multi-step body of the plain repeat, when emitted, then rounds 1 and 2
    /// are both in the bag, at the same cost.
    #[tokio::test]
    async fn repeat_emit_runs_a_body_with_several_steps() {
        let store = Store::new();
        let up = start(&["dave"]).repeat_emit(|b| b.in_(knows()).has_label(label("person")), 2);
        assert_eq!(store.ids(up).await, vec!["alice", "alice", "bob", "carol"]);
        assert_eq!((store.gets.get(), store.queries.get()), (4, 3));
    }

    /// Given a repeat with emit is followed by dedup, then each emitted vertex stays once.
    #[tokio::test]
    async fn steps_run_after_a_repeat_emit() {
        let store = Store::new();
        let reached = start(&["alice"]).repeat_emit(|b| b.out(None), 2).dedup();
        assert_eq!(store.ids(reached).await, vec!["bob", "carol", "dave"]);
    }
    /// A store filled through `add_vertex` with `indexes`, so the write and read sides must agree.
    ///
    /// x29, x30 and x31 have ages 29, 30, 31 and names "a", "a#", "a#b"; y has the text "30"
    /// as age and the name "ab"; z has no properties.
    /// Given alice knows bob and carol, who both know dave, when out(knows) is repeated with emit
    /// first, then alice comes back with every round's traversers and paths, at the calls of the
    /// plain emit; with no round, alice alone and no call beyond her start read.
    #[tokio::test]
    async fn emit_first_adds_the_start_to_every_round() {
        let hops = |n| start(&["alice"]).repeat_with(|b| b.out(knows()), Repeat::emit_first(n));
        let store = Store::new();
        assert_eq!(
            store.ids(hops(2)).await,
            vec!["alice", "bob", "carol", "dave", "dave"]
        );
        assert_eq!((store.gets.get(), store.queries.get()), (1, 3));
        assert_eq!(
            store.paths(hops(2)).await,
            vec![
                "alice",
                "alice > bob",
                "alice > bob > dave",
                "alice > carol",
                "alice > carol > dave"
            ]
        );

        let store = Store::new();
        assert_eq!(store.ids(hops(0)).await, vec!["alice"]);
        assert_eq!((store.gets.get(), store.queries.get()), (1, 0));
        let looped = start(&["eve"]).repeat_with(|b| b.out(knows()), Repeat::emit_first(2));
        assert_eq!(store.ids(looped).await, vec!["eve", "eve", "eve"]);
    }

    /// Given fay knows gus, gus knows hal and hal knows fay, when out(knows) is repeated with
    /// emit for 6 rounds, then the plain form goes round twice, a query per round, while visit
    /// once reaches gus and hal, drops fay's return and stops: each vertex queried once.
    #[tokio::test]
    async fn visit_once_expands_each_vertex_of_a_cycle_once() {
        let walk = |repeat: Repeat| start(&["fay"]).repeat_with(|b| b.out(knows()), repeat);
        let store = Store::new();
        assert_eq!(
            store.ids(walk(Repeat::emit(6))).await,
            vec!["fay", "fay", "gus", "gus", "hal", "hal"]
        );
        assert_eq!((store.gets.get(), store.queries.get()), (1, 6));

        let store = Store::new();
        assert_eq!(
            store.ids(walk(Repeat::emit(6).visit_once())).await,
            vec!["gus", "hal"]
        );
        assert_eq!((store.gets.get(), store.queries.get()), (1, 3));
        assert_eq!(
            store.paths(walk(Repeat::emit(6).visit_once())).await,
            vec!["fay > gus", "fay > gus > hal"]
        );
        assert_eq!(
            store.paths(walk(Repeat::emit_first(6).visit_once())).await,
            vec!["fay", "fay > gus", "fay > gus > hal"]
        );
        assert_eq!(
            store.ids(walk(Repeat::times(2).visit_once())).await,
            vec!["hal"]
        );
        assert_eq!(
            store.ids(walk(Repeat::times(3).visit_once())).await,
            Vec::<String>::new()
        );
        assert_eq!(store.ids(walk(Repeat::times(3))).await, vec!["fay"]);
    }

    /// Given alice knows bob and carol, who both know dave, when both(knows) is repeated with
    /// emit for 3 rounds, then the plain form queries alice, bob, carol, then alice and dave
    /// again (10 queries), and round 3 brings bob and carol back from both alices and both
    /// daves: alice and dave twice, bob and carol five times. Visit once drops alice's
    /// return and dave's second arrival in the same round: 8 queries, each person once.
    #[tokio::test]
    async fn visit_once_takes_a_vertex_reached_twice_in_a_round_once() {
        let walk = |repeat: Repeat| start(&["alice"]).repeat_with(|b| b.both(knows()), repeat);
        let store = Store::new();
        assert_eq!(
            store.ids(walk(Repeat::emit(3))).await,
            [
                vec!["alice"; 2],
                vec!["bob"; 5],
                vec!["carol"; 5],
                vec!["dave"; 2]
            ]
            .concat()
        );
        assert_eq!(store.queries.get(), 10);

        let store = Store::new();
        assert_eq!(
            store.ids(walk(Repeat::emit(3).visit_once())).await,
            vec!["bob", "carol", "dave"]
        );
        assert_eq!((store.gets.get(), store.queries.get()), (1, 8));
        let paths = store.paths(walk(Repeat::emit(3).visit_once())).await;
        // dave is kept once, through bob or through carol, unspecified which.
        let through_bob = ["alice > bob", "alice > bob > dave", "alice > carol"];
        let through_carol = ["alice > bob", "alice > carol", "alice > carol > dave"];
        assert!(paths == through_bob || paths == through_carol, "{paths:?}");
    }

    /// Given the cycle fay, gus, hal of people, when out(knows) is repeated until a robot with a
    /// bound of 10, then the plain form queries each round until the bound and visit once stops
    /// after the three people; both find no one. Given alice reaches dave by likes in round 1 and
    /// again through bob and carol in round 2, until with visit once returns him once.
    #[tokio::test]
    async fn visit_once_ends_an_until_walk_when_nothing_new_is_reached() {
        let cycle = |repeat: Repeat| start(&["fay"]).repeat_with(|b| b.out(knows()), repeat);
        let store = Store::new();
        assert_eq!(
            store.ids(cycle(Repeat::until(robot(), 10))).await,
            Vec::<String>::new()
        );
        assert_eq!(store.queries.get(), 10);
        let store = Store::new();
        let once = Repeat::until(robot(), 10).visit_once();
        assert_eq!(store.ids(cycle(once)).await, Vec::<String>::new());
        assert_eq!(store.queries.get(), 3);

        let store = Store::new();
        let once = Repeat::until(robot(), 5).visit_once();
        let walk = start(&["alice"]).repeat_with(|b| b.out(None), once);
        assert_eq!(store.paths(walk).await, vec!["alice > dave"]);
    }

    fn robot() -> impl FnOnce(Until) -> Until {
        |c| c.has_label(label("robot"))
    }

    /// Given alice likes the robot dave and knows bob and carol, who know dave, when out is
    /// repeated until a robot is reached, then dave leaves the loop after round 1 by likes and
    /// after round 2 through bob and through carol: three results, each with its own path.
    #[tokio::test]
    async fn until_lets_each_traverser_leave_at_its_own_depth() {
        let store = Store::new();
        let walk = || start(&["alice"]).repeat_with(|b| b.out(None), Repeat::until(robot(), 5));
        assert_eq!(store.ids(walk()).await, vec!["dave", "dave", "dave"]);
        assert_eq!(
            store.paths(walk()).await,
            vec!["alice > bob > dave", "alice > carol > dave", "alice > dave"]
        );
    }

    /// The until walk above: alice read at the start, bob, carol and dave read once for the
    /// condition; alice queried in round 1, bob and carol in round 2; round 3 has no traverser
    /// and makes no call.
    #[tokio::test]
    async fn until_reads_each_tested_vertex_once_and_stops_on_an_empty_frontier() {
        let store = Store::new();
        let walk = start(&["alice"]).repeat_with(|b| b.out(None), Repeat::until(robot(), 5));
        store.ids(walk).await;
        assert_eq!((store.gets.get(), store.queries.get()), (4, 3));
    }

    /// Given alice knows bob (30) and carol (42), who know dave (no age), when out(knows) is
    /// repeated until age 42, then carol leaves after round 1 and bob goes on to dave, who never
    /// satisfies it: the bound drops him, whatever it is.
    #[tokio::test]
    async fn until_drops_the_traversers_left_at_the_bound() {
        let store = Store::new();
        let aged = |n| {
            let until = Repeat::until(|c| c.has(age(), Value::Int(42)), n);
            start(&["alice"]).repeat_with(|b| b.out(knows()), until)
        };
        assert_eq!(store.ids(aged(1)).await, vec!["carol"]);
        assert_eq!(store.ids(aged(5)).await, vec!["carol"]);
        assert_eq!(store.ids(aged(0)).await, Vec::<String>::new());

        let robots =
            |n| start(&["alice"]).repeat_with(|b| b.out(knows()), Repeat::until(robot(), n));
        assert_eq!(store.ids(robots(1)).await, Vec::<String>::new());
        assert_eq!(store.ids(robots(2)).await, vec!["dave", "dave"]);
    }

    /// Given fay, gus and hal know each other in a cycle of people, when out(knows) is repeated
    /// until a robot, then no one ever leaves and the bound drops everyone; alice, a person
    /// herself, is not tested at the start.
    #[tokio::test]
    async fn until_tests_only_after_a_round() {
        let store = Store::new();
        let cycle = start(&["fay"]).repeat_with(|b| b.out(knows()), Repeat::until(robot(), 7));
        assert_eq!(store.ids(cycle).await, Vec::<String>::new());
        let people = Repeat::until(|c| c.has_label(label("person")), 3);
        let first = start(&["alice"]).repeat_with(|b| b.out(knows()), people);
        assert_eq!(store.ids(first).await, vec!["bob", "carol"]);
        let has_where = Repeat::until(|c| c.has_where(age(), Predicate::Lt(Value::Int(40))), 3);
        let young = start(&["alice"]).repeat_with(|b| b.out(knows()), has_where);
        assert_eq!(store.ids(young).await, vec!["bob"]);
    }

    async fn boundary_people(indexes: &Indexes) -> Store {
        let mut store = Store::new();
        let items = std::cell::RefCell::new(BTreeMap::new());
        let people = [
            ("x29", Some(Value::Int(29)), Some("a")),
            ("x30", Some(Value::Int(30)), Some("a#")),
            ("x31", Some(Value::Int(31)), Some("a#b")),
            ("y", Some(Value::Str("30".into())), Some("ab")),
            ("z", None, None),
        ];
        for (id, years, name) in people {
            let mut properties = crate::domain::Properties::new();
            if let Some(years) = years {
                properties.insert(age(), years);
            }
            if let Some(name) = name {
                properties.insert(name_key(), Value::Str(name.into()));
            }
            let vertex = Vertex {
                id: v(id),
                label: label("person"),
                properties,
            };
            let put = |write: crate::keys::VertexWrite| async {
                let mut items = items.borrow_mut();
                let (key, record, index) = write.record(String::new());
                items.insert(key, Item::Vertex(record));
                items.extend(index.into_iter().map(|k| (k, Item::Index)));
                Ok(())
            };
            crate::logic::add_vertex(&vertex, indexes, put)
                .await
                .unwrap();
        }
        store.items = items.into_inner();
        store
    }

    fn name_key() -> PropertyKey {
        PropertyKey::parse("name").unwrap()
    }

    const EVERYONE: [&str; 5] = ["x29", "x30", "x31", "y", "z"];

    /// Each predicate at its bound (30 for age, "a#" for name), with the people of
    /// [`boundary_people`] it keeps, worked out by hand. y's age is text, so no age predicate
    /// keeps it; z has neither property, so none keeps z.
    fn boundary_cases() -> Vec<(PropertyKey, Predicate, Vec<&'static str>)> {
        use Predicate::*;
        let int = Value::Int;
        let s = |x: &str| Value::Str(x.into());
        vec![
            (age(), Eq(int(30)), vec!["x30"]),
            (age(), Neq(int(30)), vec!["x29", "x31"]),
            (age(), Gt(int(30)), vec!["x31"]),
            (age(), Gte(int(30)), vec!["x30", "x31"]),
            (age(), Lt(int(30)), vec!["x29"]),
            (age(), Lte(int(30)), vec!["x29", "x30"]),
            (age(), Between(int(30), int(31)), vec!["x30"]),
            (age(), Between(int(29), int(31)), vec!["x29", "x30"]),
            (age(), Between(int(31), int(30)), vec![]),
            (name_key(), Eq(s("a#")), vec!["x30"]),
            (name_key(), Neq(s("a#")), vec!["x29", "x31", "y"]),
            (name_key(), Gt(s("a#")), vec!["x31", "y"]),
            (name_key(), Gte(s("a#")), vec!["x30", "x31", "y"]),
            (name_key(), Lt(s("a#")), vec!["x29"]),
            (name_key(), Lte(s("a#")), vec!["x29", "x30"]),
            (name_key(), Between(s("a#"), s("ab")), vec!["x30", "x31"]),
            (name_key(), Between(s("a"), s("a#b")), vec!["x29", "x30"]),
        ]
    }

    /// Given the boundary people, when has_where filters them by each predicate,
    /// then exactly the hand-worked people remain.
    #[tokio::test]
    async fn has_where_keeps_vertices_satisfying_the_predicate_at_its_bounds() {
        let store = boundary_people(&Indexes::new()).await;
        for (key, predicate, expected) in boundary_cases() {
            let traversal = start(&EVERYONE).has_where(key, predicate.clone());
            assert_eq!(store.ids(traversal).await, expected, "{predicate:?}");
        }
    }

    /// Given y's age is the text "30", when it is compared with the integer 30 or 29,
    /// then no predicate keeps y, neq included; z, without an age, is never kept.
    #[tokio::test]
    async fn has_where_drops_other_types_and_missing_properties() {
        use Predicate::*;
        let store = boundary_people(&Indexes::new()).await;
        for predicate in [Neq(Value::Int(29)), Gt(Value::Int(0)), Lt(Value::Int(99))] {
            let traversal = start(&["y", "z"]).has_where(age(), predicate);
            assert_eq!(store.ids(traversal).await, Vec::<String>::new());
        }
        let text = start(&["y", "z"]).has_where(age(), Eq(Value::Str("30".into())));
        assert_eq!(store.ids(text).await, vec!["y"]);
    }

    /// Given alice knows bob (30) and carol (42), who know dave (no age), when a repeat body
    /// keeps people aged 30 or more, then round 1 keeps bob and carol and round 2 drops dave.
    #[tokio::test]
    async fn has_where_runs_inside_a_repeat_body() {
        let store = Store::new();
        let grown = |b: Body| {
            b.out(knows())
                .has_where(age(), Predicate::Gte(Value::Int(30)))
        };
        let traversal = start(&["alice"]).repeat_emit(grown, 2);
        assert_eq!(store.ids(traversal).await, vec!["bob", "carol"]);
    }
    fn ranged(keys: &[&str]) -> Indexes {
        keys.iter()
            .map(|k| (PropertyKey::parse(k).unwrap(), IndexKind::Range))
            .collect()
    }

    /// Given the boundary people with age and name range-indexed, when a traversal starts from
    /// each predicate but neq, then it finds the same hand-worked people as has_where.
    #[tokio::test]
    async fn a_range_start_finds_the_vertices_satisfying_the_predicate_at_its_bounds() {
        let indexes = ranged(&["age", "name"]);
        let store = boundary_people(&indexes).await;
        let cases = boundary_cases();
        let cases = cases
            .into_iter()
            .filter(|(_, p, _)| !matches!(p, Predicate::Neq(_)));
        for (key, predicate, expected) in cases {
            let traversal = Traversal::v_has_where(&indexes, key, predicate.clone()).unwrap();
            assert_eq!(store.ids(traversal).await, expected, "{predicate:?}");
        }
        let text = Traversal::v_has_where(&indexes, age(), Predicate::Eq(Value::Str("30".into())));
        assert_eq!(store.ids(text.unwrap()).await, vec!["y"]);
    }

    /// Given ages range-indexed, when a traversal starts from age >= 30, then x30 and x31 are
    /// found with one range query, no prefix query and no vertex reads.
    #[tokio::test]
    async fn a_range_start_costs_one_range_query_and_no_vertex_reads() {
        let indexes = ranged(&["age"]);
        let store = boundary_people(&indexes).await;
        let traversal = Traversal::v_has_where(&indexes, age(), Predicate::Gte(Value::Int(30)));
        assert_eq!(store.ids(traversal.unwrap()).await, vec!["x30", "x31"]);
        let calls = (store.ranges.get(), store.queries.get(), store.gets.get());
        assert_eq!(calls, (1, 0, 0));
    }

    /// Given between(31, 30), whose range is empty, then nothing is found and nothing queried.
    #[tokio::test]
    async fn a_reversed_between_start_makes_no_query() {
        let indexes = ranged(&["age"]);
        let store = boundary_people(&indexes).await;
        let reversed = Predicate::Between(Value::Int(31), Value::Int(30));
        let traversal = Traversal::v_has_where(&indexes, age(), reversed).unwrap();
        assert_eq!(store.ids(traversal).await, Vec::<String>::new());
        assert_eq!(store.ranges.get(), 0);
    }

    /// Given age has a range index and name only an equality index, then a range start is
    /// refused for neq, for a bool, and on name or an undeclared key, instead of scanning.
    #[tokio::test]
    async fn a_range_start_the_index_cannot_answer_is_refused() {
        let mut indexes = ranged(&["age"]);
        indexes.insert(name_key(), IndexKind::Equality);
        let neq = Predicate::Neq(Value::Int(30));
        assert_eq!(
            Traversal::v_has_where(&indexes, age(), neq.clone()),
            Err(GraphError::NotRangeIndexable(neq))
        );
        let flag = Predicate::Eq(Value::Bool(true));
        assert_eq!(
            Traversal::v_has_where(&indexes, age(), flag.clone()),
            Err(GraphError::NotRangeIndexable(flag))
        );
        let named = Predicate::Gt(Value::Str("a".into()));
        assert_eq!(
            Traversal::v_has_where(&indexes, name_key(), named.clone()),
            Err(GraphError::NotIndexed(name_key()))
        );
        let shoe = PropertyKey::parse("shoe").unwrap();
        assert_eq!(
            Traversal::v_has_where(&indexes, shoe.clone(), named),
            Err(GraphError::NotIndexed(shoe))
        );
    }

    /// Given the fixture graph plus range items for alice (42), bob (30) and carol (42),
    /// when out(knows) and age < 35 follow a start from age > 35, then alice and carol start,
    /// reach bob, carol and dave, and only bob (30) is kept.
    #[tokio::test]
    async fn steps_follow_a_range_start() {
        let mut store = Store::new();
        for (id, years) in [("alice", 42), ("bob", 30), ("carol", 42)] {
            let item = crate::keys::range_key(
                &age(),
                &Value::Int(years),
                &v(id),
                crate::domain::Shards::ONE,
            )
            .unwrap();
            store.items.insert(item, Item::Index);
        }
        let traversal =
            Traversal::v_has_where(&ranged(&["age"]), age(), Predicate::Gt(Value::Int(35)))
                .unwrap()
                .out(knows())
                .has_where(age(), Predicate::Lt(Value::Int(35)));
        assert_eq!(store.ids(traversal).await, vec!["bob"]);
    }

    /// Given alice knows bob and carol and likes dave, when out_e is taken with and without
    /// a label, then her outgoing edges come back; dave has none.
    #[tokio::test]
    async fn out_e_moves_onto_outgoing_edges() {
        let store = Store::new();
        assert_eq!(
            store.edge_names(start(&["alice"]).out_e(knows())).await,
            vec!["alice knows bob", "alice knows carol"]
        );
        assert_eq!(
            store.edge_names(start(&["alice"]).out_e(None)).await,
            vec!["alice knows bob", "alice knows carol", "alice likes dave"]
        );
        assert_eq!(
            store.edge_names(start(&["dave"]).out_e(None)).await,
            Vec::<String>::new()
        );
    }

    /// Given bob and carol know dave and alice likes him, when in_e is taken from dave,
    /// then those three edges come back, or only the likes edge for likes.
    #[tokio::test]
    async fn in_e_moves_onto_incoming_edges() {
        let store = Store::new();
        assert_eq!(
            store.edge_names(start(&["dave"]).in_e(None)).await,
            vec!["alice likes dave", "bob knows dave", "carol knows dave"]
        );
        assert_eq!(
            store
                .edge_names(start(&["dave"]).in_e(label("likes")))
                .await,
            vec!["alice likes dave"]
        );
    }

    /// Given alice knows bob and bob knows dave, when both_e(knows) is taken from bob,
    /// then both edges come back.
    #[tokio::test]
    async fn both_e_moves_onto_outgoing_and_incoming_edges() {
        let store = Store::new();
        assert_eq!(
            store.edge_names(start(&["bob"]).both_e(knows())).await,
            vec!["alice knows bob", "bob knows dave"]
        );
    }

    /// Given alice knows bob and carol, and bob and carol know dave, when in_v, out_v and
    /// both_v follow, then they reach each edge's target, its source, or both ends.
    #[tokio::test]
    async fn in_v_out_v_and_both_v_move_to_the_ends_of_each_edge() {
        let store = Store::new();
        let from_alice = || start(&["alice"]).out_e(knows());
        assert_eq!(store.ids(from_alice().in_v()).await, vec!["bob", "carol"]);
        assert_eq!(
            store.ids(from_alice().out_v()).await,
            vec!["alice", "alice"]
        );
        assert_eq!(
            store.ids(from_alice().both_v()).await,
            vec!["alice", "alice", "bob", "carol"]
        );
        let into_dave = || start(&["dave"]).in_e(knows());
        assert_eq!(store.ids(into_dave().out_v()).await, vec!["bob", "carol"]);
        assert_eq!(store.ids(into_dave().in_v()).await, vec!["dave", "dave"]);
    }

    /// Given dave's incoming edges, alice's outgoing ones and bob's knows edges both ways,
    /// when other_v follows, then it reaches the end the traverser did not come from.
    #[tokio::test]
    async fn other_v_moves_to_the_end_the_traverser_did_not_come_from() {
        let store = Store::new();
        assert_eq!(
            store.ids(start(&["dave"]).in_e(None).other_v()).await,
            vec!["alice", "bob", "carol"]
        );
        assert_eq!(
            store.ids(start(&["alice"]).out_e(None).other_v()).await,
            vec!["bob", "carol", "dave"]
        );
        assert_eq!(
            store.ids(start(&["bob"]).both_e(knows()).other_v()).await,
            vec!["alice", "dave"]
        );
    }

    /// Given eve knows herself, when both_e is taken, then the self-loop comes back twice,
    /// once per direction, and other_v leads back to eve from each; out_e and in_e reach it
    /// once, and both_v yields eve once per end.
    #[tokio::test]
    async fn both_e_reaches_a_self_loop_once_per_direction() {
        let store = Store::new();
        let eve = || start(&["eve"]);
        assert_eq!(
            store.edge_names(eve().both_e(None)).await,
            vec!["eve knows eve", "eve knows eve"]
        );
        assert_eq!(
            store.ids(eve().both_e(None).other_v()).await,
            vec!["eve", "eve"]
        );
        assert_eq!(store.ids(eve().out_e(None).other_v()).await, vec!["eve"]);
        assert_eq!(store.ids(eve().in_e(None).other_v()).await, vec!["eve"]);
        assert_eq!(
            store.ids(eve().out_e(None).both_v()).await,
            vec!["eve", "eve"]
        );
    }

    /// Given every fixture vertex as a start, alone and all together, when out, in_ and both
    /// are taken with each label and without, then they give the same bags as
    /// out_e().in_v(), in_e().out_v() and both_e().other_v().
    #[tokio::test]
    async fn vertex_steps_equal_their_edge_step_forms() {
        let store = Store::new();
        let everyone = ["alice", "bob", "carol", "dave", "eve"];
        let starts = everyone
            .iter()
            .map(|id| vec![*id])
            .chain([everyone.to_vec()]);
        for ids in starts {
            for l in [Some(knows()), Some(label("likes")), None] {
                let t = || start(&ids);
                let case = format!("{ids:?} {l:?}");
                assert_eq!(
                    store.ids(t().out(l.clone())).await,
                    store.ids(t().out_e(l.clone()).in_v()).await,
                    "out {case}"
                );
                assert_eq!(
                    store.ids(t().in_(l.clone())).await,
                    store.ids(t().in_e(l.clone()).out_v()).await,
                    "in {case}"
                );
                assert_eq!(
                    store.ids(t().both(l.clone())).await,
                    store.ids(t().both_e(l.clone()).other_v()).await,
                    "both {case}"
                );
            }
        }
    }

    fn since() -> PropertyKey {
        PropertyKey::parse("since").unwrap()
    }

    /// Given alice knows bob since 2019, knows carol since 2021 and close, and likes dave,
    /// when her outgoing edges are run for edges, then each comes with its properties,
    /// from the one query for alice and no vertex read beyond her.
    #[tokio::test]
    async fn edges_returns_the_edges_with_their_properties() {
        let store = Store::new();
        let edge =
            |target: &str, name: &str, properties: Vec<(PropertyKey, Value)>| EdgeWithProperties {
                edge: Edge {
                    source: v("alice"),
                    label: label(name),
                    target: v(target),
                },
                properties: properties.into_iter().collect(),
            };
        let close = PropertyKey::parse("close").unwrap();
        assert_eq!(
            store.edges(start(&["alice"]).out_e(None)).await,
            vec![
                edge("bob", "knows", vec![(since(), Value::Int(2019))]),
                edge(
                    "carol",
                    "knows",
                    vec![(since(), Value::Int(2021)), (close, Value::Bool(true))]
                ),
                edge("dave", "likes", vec![]),
            ]
        );
        assert_eq!((store.gets.get(), store.queries.get()), (1, 1));
    }

    /// Given alice is started from twice, when out_e(knows) is taken, then each of her edges
    /// comes back twice but she is queried once; both_e queries bob once per direction; a
    /// second hop queries bob and carol once each.
    #[tokio::test]
    async fn an_edge_hop_costs_one_query_per_distinct_vertex_and_direction() {
        let store = Store::new();
        assert_eq!(
            store
                .edge_names(start(&["alice", "alice"]).out_e(knows()))
                .await,
            vec![
                "alice knows bob",
                "alice knows bob",
                "alice knows carol",
                "alice knows carol"
            ]
        );
        assert_eq!((store.gets.get(), store.queries.get()), (1, 1));

        let store = Store::new();
        store.edge_names(start(&["bob"]).both_e(knows())).await;
        assert_eq!((store.gets.get(), store.queries.get()), (1, 2));

        let store = Store::new();
        let two_hops = start(&["alice"]).out_e(knows()).in_v().out_e(knows());
        assert_eq!(
            store.edge_names(two_hops).await,
            vec!["bob knows dave", "carol knows dave"]
        );
        assert_eq!((store.gets.get(), store.queries.get()), (1, 3));
    }

    /// Given alice's three outgoing edges, when in_v, out_v, other_v or both_v follow, then
    /// nothing is read beyond the start and nothing queried beyond the hop.
    #[tokio::test]
    async fn moving_from_an_edge_to_its_vertices_makes_no_storage_call() {
        let ends: [fn(Traversal<OnEdge>) -> Traversal; 4] = [
            Traversal::in_v,
            Traversal::out_v,
            Traversal::other_v,
            Traversal::both_v,
        ];
        for end in ends {
            let store = Store::new();
            store.ids(end(start(&["alice"]).out_e(None))).await;
            assert_eq!((store.gets.get(), store.queries.get()), (1, 1));
        }
    }

    /// Given alice, started from twice, knows bob and carol, when a filter or the vertices
    /// terminal follows in_v, then bob and carol are each read once, however many traversers
    /// and filters reach them.
    #[tokio::test]
    async fn a_vertex_reached_through_an_edge_is_read_once_when_needed() {
        let store = Store::new();
        let reached = || start(&["alice", "alice"]).out_e(knows()).in_v();
        let filtered = reached()
            .has_label(label("person"))
            .has(age(), Value::Int(42));
        assert_eq!(store.ids(filtered).await, vec!["carol", "carol"]);
        assert_eq!((store.gets.get(), store.queries.get()), (3, 1));

        let store = Store::new();
        let found = vertices(
            &reached(),
            |k| store.query_edges(k),
            |keys| store.get(keys),
            |keys| store.get_edges(keys),
            |k| store.query(k),
            no_tree_index,
            |r| store.range(r),
        )
        .await
        .unwrap();
        assert_eq!(found.len(), 4);
        assert_eq!((store.gets.get(), store.queries.get()), (3, 1));
    }

    /// Given ghost does not exist and dave has no outgoing edges, then no step after the empty
    /// frontier makes a storage call.
    #[tokio::test]
    async fn an_empty_edge_frontier_makes_no_storage_calls() {
        let store = Store::new();
        let from_ghost = start(&["ghost"]).out_e(None).in_v().both_e(None);
        assert_eq!(store.edge_names(from_ghost).await, Vec::<String>::new());
        assert_eq!((store.gets.get(), store.queries.get()), (1, 0));

        let store = Store::new();
        let past_dave = start(&["dave"]).out_e(None).other_v().in_e(None).out_v();
        assert_eq!(store.ids(past_dave).await, Vec::<String>::new());
        assert_eq!((store.gets.get(), store.queries.get()), (1, 1));
    }

    /// Given the knows edges from everyone: alice to bob since 2019, to carol since 2021 and
    /// close, bob to dave since 2022, carol to dave since the text "2020", eve to eve since
    /// 2020, when has(key, value) filters them, then only an equal value of the same type
    /// matches; alice likes dave, without since, never does.
    #[tokio::test]
    async fn has_keeps_edges_whose_property_equals_the_value() {
        let store = Store::new();
        let everyone = || start(&["alice", "bob", "carol", "dave", "eve"]);
        let knowing = || everyone().out_e(knows());
        assert_eq!(
            store
                .edge_names(knowing().has(since(), Value::Int(2020)))
                .await,
            vec!["eve knows eve"]
        );
        assert_eq!(
            store
                .edge_names(knowing().has(since(), Value::Str("2020".into())))
                .await,
            vec!["carol knows dave"]
        );
        let close = PropertyKey::parse("close").unwrap();
        assert_eq!(
            store
                .edge_names(knowing().has(close, Value::Bool(true)))
                .await,
            vec!["alice knows carol"]
        );
        assert_eq!(
            store
                .edge_names(everyone().out_e(None).has(since(), Value::Int(2019)))
                .await,
            vec!["alice knows bob"]
        );
    }

    /// Given the same edges, when has_where filters on since, then the text "2020" never
    /// compares with an integer, Neq included, and alice likes dave, without since, is dropped.
    #[tokio::test]
    async fn has_where_keeps_edges_whose_property_satisfies_the_predicate() {
        use Predicate::*;
        let store = Store::new();
        let edges = || start(&["alice", "bob", "carol", "dave", "eve"]).out_e(None);
        assert_eq!(
            store
                .edge_names(edges().has_where(since(), Gte(Value::Int(2020))))
                .await,
            vec!["alice knows carol", "bob knows dave", "eve knows eve"]
        );
        assert_eq!(
            store
                .edge_names(edges().has_where(since(), Neq(Value::Int(2019))))
                .await,
            vec!["alice knows carol", "bob knows dave", "eve knows eve"]
        );
        assert_eq!(
            store
                .edge_names(edges().has_where(since(), Lt(Value::Str("2021".into()))))
                .await,
            vec!["carol knows dave"]
        );
    }

    /// Given alice knows bob and carol and likes dave, when has_label filters her edges,
    /// then only edges of that label remain.
    #[tokio::test]
    async fn has_label_keeps_edges_of_that_label() {
        let store = Store::new();
        let edges = || start(&["alice"]).out_e(None);
        assert_eq!(
            store.edge_names(edges().has_label(label("likes"))).await,
            vec!["alice likes dave"]
        );
        assert_eq!(
            store.edge_names(edges().has_label(knows())).await,
            vec!["alice knows bob", "alice knows carol"]
        );
    }

    /// Given alice's three edges, when filters on label and properties follow, then the
    /// alice knows bob edge is found with the one query for alice and no vertex read beyond her.
    #[tokio::test]
    async fn edge_filters_make_no_storage_call() {
        let store = Store::new();
        let filtered = start(&["alice"])
            .out_e(None)
            .has_label(knows())
            .has(since(), Value::Int(2019))
            .has_where(since(), Predicate::Gt(Value::Int(0)));
        assert_eq!(store.edge_names(filtered).await, vec!["alice knows bob"]);
        assert_eq!((store.gets.get(), store.queries.get()), (1, 1));
    }

    /// Given eve's self-loop is reached in both directions, and bob's and carol's edges to dave
    /// twice each (dave is reached once from bob and once from carol), when dedup follows,
    /// then each edge stays once.
    #[tokio::test]
    async fn dedup_keeps_one_traverser_at_each_edge() {
        let store = Store::new();
        let looped = start(&["eve"]).both_e(None);
        assert_eq!(
            store.edge_names(looped.dedup()).await,
            vec!["eve knows eve"]
        );
        let into_dave = start(&["bob", "carol"]).out_e(knows()).in_v().in_e(knows());
        assert_eq!(
            store.edge_names(into_dave.clone()).await,
            vec![
                "bob knows dave",
                "bob knows dave",
                "carol knows dave",
                "carol knows dave"
            ]
        );
        assert_eq!(
            store.edge_names(into_dave.dedup()).await,
            vec!["bob knows dave", "carol knows dave"]
        );
    }

    /// Given alice has three outgoing edges, when the limit is 2, then two of the three come
    /// back; 0 keeps none and 9 keeps all.
    #[tokio::test]
    async fn limit_keeps_that_many_edge_traversers() {
        let store = Store::new();
        let edges = || start(&["alice"]).out_e(None);
        let all = ["alice knows bob", "alice knows carol", "alice likes dave"];
        let two = store.edge_names(edges().limit(2)).await;
        assert_eq!(two.len(), 2);
        assert!(two.iter().all(|e| all.contains(&e.as_str())));
        assert_ne!(two[0], two[1]);
        assert_eq!(
            store.edge_names(edges().limit(0)).await,
            Vec::<String>::new()
        );
        assert_eq!(store.edge_names(edges().limit(9)).await, all);
    }

    /// Given alice knows bob since 2019 and carol since 2021, bob knows dave since 2022 and
    /// carol knows dave since the text "2020", when a repeat body follows only knows edges
    /// since 2019 or later, then round 1 reaches bob and carol and round 2 dave once, through
    /// bob: the text never compares with an integer. Alice, bob and carol are queried once
    /// each, and only alice is read.
    #[tokio::test]
    async fn a_repeat_body_may_filter_on_edge_properties() {
        let store = Store::new();
        let recent = |b: Body| {
            b.out_e(knows())
                .has_where(since(), Predicate::Gte(Value::Int(2019)))
                .in_v()
        };
        let every = start(&["alice"]).repeat_emit(recent, 2);
        assert_eq!(store.ids(every).await, vec!["bob", "carol", "dave"]);
        assert_eq!((store.gets.get(), store.queries.get()), (1, 3));

        let store = Store::new();
        let last = start(&["alice"]).repeat(recent, 2);
        assert_eq!(store.ids(last).await, vec!["dave"]);
    }

    /// Given alice knows bob and carol, who both know dave, when out(knows) is taken twice,
    /// then each traverser's path lists the vertices it reached, and dave is reached by two
    /// different paths, both returned.
    #[tokio::test]
    async fn a_path_lists_the_vertex_each_hop_reached() {
        let store = Store::new();
        let two_hops = start(&["alice"]).out(knows()).out(knows());
        assert_eq!(
            store.paths(two_hops).await,
            vec!["alice > bob > dave", "alice > carol > dave"]
        );
        assert_eq!(
            store.paths(start(&["dave"]).in_(label("likes"))).await,
            vec!["dave > alice"]
        );
    }

    /// Given alice likes dave, when out_e, in_v and both_v are taken, then the path holds
    /// the vertex, the edge and the vertex reached; both_v gives one path per end.
    #[tokio::test]
    async fn a_path_through_edge_steps_holds_the_edges() {
        let store = Store::new();
        let likes = || start(&["alice"]).out_e(label("likes"));
        assert_eq!(
            store.paths(likes().in_v()).await,
            vec!["alice > alice likes dave > dave"]
        );
        assert_eq!(
            store.paths(likes().both_v()).await,
            vec![
                "alice > alice likes dave > alice",
                "alice > alice likes dave > dave"
            ]
        );
    }

    /// Given dave is known by bob and carol, when a traversal ends on edges, then each path
    /// ends with its edge.
    #[tokio::test]
    async fn an_edge_traversal_has_paths() {
        let store = Store::new();
        assert_eq!(
            store.paths(start(&["dave"]).in_e(knows())).await,
            vec!["dave > bob knows dave", "dave > carol knows dave"]
        );
    }

    /// Given eve knows herself, then out returns to her, both twice, and both_e reaches the
    /// self-loop once per direction.
    #[tokio::test]
    async fn a_self_loop_path_visits_its_vertex_again() {
        let store = Store::new();
        let eve = || start(&["eve"]);
        assert_eq!(store.paths(eve().out(knows())).await, vec!["eve > eve"]);
        assert_eq!(
            store.paths(eve().both(None)).await,
            vec!["eve > eve", "eve > eve"]
        );
        assert_eq!(
            store.paths(eve().both_e(None)).await,
            vec!["eve > eve knows eve", "eve > eve knows eve"]
        );
    }

    /// Given alice knows bob and carol, who both know dave, when the hop is repeated, then
    /// each round adds its vertices to the path; with emit every round's path comes back;
    /// a body of edge steps adds the edges too.
    #[tokio::test]
    async fn a_repeat_adds_each_round_to_the_path() {
        let store = Store::new();
        let alice = || start(&["alice"]);
        assert_eq!(
            store.paths(alice().repeat(|b| b.out(knows()), 2)).await,
            vec!["alice > bob > dave", "alice > carol > dave"]
        );
        assert_eq!(
            store
                .paths(alice().repeat_emit(|b| b.out(knows()), 2))
                .await,
            vec![
                "alice > bob",
                "alice > bob > dave",
                "alice > carol",
                "alice > carol > dave"
            ]
        );
        let edges = alice().repeat(|b| b.out_e(knows()).in_v(), 2);
        assert_eq!(
            store.paths(edges).await,
            vec![
                "alice > alice knows bob > bob > bob knows dave > dave",
                "alice > alice knows carol > carol > carol knows dave > dave"
            ]
        );
    }

    /// Given alice's neighbours bob, carol and dave, when filters, dedup and limit narrow
    /// them to bob, or her edges to the one to bob, then the path holds only the moves.
    #[tokio::test]
    async fn filters_dedup_and_limit_add_nothing_to_the_path() {
        let store = Store::new();
        let to_bob = start(&["alice"])
            .out(None)
            .has_label(label("person"))
            .has(age(), Value::Int(30))
            .has_where(age(), Predicate::Gte(Value::Int(0)))
            .dedup()
            .limit(5);
        assert_eq!(store.paths(to_bob).await, vec!["alice > bob"]);
        let edge_to_bob = start(&["alice"])
            .out_e(None)
            .has_label(knows())
            .has(since(), Value::Int(2019))
            .dedup()
            .limit(5);
        assert_eq!(
            store.paths(edge_to_bob).await,
            vec!["alice > alice knows bob"]
        );
    }

    /// Given two paths reach dave, when dedup follows, then one of them is kept: dedup looks
    /// at the current vertex only.
    #[tokio::test]
    async fn dedup_keeps_one_of_several_paths_to_a_vertex() {
        let store = Store::new();
        let once = start(&["alice"]).out(knows()).out(knows()).dedup();
        let kept = store.paths(once).await;
        assert_eq!(kept.len(), 1);
        assert!(["alice > bob > dave", "alice > carol > dave"].contains(&kept[0].as_str()));
    }

    /// Given an index item for alice at age 42, when steps follow the index start, then the
    /// path begins at the vertex it found.
    #[tokio::test]
    async fn a_path_from_an_index_start_begins_at_the_found_vertex() {
        let mut store = Store::new();
        store.items.insert(
            crate::keys::index_key(
                &age(),
                &Value::Int(42),
                &v("alice"),
                crate::domain::Shards::ONE,
            )
            .unwrap(),
            Item::Index,
        );
        let indexed = declared(&["age"]);
        let friends = Traversal::v_has(&indexed, age(), Value::Int(42))
            .unwrap()
            .out(knows());
        assert_eq!(
            store.paths(friends).await,
            vec!["alice > bob", "alice > carol"]
        );
    }

    /// Given fay knows gus, gus knows hal and hal knows fay, when out(knows) is repeated 3
    /// times, then the walk is back at fay, and its path went round the cycle once.
    #[tokio::test]
    async fn a_path_round_a_cycle_returns_to_its_start() {
        let store = Store::new();
        let round = start(&["fay"]).repeat(|b| b.out(knows()), 3);
        assert_eq!(store.paths(round).await, vec!["fay > gus > hal > fay"]);
    }

    /// Given alice is started from twice, when two hops are taken, then dave holds four
    /// traversers on two distinct paths; the paths terminal costs the same calls as ids:
    /// one read (alice), one query each for alice, bob and carol.
    #[tokio::test]
    async fn paths_cost_the_same_storage_calls_as_ids() {
        let twice = || start(&["alice", "alice"]).out(knows()).out(knows());
        let store = Store::new();
        assert_eq!(store.ids(twice()).await, vec!["dave"; 4]);
        assert_eq!((store.gets.get(), store.queries.get()), (1, 3));

        let store = Store::new();
        assert_eq!(
            store.paths(twice()).await,
            vec![
                "alice > bob > dave",
                "alice > bob > dave",
                "alice > carol > dave",
                "alice > carol > dave"
            ]
        );
        assert_eq!((store.gets.get(), store.queries.get()), (1, 3));
    }

    /// Given alice knows bob and carol, when out(knows) then in_(knows) leads back to alice,
    /// then simple_path drops both traversers; two hops to dave visit no vertex twice and
    /// stay. On edges, eve's self-loop followed to its end returns to eve and is dropped,
    /// while the loop itself is a new element and stays, once per direction.
    #[tokio::test]
    async fn simple_path_drops_a_traverser_that_returns_to_a_visited_element() {
        let store = Store::new();
        let back = start(&["alice"]).out(knows()).in_(knows());
        assert_eq!(store.ids(back.clone()).await, vec!["alice", "alice"]);
        assert_eq!(store.ids(back.simple_path()).await, Vec::<String>::new());
        let ahead = start(&["alice"]).out(knows()).out(knows()).simple_path();
        assert_eq!(store.ids(ahead).await, vec!["dave", "dave"]);

        let eve = || start(&["eve"]).both_e(None);
        assert_eq!(
            store.ids(eve().other_v().simple_path()).await,
            Vec::<String>::new()
        );
        assert_eq!(
            store.paths(eve().simple_path()).await,
            vec!["eve > eve knows eve", "eve > eve knows eve"]
        );
    }

    /// Given eve knows herself, when out(knows) and simple_path are repeated with a bound of
    /// 50, then round 1 returns to eve and is dropped: nothing is emitted, and eve is read
    /// and queried once, where the bound alone would query her 50 times.
    #[tokio::test]
    async fn simple_path_ends_a_repeat_on_a_self_loop() {
        let store = Store::new();
        let looped = start(&["eve"]).repeat_emit(|b| b.out(knows()).simple_path(), 50);
        assert_eq!(store.ids(looped).await, Vec::<String>::new());
        assert_eq!((store.gets.get(), store.queries.get()), (1, 1));

        let store = Store::new();
        store
            .ids(start(&["eve"]).repeat(|b| b.out(knows()), 50))
            .await;
        assert_eq!((store.gets.get(), store.queries.get()), (1, 50));
    }

    /// Given fay knows gus, gus knows hal and hal knows fay, when out(knows) and simple_path
    /// are repeated with a bound of 50, then rounds 1 and 2 reach gus and hal, round 3 returns
    /// to fay and is dropped, and the walk stops: one read (fay), one query each for fay, gus
    /// and hal, where the bound alone would query 50 times.
    #[tokio::test]
    async fn simple_path_ends_a_repeat_round_a_longer_cycle() {
        let store = Store::new();
        let walk = || start(&["fay"]).repeat_emit(|b| b.out(knows()).simple_path(), 50);
        assert_eq!(store.ids(walk()).await, vec!["gus", "hal"]);
        assert_eq!((store.gets.get(), store.queries.get()), (1, 3));
        assert_eq!(
            Store::new().paths(walk()).await,
            vec!["fay > gus", "fay > gus > hal"]
        );

        let store = Store::new();
        let bounded = start(&["fay"]).repeat_emit(|b| b.out(knows()), 50);
        assert_eq!(store.ids(bounded).await.len(), 50);
        assert_eq!((store.gets.get(), store.queries.get()), (1, 50));
    }

    /// Given alice and carol are 42, bob is 30 and dave has no age, when ordered by age, then
    /// ascending gives bob first and descending last, dave is dropped, and alice and carol,
    /// tied, keep the order they came in.
    #[tokio::test]
    async fn order_sorts_vertices_by_an_integer_property() {
        let store = Store::new();
        let people = || start(&["dave", "carol", "bob", "alice"]);
        assert_eq!(
            store.ordered_ids(people().order(age(), Order::Asc)).await,
            vec!["bob", "carol", "alice"]
        );
        assert_eq!(
            store.ordered_ids(people().order(age(), Order::Desc)).await,
            vec!["carol", "alice", "bob"]
        );
    }

    /// Given alice and carol tie at 42, when the same people come in two orders, then the
    /// tie keeps the incoming order, ascending and descending.
    #[tokio::test]
    async fn order_is_stable() {
        let store = Store::new();
        let sort = |ids, order| start(ids).order(age(), order);
        let ac = &["alice", "carol", "bob"];
        let ca = &["carol", "alice", "bob"];
        assert_eq!(
            store.ordered_ids(sort(ac, Order::Asc)).await,
            vec!["bob", "alice", "carol"]
        );
        assert_eq!(
            store.ordered_ids(sort(ca, Order::Asc)).await,
            vec!["bob", "carol", "alice"]
        );
        assert_eq!(
            store.ordered_ids(sort(ac, Order::Desc)).await,
            vec!["alice", "carol", "bob"]
        );
        assert_eq!(
            store.ordered_ids(sort(ca, Order::Desc)).await,
            vec!["carol", "alice", "bob"]
        );
    }

    /// Given the names "a", "a#", "a#b" and "ab", when ordered by name, then they sort
    /// byte-wise ('#' is below 'b'); z, without a name, is dropped.
    #[tokio::test]
    async fn order_sorts_vertices_by_a_string_property() {
        let store = boundary_people(&Indexes::new()).await;
        let named = |order| start(&EVERYONE).order(name_key(), order);
        assert_eq!(
            store.ordered_ids(named(Order::Asc)).await,
            vec!["x29", "x30", "x31", "y"]
        );
        assert_eq!(
            store.ordered_ids(named(Order::Desc)).await,
            vec!["y", "x31", "x30", "x29"]
        );
    }

    /// Given ranks of every type under one key, and none on r7, when ordered by rank, then
    /// bools come first (false, true), then integers (-2, 10), then strings ("B", "b"),
    /// and r7 is dropped.
    #[tokio::test]
    async fn order_sorts_mixed_types_by_type_then_value() {
        let mut store = Store::new();
        let ranks = [
            ("r1", Some(Value::Str("b".into()))),
            ("r2", Some(Value::Int(10))),
            ("r3", Some(Value::Bool(true))),
            ("r4", Some(Value::Int(-2))),
            ("r5", Some(Value::Bool(false))),
            ("r6", Some(Value::Str("B".into()))),
            ("r7", None),
        ];
        for (id, rank) in ranks {
            let record = Record {
                label: "thing".into(),
                properties: rank.map(|r| ("rank".to_owned(), r)).into_iter().collect(),
                degree: 0,
                revision: 0,
                born: String::new(),
                trees: BTreeMap::new(),
            };
            store.items.insert(vertex_key(&v(id)), Item::Vertex(record));
        }
        let rank = PropertyKey::parse("rank").unwrap();
        let all = || start(&["r1", "r2", "r3", "r4", "r5", "r6", "r7"]);
        assert_eq!(
            store
                .ordered_ids(all().order(rank.clone(), Order::Asc))
                .await,
            vec!["r5", "r3", "r4", "r2", "r6", "r1"]
        );
        assert_eq!(
            store.ordered_ids(all().order(rank, Order::Desc)).await,
            vec!["r1", "r6", "r2", "r4", "r3", "r5"]
        );
    }

    /// Given alice and carol are 42 and bob 30, when ordered by age descending and limited
    /// to 2, then the two oldest come back in order: a top n. On edges, the two earliest
    /// knows edges by since.
    #[tokio::test]
    async fn order_then_limit_keeps_the_first_n() {
        let store = Store::new();
        let oldest = start(&["bob", "alice", "carol"])
            .order(age(), Order::Desc)
            .limit(2);
        assert_eq!(store.ordered_ids(oldest).await, vec!["alice", "carol"]);
        let earliest = start(&["alice", "bob", "carol", "eve"])
            .out_e(knows())
            .order(since(), Order::Asc)
            .limit(2);
        assert_eq!(
            store.ordered_edge_names(earliest).await,
            vec!["alice knows bob", "eve knows eve"]
        );
    }

    /// Given ages ordered ascending, when has_label, has_where and simple_path follow, then
    /// the survivors keep the sorted order; on edges, has_label keeps it too.
    #[tokio::test]
    async fn order_then_a_filter_keeps_the_order() {
        let store = Store::new();
        let filtered = start(&["alice", "dave", "carol", "bob"])
            .order(age(), Order::Asc)
            .has_label(label("person"))
            .has_where(age(), Predicate::Gte(Value::Int(0)))
            .simple_path();
        assert_eq!(
            store.ordered_ids(filtered).await,
            vec!["bob", "alice", "carol"]
        );
        let edges = start(&["alice"])
            .out_e(None)
            .order(since(), Order::Desc)
            .has_label(knows());
        assert_eq!(
            store.ordered_edge_names(edges).await,
            vec!["alice knows carol", "alice knows bob"]
        );
    }

    /// Given bob (30) and alice (42) are started from twice, with carol (42) between, when
    /// ordered ascending, then the order is bob, bob, alice, carol, alice; dedup keeps the
    /// first per vertex, so alice stays before carol.
    #[tokio::test]
    async fn order_then_dedup_keeps_the_first_traverser_per_element() {
        let store = Store::new();
        let once = start(&["bob", "alice", "carol", "bob", "alice"])
            .order(age(), Order::Asc)
            .dedup();
        assert_eq!(store.ordered_ids(once).await, vec!["bob", "alice", "carol"]);
    }

    /// Given the knows edges since 2019 (alice-bob), 2021 (alice-carol), 2022 (bob-dave),
    /// the text "2020" (carol-dave) and 2020 (eve-eve), and alice likes dave without since,
    /// when ordered by since, then integers sort numerically before the text, the likes edge
    /// is dropped, and no vertex is read beyond the five starts.
    #[tokio::test]
    async fn order_sorts_edges_by_an_edge_property_without_reading_vertices() {
        let store = Store::new();
        let everyone = || start(&["alice", "bob", "carol", "dave", "eve"]).out_e(None);
        assert_eq!(
            store
                .ordered_edge_names(everyone().order(since(), Order::Asc))
                .await,
            vec![
                "alice knows bob",
                "eve knows eve",
                "alice knows carol",
                "bob knows dave",
                "carol knows dave"
            ]
        );
        assert_eq!((store.gets.get(), store.queries.get()), (5, 5));

        let store = Store::new();
        assert_eq!(
            store
                .ordered_edge_names(everyone().order(since(), Order::Desc))
                .await,
            vec![
                "carol knows dave",
                "bob knows dave",
                "alice knows carol",
                "eve knows eve",
                "alice knows bob"
            ]
        );
        assert_eq!((store.gets.get(), store.queries.get()), (5, 5));
    }

    /// Given alice is started from twice and her three neighbours are each reached twice,
    /// when two orders and the vertices terminal follow, then alice, bob, carol and dave are
    /// each read once and alice queried once; dave, without an age, is dropped.
    #[tokio::test]
    async fn order_on_vertices_reads_each_vertex_once() {
        let store = Store::new();
        let sorted = start(&["alice", "alice"])
            .out(None)
            .order(age(), Order::Asc)
            .order(age(), Order::Desc);
        let found = vertices(
            &sorted,
            |k| store.query_edges(k),
            |keys| store.get(keys),
            |keys| store.get_edges(keys),
            |k| store.query(k),
            no_tree_index,
            |r| store.range(r),
        )
        .await
        .unwrap();
        let found: Vec<&str> = found.iter().map(|v| v.id.as_str()).collect();
        assert_eq!(found, vec!["carol", "carol", "bob", "bob"]);
        assert_eq!((store.gets.get(), store.queries.get()), (4, 1));
    }

    impl Store {
        /// The fixture plus `n` people p000, p001, ... without properties or edges.
        fn with_people(n: usize) -> Self {
            let mut store = Store::new();
            for i in 0..n {
                let record = Record {
                    label: "person".into(),
                    properties: BTreeMap::new(),
                    degree: 0,
                    revision: 0,
                    born: String::new(),
                    trees: BTreeMap::new(),
                };
                let key = vertex_key(&v(&format!("p{i:03}")));
                store.items.insert(key, Item::Vertex(record));
            }
            store
        }

        /// The size of each batch read, largest first: batches may run in any order.
        fn batch_sizes(&self) -> Vec<usize> {
            let mut sizes = self.batches.borrow().clone();
            sizes.sort_by(|a, b| b.cmp(a));
            sizes
        }
    }

    fn people(n: usize) -> Vec<String> {
        (0..n).map(|i| format!("p{i:03}")).collect()
    }

    /// Given alice knows bob and carol and likes dave, when out(None) is filtered by label,
    /// then alice is read in one batch and bob, carol and dave together in a second.
    #[tokio::test]
    async fn a_frontier_is_read_in_one_batch() {
        let store = Store::new();
        let people = start(&["alice"]).out(None).has_label(label("person"));
        assert_eq!(store.ids(people).await, vec!["bob", "carol"]);
        assert_eq!(*store.batches.borrow(), vec![1, 3]);
        assert_eq!(store.gets.get(), 4);
    }

    /// Given 250 more people, when a traversal starts from all of them, then they are read in
    /// three batches of 100, 100 and 50.
    #[tokio::test]
    async fn vertices_beyond_one_batch_are_read_in_batches_of_100() {
        let store = Store::with_people(250);
        let all = Traversal::v(people(250).iter().map(|id| v(id)));
        assert_eq!(store.ids(all).await, people(250));
        assert_eq!(store.batch_sizes(), vec![100, 100, 50]);
        assert_eq!(store.gets.get(), 250);
    }

    /// Given two paths from alice to dave, when dave's two traversers are filtered by label,
    /// then dave is in his batch once (the fake refuses a key twice) and both traversers stay.
    #[tokio::test]
    async fn a_vertex_reached_twice_is_in_its_batch_once() {
        let store = Store::new();
        let robots = start(&["alice"])
            .out(knows())
            .out(knows())
            .has_label(label("robot"));
        assert_eq!(store.ids(robots).await, vec!["dave", "dave"]);
        assert_eq!(*store.batches.borrow(), vec![1, 1]);
    }

    /// Given bob and carol were read by a label filter, when a property filter follows,
    /// then it makes no further batch read.
    #[tokio::test]
    async fn a_second_filter_reads_no_vertex_again() {
        let store = Store::new();
        let aged = start(&["alice"])
            .out(knows())
            .has_label(label("person"))
            .has(age(), Value::Int(42));
        assert_eq!(store.ids(aged).await, vec!["carol"]);
        assert_eq!(*store.batches.borrow(), vec![1, 2]);
    }

    /// Given no start ids, or dave without outgoing edges, when a filter follows, then the
    /// empty frontier makes no batch read; an index start followed by a hop makes none either.
    #[tokio::test]
    async fn an_empty_frontier_or_no_vertex_step_reads_no_batch() {
        let store = Store::new();
        let nobody = start(&[]).has_label(label("person"));
        assert_eq!(store.ids(nobody).await, Vec::<String>::new());
        assert_eq!(store.batches.borrow().len(), 0);

        let after_dave = start(&["dave"]).out(None).has_label(label("person"));
        assert_eq!(store.ids(after_dave).await, Vec::<String>::new());
        assert_eq!(*store.batches.borrow(), vec![1]);

        let mut store = Store::new();
        store.items.insert(
            crate::keys::index_key(
                &age(),
                &Value::Int(42),
                &v("alice"),
                crate::domain::Shards::ONE,
            )
            .unwrap(),
            Item::Index,
        );
        let friends = Traversal::v_has(&declared(&["age"]), age(), Value::Int(42))
            .unwrap()
            .out(knows());
        assert_eq!(store.ids(friends).await, vec!["bob", "carol"]);
        assert_eq!(store.batches.borrow().len(), 0);
    }

    /// Given 250 more people and a store that fails the batch holding p150, when a traversal
    /// starts from all of them, then it fails with that storage error.
    #[tokio::test]
    async fn a_failed_batch_fails_the_traversal() {
        let store = Store::with_people(250);
        let all = Traversal::v(people(250).iter().map(|id| v(id)));
        let p150 = vertex_key(&v("p150"));
        let get = |keys: Vec<Key>| {
            let (fails, store) = (keys.contains(&p150), &store);
            async move {
                match fails {
                    true => Err(StoreError::Other("throttled".into())),
                    false => store.get(keys).await,
                }
            }
        };
        let found = ids(
            &all,
            |k| store.query_edges(k),
            get,
            |keys| store.get_edges(keys),
            |k| store.query(k),
            no_tree_index,
            |r| store.range(r),
        )
        .await;
        assert_eq!(found, Err(GraphError::Storage("throttled".into())));
    }

    /// Given alice knows bob and carol, who both know dave (a robot), bob and carol know only
    /// dave, and eve knows only herself, when the four are kept where two knows hops reach a
    /// robot, then only alice is kept, and not keeps the others. Each sub-hop queries each
    /// distinct vertex once and dave is read once, in the run's cache: 4 + 4 queries and 5 reads.
    #[tokio::test]
    async fn where_and_not_run_a_multi_hop_sub_traversal() {
        let four = || start(&["alice", "bob", "carol", "eve"]);
        let robot_friend = |b: Body| b.out(knows()).out(knows()).has_label(label("robot"));
        let store = Store::new();
        assert_eq!(store.ids(four().where_(robot_friend)).await, vec!["alice"]);
        assert_eq!((store.gets.get(), store.queries.get()), (5, 8));
        let store = Store::new();
        assert_eq!(
            store.ids(four().not(robot_friend)).await,
            vec!["bob", "carol", "eve"]
        );
        assert_eq!((store.gets.get(), store.queries.get()), (5, 8));
    }

    /// Given alice started twice, so dave is reached by four traversers, when they are kept
    /// where dave has an incoming likes edge, then all four stay and dave's sub-traversal runs
    /// once: one query beyond the three of the hops; not drops all four at the same cost.
    #[tokio::test]
    async fn where_evaluates_each_distinct_element_once() {
        let daves = || start(&["alice", "alice"]).out(knows()).out(knows());
        let liked = |b: Body| b.in_(label("likes"));
        let store = Store::new();
        assert_eq!(
            store.ids(daves().where_(liked)).await,
            vec!["dave", "dave", "dave", "dave"]
        );
        assert_eq!((store.gets.get(), store.queries.get()), (1, 4));
        let store = Store::new();
        assert_eq!(store.ids(daves().not(liked)).await, Vec::<String>::new());
        assert_eq!((store.gets.get(), store.queries.get()), (1, 4));
    }

    /// Given dave has no outgoing edges, when where and not follow his empty out hop, then
    /// both yield nothing and make no storage call beyond the start and the hop.
    #[tokio::test]
    async fn where_and_not_on_an_empty_frontier_make_no_storage_calls() {
        let store = Store::new();
        let nobody = || start(&["dave"]).out(None);
        assert_eq!(
            store.ids(nobody().where_(|b| b.out(None))).await,
            Vec::<String>::new()
        );
        assert_eq!(
            store
                .ids(nobody().not(|b| b.has_label(label("robot"))))
                .await,
            Vec::<String>::new()
        );
        assert_eq!((store.gets.get(), store.queries.get()), (2, 2));
    }

    /// Given bob and carol each know only dave, when dedup or limit(1) ends the sub-traversal,
    /// then they act per element: both are kept, though a dedup over both would keep one dave.
    #[tokio::test]
    async fn dedup_and_limit_in_a_sub_traversal_act_per_element() {
        let store = Store::new();
        let two = || start(&["bob", "carol"]);
        assert_eq!(
            store.ids(two().where_(|b| b.out(knows()).dedup())).await,
            vec!["bob", "carol"]
        );
        assert_eq!(
            store
                .ids(start(&["alice", "bob", "carol"]).where_(|b| b.out(knows()).limit(1)))
                .await,
            vec!["alice", "bob", "carol"]
        );
        assert_eq!(
            store.ids(two().where_(|b| b.out(knows()).limit(0))).await,
            Vec::<String>::new()
        );
    }

    /// Given the cycle fay, gus, hal, when the sub-traversal needs a simple path, then three
    /// hops back to fay fail it and two pass: simple_path sees the path from the element on.
    #[tokio::test]
    async fn simple_path_in_a_sub_traversal_starts_at_the_element() {
        let store = Store::new();
        let three = |b: Body| b.out(knows()).out(knows()).out(knows()).simple_path();
        assert_eq!(
            store.ids(start(&["fay"]).where_(three)).await,
            Vec::<String>::new()
        );
        assert_eq!(store.ids(start(&["fay"]).not(three)).await, vec!["fay"]);
        let two = |b: Body| b.out(knows()).out(knows()).simple_path();
        assert_eq!(store.ids(start(&["fay"]).where_(two)).await, vec!["fay"]);
    }

    /// Given alice knows bob and carol and both know dave, when where follows an order, then the
    /// kept traversers stay in that order and their paths gain nothing.
    #[tokio::test]
    async fn where_and_not_keep_the_order_and_the_paths() {
        let store = Store::new();
        let sorted = || start(&["bob", "alice", "carol"]).order(age(), Order::Desc);
        assert_eq!(
            store.ordered_ids(sorted().where_(|b| b.out(knows()))).await,
            vec!["alice", "carol", "bob"]
        );
        assert_eq!(
            store
                .ordered_ids(sorted().not(|b| b.out(label("likes"))))
                .await,
            vec!["carol", "bob"]
        );
        let kept = start(&["alice"]).out(knows()).where_(|b| b.out(knows()));
        assert_eq!(
            store.paths(kept).await,
            vec!["alice > bob", "alice > carol"]
        );
    }

    /// Given alice knows bob, alice knows carol and bob knows dave, when alice's and bob's knows
    /// edges in both directions are kept where their other end is 30, then only alice knows bob
    /// as reached from alice stays: the same edge reached from bob leads to alice (42).
    #[tokio::test]
    async fn where_on_edges_tells_the_directions_of_an_edge_apart() {
        let store = Store::new();
        let thirty = |e: Body<OnEdge>| e.other_v().has(age(), Value::Int(30));
        let edges = start(&["alice", "bob"]).both_e(knows()).where_(thirty);
        assert_eq!(store.edge_names(edges).await, vec!["alice knows bob"]);
        let likes = start(&["alice"])
            .out_e(None)
            .where_(|e| e.in_v().has_label(label("robot")));
        assert_eq!(store.edge_names(likes).await, vec!["alice likes dave"]);
    }

    /// Given alice's neighbours bob, carol (people) and dave (a robot), when not holds a label
    /// filter, then it is the negative label filter, at a filter's cost.
    #[tokio::test]
    async fn not_with_a_label_filter_drops_that_label() {
        let store = Store::new();
        let others = start(&["alice"])
            .out(None)
            .not(|b| b.has_label(label("person")));
        assert_eq!(store.ids(others).await, vec!["dave"]);
        assert_eq!((store.gets.get(), store.queries.get()), (4, 1));
    }

    /// Given alice knows bob and carol, who know dave, who knows nobody, when a repeat body keeps
    /// only people who know someone, then round 1 keeps bob and carol and round 2 drops dave.
    #[tokio::test]
    async fn where_runs_in_a_repeat_body() {
        let store = Store::new();
        let body = |b: Body| b.out(knows()).where_(|b| b.out(knows()));
        assert_eq!(
            store.ids(start(&["alice"]).repeat_emit(body, 2)).await,
            vec!["bob", "carol"]
        );
    }

    /// Given alice knows bob and carol and likes dave, when a union takes her knows neighbours
    /// and all her neighbours, then bob and carol come twice, at one query per branch.
    #[tokio::test]
    async fn union_keeps_the_duplicates_of_overlapping_branches() {
        let store = Store::new();
        let both =
            start(&["alice"]).union(|u| u.branch(|b| b.out(knows())).branch(|b| b.out(None)));
        assert_eq!(
            store.ids(both).await,
            vec!["bob", "bob", "carol", "carol", "dave"]
        );
        assert_eq!((store.gets.get(), store.queries.get()), (1, 2));
    }

    /// Given alice knows bob and carol, when a union has the identity branch and a knows hop,
    /// then alice herself comes back with her neighbours, and her path stays "alice".
    #[tokio::test]
    async fn union_with_an_identity_branch_keeps_the_traverser_itself() {
        let store = Store::new();
        let with_self = || start(&["alice"]).union(|u| u.branch(|b| b).branch(|b| b.out(knows())));
        assert_eq!(store.ids(with_self()).await, vec!["alice", "bob", "carol"]);
        assert_eq!(
            store.paths(with_self()).await,
            vec!["alice", "alice > bob", "alice > carol"]
        );
    }

    /// Given alice likes dave, when a union's branches pass through edges, then the paths
    /// record each branch's own moves, and steps after the union extend them.
    #[tokio::test]
    async fn paths_continue_through_a_union_branch() {
        let store = Store::new();
        let likes = |b: Body| b.out_e(label("likes")).in_v();
        let walked = start(&["alice"]).union(|u| u.branch(|b| b).branch(likes));
        assert_eq!(
            store.paths(walked.clone()).await,
            vec!["alice", "alice > alice likes dave > dave"]
        );
        assert_eq!(
            store.paths(walked.out(knows())).await,
            vec!["alice > bob", "alice > carol"]
        );
    }

    /// Given alice's edges knows bob, knows carol and likes dave, when a union on edges takes
    /// each edge's target and its source, then every target comes once and alice three times.
    #[tokio::test]
    async fn union_branches_may_start_on_edges() {
        let store = Store::new();
        let ends = start(&["alice"])
            .out_e(None)
            .union(|u| u.branch(|e| e.in_v()).branch(|e| e.out_v()));
        assert_eq!(
            store.ids(ends).await,
            vec!["alice", "alice", "alice", "bob", "carol", "dave"]
        );
    }

    /// Given alice knows bob and carol, both know dave, and alice likes dave, when a repeat body
    /// is a union of knows and likes, then round 1 reaches bob, carol and dave and round 2 dave
    /// twice; each round queries each distinct vertex once per branch: 2 + 6 queries.
    #[tokio::test]
    async fn union_runs_in_a_repeat_body() {
        let store = Store::new();
        let body = |b: Body| {
            b.union(|u| {
                u.branch(|b| b.out(knows()))
                    .branch(|b| b.out(label("likes")))
            })
        };
        assert_eq!(
            store.ids(start(&["alice"]).repeat_emit(body, 2)).await,
            vec!["bob", "carol", "dave", "dave", "dave"]
        );
        assert_eq!((store.gets.get(), store.queries.get()), (1, 8));
    }

    /// Given eve knows herself, when one branch of a union needs a simple path, then the run
    /// tracks paths for it: that branch drops eve's way back to herself, the other keeps it.
    #[tokio::test]
    async fn simple_path_in_a_union_branch_sees_the_path() {
        let store = Store::new();
        let looped = start(&["eve"]).union(|u| {
            u.branch(|b| b.out(knows()).simple_path())
                .branch(|b| b.out(knows()))
        });
        assert_eq!(store.ids(looped).await, vec!["eve"]);
    }

    /// Given an order, when a union follows, then the order is no longer specified: the result
    /// is the bag of both branches (compared sorted). A union without branches yields nothing,
    /// and so does a union on an empty frontier, which makes no storage call.
    #[tokio::test]
    async fn union_makes_the_order_unspecified_and_may_be_empty() {
        let store = Store::new();
        let twice = start(&["bob", "alice"])
            .order(age(), Order::Asc)
            .union(|u| u.branch(|b| b).branch(|b| b));
        assert_eq!(store.ids(twice).await, vec!["alice", "alice", "bob", "bob"]);

        let store = Store::new();
        let none = start(&["alice"]).union::<OnEdge>(|u| u).in_v();
        assert_eq!(store.ids(none).await, Vec::<String>::new());
        let nobody = start(&["dave"]).out(None).union(|u| {
            u.branch(|b| b.out(None))
                .branch(|b| b.has_label(label("robot")))
        });
        assert_eq!(store.ids(nobody).await, Vec::<String>::new());
        assert_eq!((store.gets.get(), store.queries.get()), (2, 1));
    }

    impl Store {
        /// The number of traversers the traversal ends with.
        async fn count<At>(&self, traversal: Traversal<At>) -> usize {
            let found = count(
                &traversal,
                |k| self.query_edges(k),
                |keys| self.get(keys),
                |keys| self.get_edges(keys),
                |k| self.query(k),
                no_tree_index,
                |r| self.range(r),
            )
            .await;
            found.unwrap()
        }
    }

    /// Given alice knows bob and carol and likes dave, when alice is started twice and her
    /// neighbours counted, then all six traversers count, at one query and no vertex read
    /// beyond the start; unchecked starts count without any read, edges count too, and an
    /// empty result counts zero.
    #[tokio::test]
    async fn count_counts_traversers_without_reading_vertices() {
        let store = Store::new();
        assert_eq!(store.count(start(&["alice", "alice"]).out(None)).await, 6);
        assert_eq!((store.gets.get(), store.queries.get()), (1, 1));

        let store = Store::new();
        let unchecked = Traversal::v_unchecked([v("alice"), v("ghost")]).out(knows());
        assert_eq!(store.count(unchecked).await, 2);
        assert_eq!(
            store
                .count(Traversal::v_unchecked([v("alice")]).out_e(None))
                .await,
            3
        );
        assert_eq!(
            store
                .count(Traversal::v_unchecked([v("dave")]).out(None))
                .await,
            0
        );
        assert_eq!((store.gets.get(), store.queries.get()), (0, 4));
    }

    impl Store {
        /// The values of `key` the traversal ends with, as returned.
        async fn values<At>(&self, traversal: Traversal<At>, key: &PropertyKey) -> Vec<Value> {
            let found = values(
                &traversal,
                key,
                |k| self.query_edges(k),
                |keys| self.get(keys),
                |keys| self.get_edges(keys),
                |k| self.query(k),
                no_tree_index,
                |r| self.range(r),
            )
            .await;
            found.unwrap()
        }

        /// The rows of `keys` the traversal ends with, sorted.
        async fn value_rows<At>(
            &self,
            traversal: Traversal<At>,
            keys: &[PropertyKey],
        ) -> Vec<Vec<Option<Value>>> {
            let found = value_rows(
                &traversal,
                keys,
                |k| self.query_edges(k),
                |keys| self.get(keys),
                |keys| self.get_edges(keys),
                |k| self.query(k),
                no_tree_index,
                |r| self.range(r),
            )
            .await;
            let mut found = found.unwrap();
            found.sort();
            found
        }
    }

    /// Given bob (30), carol (42) and dave (no age) are alice's neighbours, when their ages are
    /// asked for, then bob's and carol's come back and dave contributes nothing; after an
    /// order the values come in that order; an unknown id and an empty result give nothing.
    #[tokio::test]
    async fn values_returns_a_property_of_each_vertex() {
        let store = Store::new();
        let mut ages = store.values(start(&["alice"]).out(None), &age()).await;
        ages.sort();
        assert_eq!(ages, vec![Value::Int(30), Value::Int(42)]);
        assert_eq!((store.gets.get(), store.queries.get()), (4, 1));

        let sorted = start(&["carol", "dave", "alice", "bob"]).order(age(), Order::Asc);
        assert_eq!(
            store.values(sorted, &age()).await,
            vec![Value::Int(30), Value::Int(42), Value::Int(42)]
        );
        let unknown = Traversal::v_unchecked([v("ghost"), v("bob")]);
        assert_eq!(store.values(unknown, &age()).await, vec![Value::Int(30)]);
        assert_eq!(
            store.values(start(&["dave"]).out(None), &age()).await,
            Vec::<Value>::new()
        );
    }

    /// Given alice's edges knows bob (since 2019), knows carol (since 2021, close) and likes
    /// dave (none), when their since values are asked for, then the two come back from the
    /// edges themselves, with no vertex read beyond alice.
    #[tokio::test]
    async fn values_returns_a_property_of_each_edge_without_reading_vertices() {
        let store = Store::new();
        let mut since = store.values(start(&["alice"]).out_e(None), &since()).await;
        since.sort();
        assert_eq!(since, vec![Value::Int(2019), Value::Int(2021)]);
        assert_eq!((store.gets.get(), store.queries.get()), (1, 1));
    }

    /// Given the same neighbours and edges, when rows of two keys are asked for, then each
    /// existing element gives a row, None where it lacks a key; an unknown id gives no row.
    #[tokio::test]
    async fn value_rows_return_optional_values_of_several_keys() {
        let store = Store::new();
        let colour = PropertyKey::parse("colour").unwrap();
        let close = PropertyKey::parse("close").unwrap();
        let people = Traversal::v_unchecked([v("bob"), v("ghost"), v("dave")]);
        assert_eq!(
            store.value_rows(people, &[age(), colour]).await,
            vec![vec![None, None], vec![Some(Value::Int(30)), None]]
        );
        assert_eq!(
            store
                .value_rows(start(&["alice"]).out_e(None), &[since(), close])
                .await,
            vec![
                vec![None, None],
                vec![Some(Value::Int(2019)), None],
                vec![Some(Value::Int(2021)), Some(Value::Bool(true))]
            ]
        );
    }

    /// Runs one group_count terminal on the fixture.
    macro_rules! grouped {
        ($store:expr, $terminal:ident ($traversal:expr $(, $key:expr)?)) => {{
            let store = &$store;
            $terminal(
                &$traversal,
                $($key,)?
                |k| store.query_edges(k),
                |keys| store.get(keys),
                |keys| store.get_edges(keys),
                |k| store.query(k),
                no_tree_index,
                |r| store.range(r),
            )
            .await
            .unwrap()
        }};
    }

    /// Given alice knows bob and carol and likes dave, and bob and carol know dave, when the
    /// neighbours of alice, bob and carol are counted per vertex, then dave has 3 and is the
    /// top 1 after a sort, without a vertex read beyond the start; edges count per edge.
    #[tokio::test]
    async fn group_count_counts_traversers_per_element() {
        let store = Store::new();
        let three = start(&["alice", "bob", "carol"]).out(None);
        let counts = grouped!(store, group_count(three));
        let vertex = |id: &str| Element::Vertex(v(id));
        assert_eq!(
            counts,
            BTreeMap::from([
                (vertex("bob"), 1),
                (vertex("carol"), 1),
                (vertex("dave"), 3)
            ])
        );
        assert_eq!((store.gets.get(), store.queries.get()), (3, 3));
        let mut most: Vec<(Element, usize)> = counts.into_iter().collect();
        most.sort_by(|(_, a), (_, b)| b.cmp(a));
        assert_eq!(most[0], (vertex("dave"), 3));

        let edges = start(&["alice", "bob"]).both_e(knows());
        let edge = |s: &str, t: &str| {
            Element::Edge(Edge {
                source: v(s),
                label: knows(),
                target: v(t),
            })
        };
        assert_eq!(
            grouped!(store, group_count(edges)),
            BTreeMap::from([
                (edge("alice", "bob"), 2),
                (edge("alice", "carol"), 1),
                (edge("bob", "dave"), 1)
            ])
        );
        let nobody = start(&["dave"]).out(None);
        assert_eq!(grouped!(store, group_count(nobody)), BTreeMap::new());
    }

    /// Given alice's neighbours bob, carol (people) and dave (a robot), and her edges knows,
    /// knows and likes, when counted per label, then vertices are read for their labels and
    /// edges are not; an unknown id is not counted.
    #[tokio::test]
    async fn group_count_by_label_counts_per_label() {
        let store = Store::new();
        let neighbours = start(&["alice"]).out(None);
        assert_eq!(
            grouped!(store, group_count_by_label(neighbours)),
            BTreeMap::from([(label("person"), 2), (label("robot"), 1)])
        );
        assert_eq!(store.gets.get(), 4);
        let edges = Traversal::v_unchecked([v("alice")]).out_e(None);
        assert_eq!(
            grouped!(store, group_count_by_label(edges)),
            BTreeMap::from([(knows(), 2), (label("likes"), 1)])
        );
        assert_eq!(store.gets.get(), 4);
        let unknown = Traversal::v_unchecked([v("ghost"), v("dave")]);
        assert_eq!(
            grouped!(store, group_count_by_label(unknown)),
            BTreeMap::from([(label("robot"), 1)])
        );
    }

    /// Given alice and carol aged 42, bob 30 and dave without an age, and knows edges since
    /// 2019, 2021, 2022, the text "2020" and 2020, when counted by that property, then each value
    /// counts its elements, values of different types stay apart and dave is not counted.
    #[tokio::test]
    async fn group_count_by_counts_per_property_value() {
        let store = Store::new();
        let four = start(&["alice", "bob", "carol", "dave"]);
        assert_eq!(
            grouped!(store, group_count_by(four, &age())),
            BTreeMap::from([(Value::Int(30), 1), (Value::Int(42), 2)])
        );
        let edges = start(&["alice", "bob", "carol", "eve"]).out_e(knows());
        assert_eq!(
            grouped!(store, group_count_by(edges, &since())),
            BTreeMap::from([
                (Value::Int(2019), 1),
                (Value::Int(2020), 1),
                (Value::Int(2021), 1),
                (Value::Int(2022), 1),
                (Value::Str("2020".into()), 1)
            ])
        );
        let nobody = start(&["dave"]).out(None);
        assert_eq!(
            grouped!(store, group_count_by(nobody, &age())),
            BTreeMap::new()
        );
    }

    impl Store {
        /// The fixture plus a made-up hierarchy for effective permissions: root contains a,
        /// a contains b, b contains c (label node), also as the tree nodes; users ann, ben, cat and dan, each with
        /// their id as name. ann administrates root and reads b; ben writes a and is blocked
        /// on root; cat administrates root and is blocked on b; dan has no access edge.
        fn with_grants() -> Self {
            let mut store = Store::new();
            let vertex = |label: &str, name: Option<&str>| {
                let name = name.map(|n| (name_key().as_str().to_owned(), Value::Str(n.into())));
                Item::Vertex(Record {
                    label: label.into(),
                    properties: name.into_iter().collect(),
                    degree: 0,
                    revision: 0,
                    born: String::new(),
                    trees: BTreeMap::new(),
                })
            };
            // The nodes tree holds what attaching the contains edges writes on the vertices.
            let chain = ["root", "a", "b", "c"];
            for (depth, node) in chain.into_iter().enumerate() {
                let mut item = vertex("node", None);
                if let Item::Vertex(record) = &mut item {
                    let place = Place {
                        ancestors: chain[..depth].iter().map(|a| a.to_string()).collect(),
                        children: u64::from(depth < 3),
                        path: None,
                    };
                    record.trees.insert("nodes".into(), place);
                }
                store.items.insert(vertex_key(&v(node)), item);
            }
            for user in ["ann", "ben", "cat", "dan"] {
                store
                    .items
                    .insert(vertex_key(&v(user)), vertex("user", Some(user)));
            }
            let edges = [
                ("root", "contains", "a"),
                ("a", "contains", "b"),
                ("b", "contains", "c"),
                ("ann", "administrates", "root"),
                ("ann", "reads", "b"),
                ("ben", "writes", "a"),
                ("ben", "blocked", "root"),
                ("cat", "administrates", "root"),
                ("cat", "blocked", "b"),
            ];
            for (source, name, target) in edges {
                let edge = Edge {
                    source: v(source),
                    label: label(name),
                    target: v(target),
                };
                for direction in [Direction::Out, Direction::In] {
                    let item = Item::Edge(BTreeMap::new());
                    store.items.insert(edge_key(direction, &edge), item);
                }
            }
            store
        }
    }

    /// The deepest node of [`Store::with_grants`] is 3 levels below the root.
    const DEPTH: usize = 3;

    /// The effective access of `user` on `node`: no block from the user on the node or above
    /// it (one not over a union of every walk up of 0..=DEPTH hops, as a sub-traversal holds
    /// no repeat), then the user's grants on the node and above it, each with its path. The
    /// nearest grant, the shortest path, is picked here: the language has no step for it.
    async fn effective(store: &Store, user: &str, node: &str) -> Option<String> {
        let up = |b: Body| b.in_(label("contains"));
        let theirs = |e: Body<OnEdge>| e.out_v().has(name_key(), Value::Str(user.into()));
        let chain = |u: Union<OnVertex, OnVertex>| {
            (0..=DEPTH).fold(u, |u, hops| {
                u.branch(move |b| (0..hops).fold(b, |b, _| up(b)))
            })
        };
        let grants = Labels::any_of(["administrates", "writes", "reads"].map(label));
        let access = start(&[node])
            .not(|b| b.union(chain).in_e(label("blocked")).where_(theirs))
            .repeat_with(up, Repeat::emit_first(DEPTH))
            .in_e(grants)
            .where_(theirs);
        let found = paths(
            &access,
            |k| store.query_edges(k),
            |keys| store.get(keys),
            |keys| store.get_edges(keys),
            |k| store.query(k),
            no_tree_index,
            |r| store.range(r),
        )
        .await
        .unwrap();
        let nearest = found.into_iter().min_by_key(Vec::len)?;
        match nearest.last() {
            Some(Element::Edge(edge)) => Some(edge.label.as_str().to_owned()),
            other => panic!("a grant path ends on its edge, not {other:?}"),
        }
    }

    /// Given ann administrates root and reads b, ben writes a and is blocked on root, cat
    /// administrates root and is blocked on b, and dan has nothing, when the effective access
    /// on a node is asked for, then a block on the node or any node above it wins, and
    /// otherwise the nearest grant on the way up decides.
    #[tokio::test]
    async fn the_nearest_grant_applies_unless_a_block_lies_on_the_path() {
        let store = Store::with_grants();
        let cases = [
            ("ann", "c", Some("reads")),
            ("ann", "b", Some("reads")),
            ("ann", "a", Some("administrates")),
            ("ann", "root", Some("administrates")),
            ("ben", "c", None),
            ("ben", "a", None),
            ("cat", "c", None),
            ("cat", "b", None),
            ("cat", "a", Some("administrates")),
            ("dan", "c", None),
        ];
        for (user, node, expected) in cases {
            let found = effective(&store, user, node).await;
            assert_eq!(found.as_deref(), expected, "{user} on {node}");
        }
    }

    fn org() -> TreeName {
        TreeName::parse("org").unwrap()
    }

    /// Given 20 roots with two children each and org partitioned two levels down, when their
    /// descendants are found, then at most 16 index queries are in flight at once, and 16 are.
    #[tokio::test]
    async fn nested_fan_outs_share_one_limit_of_storage_calls() {
        let deep = crate::domain::Tree {
            partition_depth: 2,
            ..org_indexed().get(&org()).unwrap().clone()
        };
        let trees = crate::domain::Trees::parse([(org(), deep)]).unwrap();
        let roots: Vec<String> = (0..20).map(|i| format!("r{i}")).collect();
        let roots: Vec<&str> = roots.iter().map(String::as_str).collect();
        let (now, peak) = (Cell::new(0), Cell::new(0));
        let made = Cell::new(0);
        let (now, peak, made) = (&now, &peak, &made);
        let get = |keys: Vec<Key>| async move {
            let root = |key| {
                let place = Place {
                    ancestors: Vec::new(),
                    children: 2,
                    path: None,
                };
                let record = Record {
                    label: "company".into(),
                    properties: BTreeMap::new(),
                    degree: 2,
                    revision: 0,
                    born: String::new(),
                    trees: BTreeMap::from([("org".to_owned(), place)]),
                };
                (key, record)
            };
            Ok(keys.into_iter().map(root).collect())
        };
        // Each query stays pending for one poll, so the fan-outs overlap as on a real network.
        let query_index = |query: IndexQuery| async move {
            now.set(now.get() + 1);
            peak.set(peak.get().max(now.get()));
            let mut waited = false;
            std::future::poll_fn(|cx| {
                if std::mem::replace(&mut waited, true) {
                    return std::task::Poll::Ready(());
                }
                cx.waker().wake_by_ref();
                std::task::Poll::Pending
            })
            .await;
            now.set(now.get() - 1);
            let child = |i| IndexItem {
                key: crate::keys::membership_key(
                    &org(),
                    &v(&format!("c{}", made.replace(made.get() + 1))),
                ),
                label: Some("site".into()),
                properties: BTreeMap::new(),
                path: crate::keys::TreePath::parse(&format!("1{i}")).unwrap(),
            };
            match query.index {
                TreeIndex::Children => Ok((0..2).map(child).collect()),
                _ => Ok(Vec::new()),
            }
        };
        let found = ids(
            &unchecked(&roots).descendants(org(), None).indexed(&trees),
            |_| async { Ok(Vec::new()) },
            get,
            |_| async { Ok(Vec::new()) },
            |_| async { Ok(Vec::new()) },
            query_index,
            |_| async { Ok(Vec::new()) },
        )
        .await
        .unwrap();

        // Two children each; the partitions their children head are empty here.
        assert_eq!(found.len(), 20 * 2);
        assert_eq!(peak.get(), CONCURRENCY);
    }

    /// The tree org over `has_` edges, parent at the source, one index partition per root.
    fn org_indexed() -> crate::domain::Trees {
        let tree = crate::domain::Tree {
            edges: Labels::prefix(label("has_")),
            parent: crate::domain::Parent::Source,
            partition_depth: 0,
            edge_labels: Labels::none(),
        };
        crate::domain::Trees::parse([(org(), tree)]).unwrap()
    }

    impl Store {
        /// The fixture plus a plant in the tree org (its `has_` edges, parent at the source):
        /// company acme has_site north and south; north has_building hall; hall has_sensor m1
        /// and m2; south has_sensor m3. m1 and m3 are active (`active` true). Each vertex holds
        /// its ancestors, child count and path, and each child a membership item, as an attach
        /// writes them; each vertex's path component is its place in this list.
        fn with_tree() -> Self {
            let mut store = Store::new();
            let vertices = [
                ("acme", "company", None, 2),
                ("north", "site", Some("acme"), 1),
                ("south", "site", Some("acme"), 1),
                ("hall", "building", Some("north"), 2),
                ("m1", "sensor", Some("hall"), 0),
                ("m2", "sensor", Some("hall"), 0),
                ("m3", "sensor", Some("south"), 0),
            ];
            let parent = |id: &str| vertices.iter().find(|v| v.0 == id).and_then(|v| v.2);
            let component =
                |id: &str| format!("1{}", vertices.iter().position(|v| v.0 == id).unwrap());
            for (id, kind, up, children) in vertices {
                let mut ancestors: Vec<&str> = std::iter::successors(up, |a| parent(a)).collect();
                ancestors.reverse();
                let active = ["m1", "m3"].contains(&id);
                let properties: BTreeMap<String, Value> = (active
                    .then(|| ("active".to_owned(), Value::Bool(true))))
                .into_iter()
                .collect();
                let path = (ancestors.iter().skip(1).chain([&id]))
                    .map(|a| component(a))
                    .collect();
                let path = store.place_member(id, kind, &ancestors, path, &properties);
                let place = Place {
                    ancestors: ancestors.iter().map(|a| a.to_string()).collect(),
                    children,
                    path,
                };
                let record = Record {
                    label: kind.into(),
                    properties,
                    degree: 0,
                    revision: 0,
                    born: String::new(),
                    trees: BTreeMap::from([("org".to_owned(), place)]),
                };
                store.items.insert(vertex_key(&v(id)), Item::Vertex(record));
                if let Some(up) = up {
                    let edge = Edge {
                        source: v(up),
                        label: label(&format!("has_{kind}")),
                        target: v(id),
                    };
                    for direction in [Direction::Out, Direction::In] {
                        let item = Item::Edge(BTreeMap::new());
                        store.items.insert(edge_key(direction, &edge), item);
                    }
                }
            }
            store
        }
    }

    impl Store {
        /// The fixture plus ids built to break keys, ages range- and equality-indexed: in the
        /// tree org, company `a` has_site `a#b` (30), which has_sensor `O#x#y` (42) and
        /// `%23` (7); outside it, person `V` (50) knows `a#b`.
        fn with_hostile_ids() -> Self {
            let mut store = Store::new();
            let vertices = [
                ("a", "company", None, None, 1),
                ("a#b", "site", Some("a"), Some(30), 2),
                ("O#x#y", "sensor", Some("a#b"), Some(42), 0),
                ("%23", "sensor", Some("a#b"), Some(7), 0),
                ("V", "person", None, Some(50), 0),
            ];
            let parent = |id: &str| vertices.iter().find(|v| v.0 == id).and_then(|v| v.2);
            let component =
                |id: &str| format!("1{}", vertices.iter().position(|v| v.0 == id).unwrap());
            let mut edges = vec![("V", "knows".to_owned(), "a#b")];
            for (id, kind, up, years, children) in vertices {
                let mut ancestors: Vec<&str> = std::iter::successors(up, |a| parent(a)).collect();
                ancestors.reverse();
                let mut properties = BTreeMap::new();
                if let Some(years) = years {
                    let value = Value::Int(years);
                    let index =
                        crate::keys::index_key(&age(), &value, &v(id), crate::domain::Shards::ONE)
                            .unwrap();
                    store.items.insert(index, Item::Index);
                    let range =
                        crate::keys::range_key(&age(), &value, &v(id), crate::domain::Shards::ONE)
                            .unwrap();
                    store.items.insert(range, Item::Index);
                    properties.insert("age".to_owned(), value);
                }
                let path = (ancestors.iter().skip(1).chain([&id]))
                    .map(|a| component(a))
                    .collect();
                let path = store.place_member(id, kind, &ancestors, path, &properties);
                let place = Place {
                    ancestors: ancestors.iter().map(|a| a.to_string()).collect(),
                    children,
                    path,
                };
                let record = Record {
                    label: kind.into(),
                    properties,
                    degree: 0,
                    revision: 0,
                    born: String::new(),
                    trees: BTreeMap::from([("org".to_owned(), place)]),
                };
                store.items.insert(vertex_key(&v(id)), Item::Vertex(record));
                edges.extend(up.map(|up| (up, format!("has_{kind}"), id)));
            }
            for (source, name, target) in edges {
                let edge = Edge {
                    source: v(source),
                    label: label(&name),
                    target: v(target),
                };
                for direction in [Direction::Out, Direction::In] {
                    store
                        .items
                        .insert(edge_key(direction, &edge), Item::Edge(BTreeMap::new()));
                }
            }
            store
        }
    }

    /// Given ids holding `#` and `%` or looking like keys, when hops, paths, filters and order
    /// run over them, then they reach and return exactly those ids.
    #[tokio::test]
    async fn hops_filters_and_order_return_ids_with_key_characters() {
        let store = Store::with_hostile_ids();
        assert_eq!(store.ids(start(&["V"]).out(knows())).await, ["a#b"]);
        assert_eq!(store.ids(start(&["a#b"]).in_(None)).await, ["V", "a"]);
        let sensors = start(&["a"])
            .out(label("has_site"))
            .out(label("has_sensor"));
        assert_eq!(
            store.paths(sensors.clone()).await,
            ["a > a#b > %23", "a > a#b > O#x#y"]
        );
        let all = || start(&["a", "a#b", "O#x#y", "%23", "V"]);
        assert_eq!(store.ids(all().has(age(), Value::Int(42))).await, ["O#x#y"]);
        assert_eq!(
            store.ordered_ids(all().order(age(), Order::Desc)).await,
            ["V", "O#x#y", "a#b", "%23"]
        );
        assert_eq!(
            store.ids(sensors.has_label(label("sensor"))).await,
            ["%23", "O#x#y"]
        );
    }

    /// Given ids holding `#` and `%`, when the value and range indexes start a traversal, then
    /// they find the same vertices as the equivalent filter over every vertex.
    #[tokio::test]
    async fn index_starts_find_ids_with_key_characters() {
        let store = Store::with_hostile_ids();
        let all = || start(&["a", "a#b", "O#x#y", "%23", "V"]);
        let indexes = Indexes::from([(age(), IndexKind::Both)]);
        let found = Traversal::v_has(&indexes, age(), Value::Int(42)).unwrap();
        assert_eq!(store.ids(found).await, ["O#x#y"]);
        for (predicate, expected) in [
            (Predicate::Gte(Value::Int(30)), vec!["O#x#y", "V", "a#b"]),
            (Predicate::Lt(Value::Int(30)), vec!["%23"]),
            (
                Predicate::Between(Value::Int(7), Value::Int(43)),
                vec!["%23", "O#x#y", "a#b"],
            ),
        ] {
            let started = Traversal::v_has_where(&indexes, age(), predicate.clone()).unwrap();
            assert_eq!(store.ids(started).await, expected, "{predicate:?}");
            assert_eq!(store.ids(all().has_where(age(), predicate)).await, expected);
        }
    }

    /// Given ids holding `#` and `%` in the org tree, when ancestors, descendants and nearest
    /// run from them, then they return those ids, and paths hold the vertex reached.
    #[tokio::test]
    async fn tree_steps_return_ids_with_key_characters() {
        let store = Store::with_hostile_ids();
        assert_eq!(
            store.ids(unchecked(&["a"]).descendants(org(), None)).await,
            ["%23", "O#x#y", "a#b"]
        );
        assert_eq!(
            store
                .ids(unchecked(&["a#b"]).descendants(org(), Some(label("sensor"))))
                .await,
            ["%23", "O#x#y"]
        );
        assert_eq!(
            store.paths(unchecked(&["O#x#y"]).ancestors(org())).await,
            ["O#x#y > a", "O#x#y > a#b"]
        );
        let company = |b: Body| b.has_label(label("company"));
        assert_eq!(
            store.ids(unchecked(&["%23"]).nearest(org(), company)).await,
            ["a"]
        );
    }

    fn float(f: f64) -> Value {
        Value::Float(crate::domain::Float::parse(f).unwrap())
    }

    fn reading() -> PropertyKey {
        PropertyKey::parse("reading").unwrap()
    }

    impl Store {
        /// The fixture plus meters whose reading, indexed both ways, is a float, an integer or
        /// text: f1 -1.5, f2 -0.0 (that is 0.0), f3 2.5, f4 f64::MAX, i2 the integer 2, s "2.5".
        fn with_floats() -> Self {
            let mut store = Store::new();
            let meters = [
                ("f1", float(-1.5)),
                ("f2", float(-0.0)),
                ("f3", float(2.5)),
                ("f4", float(f64::MAX)),
                ("i2", Value::Int(2)),
                ("s", Value::Str("2.5".into())),
            ];
            for (id, value) in meters {
                let index =
                    crate::keys::index_key(&reading(), &value, &v(id), crate::domain::Shards::ONE)
                        .unwrap();
                store.items.insert(index, Item::Index);
                let range =
                    crate::keys::range_key(&reading(), &value, &v(id), crate::domain::Shards::ONE)
                        .unwrap();
                store.items.insert(range, Item::Index);
                let record = Record {
                    label: "meter".into(),
                    properties: BTreeMap::from([("reading".to_owned(), value)]),
                    degree: 0,
                    revision: 0,
                    born: String::new(),
                    trees: BTreeMap::new(),
                };
                store.items.insert(vertex_key(&v(id)), Item::Vertex(record));
            }
            store
        }
    }

    fn meters() -> Traversal {
        start(&["f1", "f2", "f3", "f4", "i2", "s"])
    }

    /// Given the meters, when a predicate on numbers starts from the range index and filters
    /// every meter, then both find the same meters: the floats and the integer 2 by value,
    /// never the text "2.5".
    #[tokio::test]
    async fn float_range_starts_find_what_the_equivalent_filter_keeps() {
        use Predicate::*;
        let indexes = Indexes::from([(reading(), IndexKind::Both)]);
        let cases = [
            (Gt(float(0.0)), vec!["f3", "f4", "i2"]),
            (Gte(float(-0.0)), vec!["f2", "f3", "f4", "i2"]),
            (Gt(float(2.0)), vec!["f3", "f4"]),
            (Lt(float(2.5)), vec!["f1", "f2", "i2"]),
            (Lte(float(f64::MAX)), vec!["f1", "f2", "f3", "f4", "i2"]),
            (Between(float(-1.5), float(2.5)), vec!["f1", "f2", "i2"]),
            (Eq(float(2.5)), vec!["f3"]),
            (Gte(Value::Int(0)), vec!["f2", "f3", "f4", "i2"]),
            (Between(Value::Int(-1), float(2.0)), vec!["f2"]),
        ];
        for (predicate, expected) in cases {
            let store = Store::with_floats();
            let started = Traversal::v_has_where(&indexes, reading(), predicate.clone());
            assert_eq!(store.ids(started.unwrap()).await, expected, "{predicate:?}");
            let filtered = meters().has_where(reading(), predicate.clone());
            assert_eq!(store.ids(filtered).await, expected, "{predicate:?}");
        }
    }

    /// Given the meters, when the value index and `has` look for -0.0, 2.5 and the float 2.0,
    /// then both find f2 (stored as -0.0), f3 and the integer 2, never the text "2.5".
    #[tokio::test]
    async fn a_float_index_start_finds_what_has_keeps() {
        let indexes = Indexes::from([(reading(), IndexKind::Both)]);
        let cases = [(float(-0.0), "f2"), (float(2.5), "f3"), (float(2.0), "i2")];
        for (value, expected) in cases {
            let store = Store::with_floats();
            let started = Traversal::v_has(&indexes, reading(), value.clone()).unwrap();
            assert_eq!(store.ids(started).await, [expected]);
            assert_eq!(store.ids(meters().has(reading(), value)).await, [expected]);
        }
    }

    /// Given the meters, when ordered by reading, then the numbers come first by value (the
    /// integer 2 between 0.0 and 2.5) and the text last; descending reverses it.
    #[tokio::test]
    async fn order_sorts_floats_numerically_between_integers_and_text() {
        let store = Store::with_floats();
        let ascending = ["f1", "f2", "i2", "f3", "f4", "s"];
        assert_eq!(
            store
                .ordered_ids(meters().order(reading(), Order::Asc))
                .await,
            ascending
        );
        let mut descending = ascending;
        descending.reverse();
        assert_eq!(
            store
                .ordered_ids(meters().order(reading(), Order::Desc))
                .await,
            descending
        );
    }

    fn tags() -> PropertyKey {
        PropertyKey::parse("tags").unwrap()
    }

    fn list(items: &[Value]) -> Value {
        Value::List(items.to_vec())
    }

    impl Store {
        /// The fixture plus notes whose tags are nested or not: n1 the list [a, b], n2 the list
        /// [a], n3 the map {a: 1}, n4 the text "a".
        fn with_nested() -> Self {
            let mut store = Store::new();
            let a = || Value::Str("a".into());
            let notes = [
                ("n1", list(&[a(), Value::Str("b".into())])),
                ("n2", list(&[a()])),
                ("n3", Value::Map([("a".to_owned(), Value::Int(1))].into())),
                ("n4", a()),
            ];
            for (id, value) in notes {
                let record = Record {
                    label: "note".into(),
                    properties: BTreeMap::from([("tags".to_owned(), value)]),
                    degree: 0,
                    revision: 0,
                    born: String::new(),
                    trees: BTreeMap::new(),
                };
                store.items.insert(vertex_key(&v(id)), Item::Vertex(record));
            }
            store
        }
    }

    fn notes() -> Traversal {
        start(&["n1", "n2", "n3", "n4"])
    }

    /// Given the notes, then `has` and `Eq`/`Neq` compare tags structurally within their type,
    /// no ordering predicate keeps a list or map, and `order` puts text before lists (by
    /// element) and maps last.
    #[tokio::test]
    async fn nested_values_filter_structurally_and_order_after_text() {
        let a = || Value::Str("a".into());
        let pair = list(&[a(), Value::Str("b".into())]);
        let store = Store::with_nested();
        assert_eq!(store.ids(notes().has(tags(), pair.clone())).await, ["n1"]);
        let other = Predicate::Neq(list(&[a()]));
        assert_eq!(store.ids(notes().has_where(tags(), other)).await, ["n1"]);
        for predicate in [Predicate::Gt(list(&[])), Predicate::Lte(pair)] {
            let kept = store
                .ids(notes().has_where(tags(), predicate.clone()))
                .await;
            assert_eq!(kept, Vec::<String>::new(), "{predicate:?}");
        }
        assert_eq!(
            store.ordered_ids(notes().order(tags(), Order::Asc)).await,
            ["n4", "n2", "n1", "n3"]
        );
    }

    /// Given tags declared for both indexes, when a list starts a traversal from either index,
    /// then it is refused before any storage call: lists and maps are not indexed.
    #[tokio::test]
    async fn an_index_start_on_a_nested_value_is_refused() {
        let indexes = Indexes::from([(tags(), IndexKind::Both)]);
        let pair = list(&[Value::Int(1)]);
        assert_eq!(
            Traversal::v_has(&indexes, tags(), pair.clone()),
            Err(GraphError::NotIndexable(pair.clone()))
        );
        let eq = Predicate::Eq(pair);
        assert_eq!(
            Traversal::v_has_where(&indexes, tags(), eq.clone()),
            Err(GraphError::NotRangeIndexable(eq))
        );
    }

    fn unchecked(ids: &[&str]) -> Traversal {
        Traversal::v_unchecked(ids.iter().map(|id| v(id)))
    }

    /// Given the plant, when m1, m3 and acme move to their ancestors in org, then m1 reaches
    /// hall, north and acme, m3 south and acme, and acme (a root) nothing: one batch read of the
    /// three starts and no query at all. A vertex not in org, a missing one or another tree
    /// name yields nothing.
    #[tokio::test]
    async fn ancestors_are_read_off_the_start_vertices_without_a_query() {
        let store = Store::with_tree();
        assert_eq!(
            store
                .ids(unchecked(&["m1", "m3", "acme"]).ancestors(org()))
                .await,
            vec!["acme", "acme", "hall", "north", "south"]
        );
        assert_eq!(store.queries.get(), 0);
        assert_eq!(*store.batches.borrow(), vec![3]);

        let store = Store::with_tree();
        let other = TreeName::parse("meters").unwrap();
        assert_eq!(
            store.ids(unchecked(&["m1"]).ancestors(other)).await,
            Vec::<String>::new()
        );
        assert_eq!(
            store
                .ids(unchecked(&["alice", "ghost"]).ancestors(org()))
                .await,
            Vec::<String>::new()
        );
    }

    /// Given the plant, when m1's ancestors are taken, then each path is m1 and the ancestor
    /// reached, nothing in between: the step jumps.
    #[tokio::test]
    async fn the_path_of_an_ancestor_holds_only_the_ancestor_reached() {
        let store = Store::with_tree();
        assert_eq!(
            store.paths(unchecked(&["m1"]).ancestors(org())).await,
            vec!["m1 > acme", "m1 > hall", "m1 > north"]
        );
    }

    /// Given the plant, when ancestors are taken in a where_, a union branch and a repeat body,
    /// then they behave as in the main traversal: the sensors with a building above them, m1
    /// with its ancestors, and two rounds of ancestors from m1 (each ancestor's own).
    #[tokio::test]
    async fn ancestors_work_in_sub_traversals_unions_and_repeats() {
        let store = Store::with_tree();
        let building = |b: Body| b.ancestors(org()).has_label(label("building"));
        assert_eq!(
            store
                .ids(unchecked(&["m1", "m2", "m3"]).where_(building))
                .await,
            vec!["m1", "m2"]
        );
        let with_self =
            unchecked(&["m1"]).union(|u| u.branch(|b| b).branch(|b| b.ancestors(org())));
        assert_eq!(
            store.ids(with_self).await,
            vec!["acme", "hall", "m1", "north"]
        );
        let twice = unchecked(&["m1"]).repeat(|b| b.ancestors(org()), 2);
        assert_eq!(store.ids(twice).await, vec!["acme", "acme", "north"]);
    }

    fn sensor() -> Option<Label> {
        Some(label("sensor"))
    }

    /// Given the plant, when acme, acme again and north move to their descendants in org, then
    /// acme reaches all six vertices below it twice and north hall, m1 and m2: one batch reads
    /// both distinct starts beside one query of the partition each would head, and north, below
    /// the partition depth, adds one query of its part of acme's. A leaf or a missing vertex
    /// yields nothing.
    #[tokio::test]
    async fn descendants_are_read_per_distinct_start() {
        let store = Store::with_tree();
        let below = ["hall", "m1", "m2", "m3", "north", "south"];
        let mut expected: Vec<&str> = [&below[..], &below[..], &["hall", "m1", "m2"]].concat();
        expected.sort();
        let found = store
            .ids(unchecked(&["acme", "acme", "north"]).descendants(org(), None))
            .await;
        assert_eq!(found, expected);
        assert_eq!((store.queries.get(), store.gets.get()), (3, 2));

        let store = Store::with_tree();
        let nothing = unchecked(&["m1", "ghost"]).descendants(org(), None);
        assert_eq!(store.ids(nothing).await, Vec::<String>::new());
    }

    /// Given the plant with org declared, when descendants, children or subtree_out_e name
    /// meters, at the top, from no start, in a where_, union, nearest or repeat body, then each
    /// run is refused (`NotPathIndexed`) before any storage call: a misspelt tree is not
    /// "nothing". An edge label org does not declare is refused from no start too.
    #[tokio::test]
    async fn a_tree_step_in_an_undeclared_tree_is_refused() {
        let store = Store::with_tree();
        let meters = || TreeName::parse("meters").unwrap();
        for traversal in [
            unchecked(&["acme"]).descendants(meters(), None),
            unchecked(&[]).children(meters(), None),
            unchecked(&["acme"]).where_(|b| b.descendants(meters(), None)),
            unchecked(&["acme"]).repeat(|b| b.children(meters(), None), 2),
            unchecked(&["acme"]).union(|u| u.branch(|b| b).branch(|b| b.children(meters(), None))),
            unchecked(&["m1"]).nearest(org(), |b| b.descendants(meters(), None)),
            (unchecked(&["acme"]).subtree_out_e(meters(), label("feeds"))).in_v(),
        ] {
            let found = ids(
                &traversal.indexed(&org_indexed()),
                |k| store.query_edges(k),
                |keys| store.get(keys),
                |keys| store.get_edges(keys),
                |k| store.query(k),
                |q| store.query_index(q),
                |r| store.range(r),
            )
            .await;
            assert_eq!(found, Err(GraphError::NotPathIndexed(meters())));
        }
        let feeds = (unchecked(&[]).subtree_out_e(org(), label("feeds"))).in_v();
        let found = ids(
            &feeds.indexed(&org_indexed()),
            |k| store.query_edges(k),
            |keys| store.get(keys),
            |keys| store.get_edges(keys),
            |k| store.query(k),
            |q| store.query_index(q),
            |r| store.range(r),
        )
        .await;
        assert_eq!(found, Err(GraphError::NotEdgeIndexed(label("feeds"))));
        assert_eq!((store.queries.get(), store.gets.get()), (0, 0));
    }

    /// Given the plant, when acme's descendants are restricted to sensors and to sites, then
    /// they are m1, m2 and m3, and north and south: one query of acme's label partition each.
    #[tokio::test]
    async fn descendants_of_one_label_are_one_prefix_query() {
        let store = Store::with_tree();
        assert_eq!(
            store
                .ids(unchecked(&["acme"]).descendants(org(), sensor()))
                .await,
            vec!["m1", "m2", "m3"]
        );
        let sites = unchecked(&["acme"]).descendants(org(), Some(label("site")));
        assert_eq!(store.ids(sites).await, vec!["north", "south"]);
        assert_eq!(store.queries.get(), 2);
    }

    /// Given the plant, when north's descendants are taken, then each path is north and the
    /// descendant reached.
    #[tokio::test]
    async fn the_path_of_a_descendant_holds_only_the_descendant_reached() {
        let store = Store::with_tree();
        assert_eq!(
            store
                .paths(unchecked(&["north"]).descendants(org(), None))
                .await,
            vec!["north > hall", "north > m1", "north > m2"]
        );
    }

    /// Given the plant (m1 and m3 active, m2 not), when descendants are taken in a not, a union
    /// branch and a repeat body, then: the site without an inactive sensor is south; north with
    /// its subtree is north, hall, m1, m2; the sensors of m3's site are m3; the active sensors
    /// under acme are m1 and m3.
    #[tokio::test]
    async fn descendants_work_in_sub_traversals_unions_and_repeats() {
        let store = Store::with_tree();
        let active = || PropertyKey::parse("active").unwrap();
        let inactive = |b: Body| b.descendants(org(), sensor()).has_not(active());
        assert_eq!(
            store
                .ids(unchecked(&["north", "south"]).not(inactive))
                .await,
            vec!["south"]
        );
        let subtree =
            unchecked(&["north"]).union(|u| u.branch(|b| b).branch(|b| b.descendants(org(), None)));
        assert_eq!(store.ids(subtree).await, vec!["hall", "m1", "m2", "north"]);
        let site = |b: Body| {
            b.ancestors(org())
                .has_label(label("site"))
                .descendants(org(), sensor())
        };
        assert_eq!(
            store.ids(unchecked(&["m3"]).repeat(site, 1)).await,
            vec!["m3"]
        );
        let on = unchecked(&["acme"])
            .descendants(org(), sensor())
            .has(active(), Value::Bool(true));
        assert_eq!(store.ids(on).await, vec!["m1", "m3"]);
    }

    /// Given the plant, when m1, m2, m3 and ghost move to the nearest vertex that is a site, a
    /// sensor or a robot, then the sensors reach their own site, stay on themselves (their path
    /// unchanged), or are dropped; ghost has no vertex and is dropped. One batch reads the starts
    /// and one the ancestors the filter looks at; no query.
    #[tokio::test]
    async fn nearest_moves_to_itself_or_its_nearest_ancestor_that_passes() {
        let sensors = || unchecked(&["m1", "m2", "m3", "ghost"]);
        let store = Store::with_tree();
        let site = sensors().nearest(org(), |b| b.has_label(label("site")));
        assert_eq!(store.ids(site).await, vec!["north", "north", "south"]);
        assert_eq!(store.queries.get(), 0);
        assert_eq!(*store.batches.borrow(), vec![4, 4]);

        let store = Store::with_tree();
        let own = sensors().nearest(org(), |b| b.has_label(label("sensor")));
        assert_eq!(store.ids(own).await, vec!["m1", "m2", "m3"]);
        let robot = sensors().nearest(org(), |b| b.has_label(label("robot")));
        assert_eq!(store.ids(robot).await, Vec::<String>::new());
        let paths = unchecked(&["m1", "m3"]).nearest(org(), |b| b.has_label(label("site")));
        assert_eq!(store.paths(paths).await, vec!["m1 > north", "m3 > south"]);
        let own = unchecked(&["m1"]).nearest(org(), |b| b.has_label(label("sensor")));
        assert_eq!(store.paths(own).await, vec!["m1"]);
    }

    /// Given the plant, when nearest runs in a repeat body, a where_ and a union branch, then:
    /// one round from m2 to its nearest building gives hall; of hall, m1 and m3, those whose
    /// nearest site has a building are hall and m1; m3 with its nearest site is m3 and south.
    #[tokio::test]
    async fn nearest_works_in_sub_traversals_unions_and_repeats() {
        let store = Store::with_tree();
        let site = |b: Body| b.nearest(org(), |b| b.has_label(label("site")));
        let building = |b: Body| b.nearest(org(), |b| b.has_label(label("building")));
        assert_eq!(
            store.ids(unchecked(&["m2"]).repeat(building, 1)).await,
            vec!["hall"]
        );
        let with_building = |b: Body| site(b).where_(|b| b.out(label("has_building")));
        assert_eq!(
            store
                .ids(unchecked(&["hall", "m1", "m3"]).where_(with_building))
                .await,
            vec!["hall", "m1"]
        );
        let with_site = unchecked(&["m3"]).union(|u| u.branch(|b| b).branch(site));
        assert_eq!(store.ids(with_site).await, vec!["m3", "south"]);
    }

    /// The effective access of `user` on `node` in one traversal, no client-side choice: no
    /// block from the user on the node or an ancestor (the node and its ancestors, one union),
    /// then the user's grants on the nearest of the node and its ancestors holding any.
    async fn effective_nearest(store: &Store, user: &str, node: &str) -> Vec<String> {
        let nodes = || TreeName::parse("nodes").unwrap();
        let theirs = |e: Body<OnEdge>| e.out_v().has(name_key(), Value::Str(user.into()));
        let grants = || Labels::any_of(["administrates", "writes", "reads"].map(label));
        let chain = |u: Union<OnVertex, OnVertex>| u.branch(|b| b).branch(|b| b.ancestors(nodes()));
        let access = start(&[node])
            .not(|b| b.union(chain).in_e(label("blocked")).where_(theirs))
            .nearest(nodes(), |b| b.in_e(grants()).where_(theirs))
            .in_e(grants())
            .where_(theirs);
        let found = store.edges(access).await;
        found
            .iter()
            .map(|e| e.edge.label.as_str().to_owned())
            .collect()
    }

    /// Given the grants of [`Store::with_grants`], when the effective access is asked with the
    /// tree steps, then it is what the nearest-grant rule gives (the cases of
    /// `the_nearest_grant_applies_unless_a_block_lies_on_the_path`).
    #[tokio::test]
    async fn the_nearest_grant_is_one_traversal_with_the_tree_steps() {
        let cases = [
            ("ann", "c", Some("reads")),
            ("ann", "b", Some("reads")),
            ("ann", "a", Some("administrates")),
            ("ann", "root", Some("administrates")),
            ("ben", "c", None),
            ("ben", "a", None),
            ("cat", "c", None),
            ("cat", "b", None),
            ("cat", "a", Some("administrates")),
            ("dan", "c", None),
        ];
        for (user, node, expected) in cases {
            let store = Store::with_grants();
            let found = effective_nearest(&store, user, node).await;
            let expected: Vec<String> = expected.map(str::to_owned).into_iter().collect();
            assert_eq!(found, expected, "{user} on {node}");
        }
    }

    fn ids_of(names: &[&str]) -> Vec<VertexId> {
        names.iter().map(|n| v(n)).collect()
    }

    /// Given alice knows bob (since 2019) and carol and likes dave, when her edges of knows
    /// and likes to bob, dave and eve are read by key, then they are alice knows bob and alice
    /// likes dave, with their properties: 1 vertex x 2 labels x 3 targets = 6 keys in one
    /// batch, the 4 that do not exist left out, and no query or vertex read.
    #[tokio::test]
    async fn an_edge_hop_by_key_reads_every_candidate_in_one_batch_and_no_query() {
        let store = Store::new();
        let labels = || [knows(), label("likes")];
        let hop = unchecked(&["alice"]).out_e_to(labels(), ids_of(&["bob", "dave", "eve"]));
        let found = store.edges(hop).await;
        let names: Vec<String> = found.iter().map(|e| edge_name(&e.edge)).collect();
        assert_eq!(names, vec!["alice knows bob", "alice likes dave"]);
        assert_eq!(found[0].properties[&since()], Value::Int(2019));
        assert_eq!(*store.edge_batches.borrow(), vec![6]);
        assert_eq!((store.queries.get(), store.gets.get()), (0, 0));

        let since_2019 = unchecked(&["alice"])
            .out_e_to(labels(), ids_of(&["bob", "carol"]))
            .has(since(), Value::Int(2019));
        assert_eq!(store.edge_names(since_2019).await, vec!["alice knows bob"]);
    }

    /// Given bob and carol know dave, when dave's incoming knows edges from alice, bob and
    /// carol are read by key, and his sources are taken, then they are bob's and carol's: 3 keys,
    /// one batch each run, no query. The vertex forms record only the vertex in the path.
    #[tokio::test]
    async fn in_e_from_and_the_vertex_forms_read_by_key() {
        let store = Store::new();
        let sources = || ids_of(&["alice", "bob", "carol"]);
        let incoming = unchecked(&["dave"]).in_e_from([knows()], sources());
        assert_eq!(
            store.edge_names(incoming).await,
            vec!["bob knows dave", "carol knows dave"]
        );
        let from = unchecked(&["dave"]).in_from([knows()], sources());
        assert_eq!(store.ids(from).await, vec!["bob", "carol"]);
        let to = unchecked(&["alice"]).out_to([knows()], ids_of(&["bob", "dave"]));
        assert_eq!(store.paths(to).await, vec!["alice > bob"]);
        let onto = unchecked(&["alice"]).out_e_to([knows()], ids_of(&["bob", "dave"]));
        assert_eq!(store.paths(onto).await, vec!["alice > alice knows bob"]);
        let with = unchecked(&["bob"]).both_with([knows()], ids_of(&["alice", "dave"]));
        assert_eq!(store.ids(with).await, vec!["alice", "dave"]);
        assert_eq!(*store.edge_batches.borrow(), vec![3, 3, 2, 2, 4]);
        assert_eq!((store.queries.get(), store.gets.get()), (0, 0));
    }

    /// Given alice knows bob and bob knows dave, when traversers on alice, alice and bob take
    /// their knows edges to dave and bob, then alice's traversers each reach bob and bob's
    /// reaches dave: 2 distinct vertices x 1 label x 2 targets = 4 keys, each read once.
    #[tokio::test]
    async fn several_traversers_on_one_vertex_read_its_candidates_once() {
        let store = Store::new();
        let hop = unchecked(&["alice", "alice", "bob"]).out_to([knows()], ids_of(&["dave", "bob"]));
        assert_eq!(store.ids(hop).await, vec!["bob", "bob", "dave"]);
        assert_eq!(*store.edge_batches.borrow(), vec![4]);
    }

    /// Given alice knows bob and carol and likes dave, and bob knows dave, when alice and bob
    /// take their knows and likes edges to bob, carol, dave and 27 unknown ids, then the four
    /// edges are found: 2 x 2 x 30 = 120 keys, read in batches of 100 and 20.
    #[tokio::test]
    async fn candidates_beyond_one_batch_are_read_in_batches_of_100() {
        let store = Store::new();
        let mut others = ids_of(&["bob", "carol", "dave"]);
        others.extend((0..27).map(|i| v(&format!("ghost{i:02}"))));
        let hop = unchecked(&["alice", "bob"]).out_e_to([knows(), label("likes")], others);
        assert_eq!(
            store.edge_names(hop).await,
            vec![
                "alice knows bob",
                "alice knows carol",
                "alice likes dave",
                "bob knows dave"
            ]
        );
        let mut sizes = store.edge_batches.borrow().clone();
        sizes.sort();
        assert_eq!(sizes, vec![20, 100]);
        assert_eq!(store.queries.get(), 0);
    }

    /// Given eve knows eve, when her knows edges to eve are read by key outgoing and in both
    /// directions, then the self-loop is found once and twice (once per direction, as
    /// `both_e`): 1 key, then 2.
    #[tokio::test]
    async fn a_self_loop_read_by_key_is_found_once_per_direction() {
        let store = Store::new();
        let out = unchecked(&["eve"]).out_e_to([knows()], [v("eve")]);
        assert_eq!(store.edge_names(out).await, vec!["eve knows eve"]);
        let both = unchecked(&["eve"]).both_e_with([knows()], [v("eve")]);
        assert_eq!(
            store.edge_names(both).await,
            vec!["eve knows eve", "eve knows eve"]
        );
        assert_eq!(*store.edge_batches.borrow(), vec![1, 2]);
    }

    /// Given the fixture, when an edge hop by key has no label or no other end, then it finds
    /// nothing and makes no storage call; when a later hop asks for keys the run already read,
    /// then they are not read again.
    #[tokio::test]
    async fn an_empty_candidate_set_makes_no_call_and_a_read_key_is_not_read_again() {
        let store = Store::new();
        let no_target = unchecked(&["alice"]).out_e_to([knows()], []);
        assert_eq!(store.edge_names(no_target).await, Vec::<String>::new());
        let no_label = unchecked(&["alice"]).out_to([], [v("bob")]);
        assert_eq!(store.ids(no_label).await, Vec::<String>::new());
        assert!(store.edge_batches.borrow().is_empty());

        let again = unchecked(&["alice"])
            .out_e_to([knows()], [v("bob")])
            .out_v()
            .out_e_to([knows()], [v("bob")]);
        assert_eq!(store.edge_names(again).await, vec!["alice knows bob"]);
        assert_eq!(*store.edge_batches.borrow(), vec![1]);
    }

    /// Given bob and carol know dave, alice knows bob and likes dave, and fay, gus and hal know
    /// each other in a cycle, when hops by key run in where_, not, union branches and a repeat
    /// body, then: of alice, bob and carol, those who know dave are bob and carol (3 keys), the
    /// other is alice (3 keys again: a new run); alice's union reaches bob and dave (1 key per branch); three
    /// rounds round the cycle from fay end on fay (3 keys per round).
    #[tokio::test]
    async fn hops_by_key_work_in_sub_traversals_unions_and_repeats() {
        let store = Store::new();
        let knows_dave = |b: Body| b.out_to([knows()], [v("dave")]);
        let three = || unchecked(&["alice", "bob", "carol"]);
        assert_eq!(
            store.ids(three().where_(knows_dave)).await,
            vec!["bob", "carol"]
        );
        assert_eq!(store.ids(three().not(knows_dave)).await, vec!["alice"]);
        let union = unchecked(&["alice"]).union(|u| {
            u.branch(|b| b.out_to([knows()], [v("bob")]))
                .branch(|b| b.out_to([label("likes")], [v("dave")]))
        });
        assert_eq!(store.ids(union).await, vec!["bob", "dave"]);
        let cycle = || ids_of(&["fay", "gus", "hal"]);
        let round = unchecked(&["fay"]).repeat(|b| b.out_to([knows()], cycle()), 3);
        assert_eq!(store.ids(round).await, vec!["fay"]);
        assert_eq!(*store.edge_batches.borrow(), vec![3, 3, 1, 1, 3, 3, 3]);
        assert_eq!(store.queries.get(), 0);
    }

    /// Given ann reads b and administrates root (b's ancestors are root and a), when c and b
    /// move to the nearest node holding a grant from ann, read by key, then both reach b: one
    /// batch reads c and b (their ancestor lists), one batch reads the 3 grant labels on the
    /// 4 distinct candidates c, b, a and root, 12 keys; no query.
    #[tokio::test]
    async fn nearest_reads_the_candidates_of_a_hop_by_key_in_one_batch() {
        let store = Store::with_grants();
        let nodes = TreeName::parse("nodes").unwrap();
        let grants = ["administrates", "writes", "reads"].map(label);
        let nearest = unchecked(&["c", "b"]).nearest(nodes, |b| b.in_e_from(grants, [v("ann")]));
        assert_eq!(store.ids(nearest).await, vec!["b", "b"]);
        assert_eq!(*store.batches.borrow(), vec![2]);
        assert_eq!(*store.edge_batches.borrow(), vec![12]);
        assert_eq!(store.queries.get(), 0);
    }

    /// The effective access of `user` on `node` with hops by key: no blocked edge from the user
    /// onto the node or an ancestor, then the user's grants on the nearest of them holding any.
    async fn effective_by_key(store: &Store, user: &str, node: &str) -> Vec<String> {
        let nodes = || TreeName::parse("nodes").unwrap();
        let grants = || ["administrates", "writes", "reads"].map(label);
        let chain = |u: Union<OnVertex, OnVertex>| u.branch(|b| b).branch(|b| b.ancestors(nodes()));
        let access = unchecked(&[node])
            .not(|b| b.union(chain).in_e_from([label("blocked")], [v(user)]))
            .nearest(nodes(), |b| b.in_e_from(grants(), [v(user)]))
            .in_e_from(grants(), [v(user)]);
        let found = store.edges(access).await;
        found
            .iter()
            .map(|e| e.edge.label.as_str().to_owned())
            .collect()
    }

    /// Given the grants of [`Store::with_grants`], when the effective access is asked with hops
    /// by key, then it is what the nearest-grant rule gives, and on c (ancestors root, a, b)
    /// it costs 3 calls when no block is found: c's read (its ancestor list), the blocked edge
    /// from the user on c, b, a and root (4 keys), the 3 grant labels on those 4 (12 keys); the
    /// grants on the nearest node were read with them. A block found ends it after 2 calls.
    #[tokio::test]
    async fn effective_permission_is_one_traversal_of_three_calls() {
        let cases = [
            ("ann", "c", Some("reads")),
            ("ann", "b", Some("reads")),
            ("ann", "a", Some("administrates")),
            ("ann", "root", Some("administrates")),
            ("ben", "c", None),
            ("ben", "a", None),
            ("cat", "c", None),
            ("cat", "b", None),
            ("cat", "a", Some("administrates")),
            ("dan", "c", None),
        ];
        for (user, node, expected) in cases {
            let store = Store::with_grants();
            let found = effective_by_key(&store, user, node).await;
            let expected: Vec<String> = expected.map(str::to_owned).into_iter().collect();
            assert_eq!(found, expected, "{user} on {node}");
            assert_eq!(store.queries.get(), 0);
        }
        let cost = |user: &'static str| async move {
            let store = Store::with_grants();
            effective_by_key(&store, user, "c").await;
            let edges = store.edge_batches.borrow().clone();
            (store.batches.borrow().clone(), edges)
        };
        assert_eq!(cost("ann").await, (vec![1], vec![4, 12]));
        assert_eq!(cost("dan").await, (vec![1], vec![4, 12]));
        assert_eq!(cost("ben").await, (vec![1], vec![4]));
    }

    /// Given the fixture, when alice, bob, ghost (no vertex) and alice again are kept by id
    /// among alice, ghost and dave, then alice twice and ghost remain, and its negative form
    /// keeps bob; neither reads a vertex.
    #[tokio::test]
    async fn has_id_keeps_the_listed_vertices_without_a_read() {
        let store = Store::new();
        let four = || unchecked(&["alice", "bob", "ghost", "alice"]);
        let kept = four().has_id(ids_of(&["alice", "ghost", "dave"]));
        assert_eq!(store.ids(kept).await, vec!["alice", "alice", "ghost"]);
        let others = four().not(|b| b.has_id(ids_of(&["alice", "ghost"])));
        assert_eq!(store.ids(others).await, vec!["bob"]);
        assert_eq!((store.gets.get(), store.queries.get()), (0, 0));
    }

    /// Given alice knows bob and carol, fay knows gus knows hal, and carol knows dave, when
    /// has_id runs in a repeat body, an until condition and on an edge's source, then: alice's
    /// friends among bob and carol are both (1 query); the walk from fay until hal ends on hal
    /// after 2 rounds (2 queries, no vertex read); dave's knows edges from carol are carol's.
    #[tokio::test]
    async fn has_id_runs_in_bodies_until_conditions_and_on_edge_ends() {
        let store = Store::new();
        let friends =
            unchecked(&["alice"]).repeat(|b| b.out(knows()).has_id(ids_of(&["bob", "carol"])), 1);
        assert_eq!(store.ids(friends).await, vec!["bob", "carol"]);
        assert_eq!(store.queries.get(), 1);
        let walk = unchecked(&["fay"]).repeat_with(
            |b| b.out(knows()),
            Repeat::until(|c| c.has_id([v("hal")]), 5),
        );
        assert_eq!(store.ids(walk).await, vec!["hal"]);
        assert_eq!(store.queries.get(), 3);
        let from_carol = unchecked(&["dave"])
            .in_e(knows())
            .where_(|e| e.out_v().has_id([v("carol")]));
        assert_eq!(store.edge_names(from_carol).await, vec!["carol knows dave"]);
        assert_eq!((store.gets.get(), store.queries.get()), (0, 4));
    }

    /// Given ivy has_site jon, has_ kim, has lou and hasx lou, when ivy's edges are kept to
    /// has_site, has and hasx after one query of all labels, then they reach jon, lou and lou
    /// in 1 query (any_of takes 3); any_of has and hasx only hasx queries hasx alone.
    #[tokio::test]
    async fn only_keeps_a_label_set_from_one_query() {
        let store = Store::new();
        let three = || ["has_site", "has", "hasx"].map(label);
        let one_query = unchecked(&["ivy"]).out(Labels::all().only(three()));
        assert_eq!(store.ids(one_query).await, vec!["jon", "lou", "lou"]);
        assert_eq!(store.queries.get(), 1);
        let per_label = unchecked(&["ivy"]).out(Labels::any_of(three()));
        assert_eq!(store.ids(per_label).await, vec!["jon", "lou", "lou"]);
        assert_eq!(store.queries.get(), 4);
        let narrowed = Labels::any_of([label("has"), label("hasx")]).only([label("hasx")]);
        let hasx = unchecked(&["ivy"]).out_e(narrowed);
        assert_eq!(store.edge_names(hasx).await, vec!["ivy hasx lou"]);
        assert_eq!(store.queries.get(), 5);
    }

    /// Given storage closures whose futures are `Send`, when any terminal is called, then its
    /// future is `Send`: the fan-out of a hop, a batch read or a tree step holds no borrowed
    /// stream closure.
    #[test]
    fn terminals_over_send_closures_are_send() {
        use std::future::ready;
        fn assert_send<T: Send>(_: T) {}
        let query_edges_fn = |_: Key| ready(Ok::<Vec<EdgeItem>, StoreError>(Vec::new()));
        let get_vertices_fn = |_: Vec<Key>| ready(Ok::<Vec<(Key, Record)>, StoreError>(Vec::new()));
        let get_edges_fn = |_: Vec<Key>| ready(Ok::<Vec<EdgeItem>, StoreError>(Vec::new()));
        let query_prefix_fn = |_: Key| ready(Ok::<Vec<Key>, StoreError>(Vec::new()));
        let query_range_fn = |_: KeyRange| ready(Ok::<Vec<Key>, StoreError>(Vec::new()));
        let on_vertices = Traversal::v([v("a")]);
        let on_edges = on_vertices.clone().out_e(label("knows"));
        let name = PropertyKey::parse("name").unwrap();
        let names = [name.clone()];
        macro_rules! send {
            ($terminal:ident, $traversal:expr $(, $key:expr)?) => {
                assert_send($terminal(&$traversal, $($key,)? query_edges_fn, get_vertices_fn, get_edges_fn, query_prefix_fn, no_tree_index, query_range_fn))
            };
        }
        send!(ids, on_vertices);
        send!(vertices, on_vertices);
        send!(edges, on_edges);
        send!(paths, on_vertices);
        send!(paths, on_edges);
        send!(count, on_vertices);
        send!(count, on_edges);
        send!(values, on_vertices, &name);
        send!(values, on_edges, &name);
        send!(value_rows, on_vertices, &names);
        send!(value_rows, on_edges, &names);
        send!(group_count, on_vertices);
        send!(group_count, on_edges);
        send!(group_count_by_label, on_vertices);
        send!(group_count_by_label, on_edges);
        send!(group_count_by, on_vertices, &name);
        send!(group_count_by, on_edges, &name);
    }
}
