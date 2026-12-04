//! Domain types. Values are parsed once at the boundary; holding one proves it is valid.

use std::collections::BTreeMap;

/// Separates key segments; ids and labels may not contain it, so prefix queries cannot over-match.
pub const SEP: char = '#';

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ParseError {
    #[error("{0} must not be empty")]
    Empty(&'static str),
    #[error("{0} must not contain '#': {1}")]
    ContainsSeparator(&'static str, String),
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

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct VertexId(String);

impl VertexId {
    pub fn parse(s: &str) -> Result<Self, ParseError> {
        segment("vertex id", s).map(Self)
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

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PropertyKey(String);

impl PropertyKey {
    pub fn parse(s: &str) -> Result<Self, ParseError> {
        segment("property key", s).map(Self)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

// shortcut: no floats, a DynamoDB number would not round-trip to Int or Float; add a variant when needed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    Str(String),
    Int(i64),
    Bool(bool),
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

/// Identified by (source, label, target): no parallel edges, no separate edge id.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Edge {
    pub source: VertexId,
    pub label: Label,
    pub target: VertexId,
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

    #[test]
    fn the_key_separator_is_rejected_in_ids_and_labels() {
        assert_eq!(
            VertexId::parse("a#b"),
            Err(ParseError::ContainsSeparator("vertex id", "a#b".into()))
        );
        assert_eq!(
            Label::parse("knows#"),
            Err(ParseError::ContainsSeparator("label", "knows#".into()))
        );
    }
}
