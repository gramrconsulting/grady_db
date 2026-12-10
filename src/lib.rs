#![doc = include_str!("../README.md")]

pub mod domain;
pub mod dynamodb;
pub mod graph;
pub mod keys;
pub mod logic;
pub mod memory;
pub mod proved;
pub mod traversal;

// The examples of the guides compile and run as doctests.
#[cfg(doctest)]
#[doc = include_str!("../docs/gremlin.md")]
struct GremlinGuide;

#[cfg(doctest)]
#[doc = include_str!("../docs/guide.md")]
struct Guide;
