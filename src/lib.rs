//! emberkv: a small persistent key-value store.

pub mod error;
#[allow(dead_code)] // wired up by the store in the next commit
mod record;

pub use error::{Error, Result};
