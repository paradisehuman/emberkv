//! emberkv: a small persistent key-value store.
//!
//! ```
//! # fn main() -> emberkv::Result<()> {
//! # let dir = tempfile::tempdir()?;
//! # let path = dir.path();
//! use emberkv::Store;
//!
//! let store = Store::open(path)?;
//! store.set(b"lang", b"rust")?;
//! assert_eq!(store.get(b"lang")?.as_deref(), Some(&b"rust"[..]));
//! store.delete(b"lang")?;
//! # Ok(())
//! # }
//! ```

mod error;
mod record;
mod repair;
mod segment;
mod store;

pub use error::{Error, Result};
pub use record::{MAX_KEY_LEN, MAX_VALUE_LEN};
pub use repair::{Repair, repair};
pub use store::{Options, Stats, Store, SyncPolicy, Ticket};
