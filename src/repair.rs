//! Getting a damaged store to open again.

use std::fs;
use std::path::{Path, PathBuf};

use crate::Result;
use crate::segment::{self, Builder, Segment};

/// What [`repair`] did to one segment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Repair {
    /// Copy of the segment as it was before the repair.
    pub backup: PathBuf,
    /// Size of the damaged parts, which could not be saved.
    pub lost_bytes: u64,
}

/// Rewrites damaged segments of the store in `dir` with only their valid
/// records, keeping a backup of each. Returns what was repaired.
///
/// This is a separate step because it can't be done without consequences: if the
/// lost record was the latest version of a key, the previous version comes back.
pub fn repair(dir: impl AsRef<Path>) -> Result<Vec<Repair>> {
    let dir = dir.as_ref();
    let _lock = segment::lock_dir(dir)?;
    let mut repairs = Vec::new();
    for (id, path) in segment::list(dir)? {
        let segment = Segment::open(path.clone(), id)?;
        if segment
            .scan(segment::HEADER_LEN, |_, _| Ok(()))?
            .damage
            .is_none()
        {
            continue;
        }
        let backup = unused_backup_path(&path);
        fs::copy(&path, &backup)?;
        fs::File::open(&backup)?.sync_all()?;
        let lost_bytes = salvage(dir, &segment)?;
        repairs.push(Repair { backup, lost_bytes });
    }
    Ok(repairs)
}

/// Replaces a segment with a copy that only contains its valid records.
fn salvage(dir: &Path, segment: &Segment) -> Result<u64> {
    let mut rescued = Builder::new(dir, segment.id, segment.compacted)?;
    let mut lost = 0;
    let mut start = segment::HEADER_LEN;
    loop {
        let scan = segment.scan(start, |_, record| {
            rescued.append(record.key, record.value).map(drop)
        })?;
        if scan.damage.is_none() {
            break;
        }
        let next = segment.next_valid_record(scan.end)?;
        lost += next.unwrap_or(segment.len()?) - scan.end;
        match next {
            Some(next) => start = next,
            None => break,
        }
    }
    rescued.publish()?;
    Ok(lost)
}

fn unused_backup_path(path: &Path) -> PathBuf {
    (1..)
        .map(|n| path.with_extension(format!("damaged-{n}")))
        .find(|candidate| !candidate.exists())
        .expect("there are unused numbers")
}
