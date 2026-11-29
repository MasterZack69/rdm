//! Durable checkpoints and atomic publication. The old output survives until
//! its replacement is complete; HTTP .part/.rdm files are never reused.
//!
//! Durability here is payload *and* directory: the file contents are fsynced
//! before every checkpoint and before publication, and `safe_file`'s rename
//! and unlink fsync the directories whose entries they changed, so a power
//! loss cannot lose the rename that made those contents reachable.

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::PathBuf;

use crate::safe_file::{self, Access, Existing, DEFAULT_FILE_MODE, PRIVATE_FILE_MODE};
use super::local::{Destination, lock_output, state_paths, try_lock_output};
use super::stamp::Identity;

const MAX_METADATA: u64 = 32 * 1024;

#[derive(Serialize, Deserialize)]
struct Record {
    version: u8,
    identity: Identity,
    committed: u64,
}

pub(crate) struct Partial {
    pub file: File,
    pub offset: u64,
    destination: Destination,
    identity: Identity,
    directory: PathBuf,
    part: PathBuf,
    metadata: PathBuf,
    has_metadata: bool,
    _lock: File,
}

impl Partial {
    pub fn open(destination: Destination, identity: Identity) -> Result<Self> {
        destination.prepare()?;
        let (directory, key) = state_paths(&destination.relative)?;
        let lock = lock_output(&destination.root, &destination.relative)?;
        let part = directory.join(format!("{key}.part"));
        let metadata = directory.join(format!("{key}.json"));
        let file = safe_file::open_beneath(
            &destination.root, &part, Existing::Open, Access::ReadWrite, DEFAULT_FILE_MODE,
        )?;
        let length = file.metadata()?.len();
        let mut has_metadata = false;
        let mut offset = 0;
        if let Some(meta_stat) = safe_file::metadata_beneath(&destination.root, &metadata)? {
            let record = if meta_stat.len() <= MAX_METADATA {
                let mut meta = safe_file::open_beneath(
                    &destination.root, &metadata, Existing::OpenExisting, Access::ReadWrite,
                    PRIVATE_FILE_MODE,
                )?;
                let mut bytes = Vec::new();
                (&mut meta).take(MAX_METADATA + 1).read_to_end(&mut bytes)?;
                if bytes.len() as u64 <= MAX_METADATA {
                    serde_json::from_slice::<Record>(&bytes).ok()
                } else {
                    None
                }
            } else {
                None
            };
            if let Some(committed) = record
                .filter(|record| {
                    record.version == 1 && identity.can_resume(&record.identity)
                        && record.committed <= length && record.committed <= identity.stamp.size
                })
                .map(|record| record.committed)
                && committed > 0
            {
                offset = committed;
                has_metadata = true;
            } else {
                // Remove stale/unusable metadata before writing new bytes so a
                // remote revert to an earlier identity cannot trust them.
                unlink_if_present(&destination.root, &metadata)?;
            }
        }
        let mut partial = Self {
            file, offset, destination, identity, directory, part, metadata, has_metadata, _lock: lock,
        };
        // Discard writes beyond the last fsynced checkpoint after a crash.
        if length != offset {
            partial.file.set_len(offset)?;
        }
        if offset != 0 {
            partial.file.seek(SeekFrom::Start(offset))?;
        }
        Ok(partial)
    }

    pub fn checkpoint(&mut self, committed: u64) -> Result<()> {
        if committed == self.offset {
            return Ok(());
        }
        self.file.sync_data().context("Cannot flush SFTP partial file")?;
        let record = Record { version: 1, identity: self.identity.clone(), committed };
        let temp = self.directory.join(format!("{}.tmp", safe_file::random_token()));
        let result = (|| {
            let mut file = safe_file::open_beneath(
                &self.destination.root, &temp, Existing::Reject, Access::ReadWrite, PRIVATE_FILE_MODE,
            )?;
            serde_json::to_writer(&mut file, &record).context("Cannot encode SFTP checkpoint")?;
            file.flush()?;
            file.sync_all()?;
            safe_file::publish_beneath(&self.destination.root, &temp, &self.metadata, true)
        })();
        if result.is_err() {
            let _ = safe_file::unlink_beneath(&self.destination.root, &temp);
        }
        result?;
        self.has_metadata = true;
        self.offset = committed;
        Ok(())
    }

    pub fn checkpoint_progress(&mut self) -> Result<()> {
        let committed = self.file.stream_position()?;
        self.checkpoint(committed)
    }

    pub fn invalidate(&mut self) -> Result<()> {
        self.file.set_len(0)?;
        self.file.seek(SeekFrom::Start(0))?;
        if self.has_metadata {
            unlink_if_present(&self.destination.root, &self.metadata)?;
            self.has_metadata = false;
        }
        self.offset = 0;
        Ok(())
    }

    pub fn publish(&mut self, replace: bool) -> Result<()> {
        self.file.sync_all().context("Cannot flush completed SFTP file")?;
        safe_file::publish_beneath(
            &self.destination.root, &self.part, &self.destination.relative, replace,
        )?;
        // The payload is already published. A leftover checkpoint is harmless
        // and will be reset if its part file is no longer there.
        if self.has_metadata {
            let _ = safe_file::unlink_beneath(&self.destination.root, &self.metadata);
            self.has_metadata = false;
        }
        self.offset = 0;
        Ok(())
    }
}

fn unlink_if_present(root: &std::path::Path, relative: &std::path::Path) -> Result<()> {
    match safe_file::unlink_beneath(root, relative) {
        Ok(()) => Ok(()),
        Err(error)
            if error
                .downcast_ref::<std::io::Error>()
                .is_some_and(|io| io.kind() == std::io::ErrorKind::NotFound) =>
        {
            Ok(())
        }
        Err(error) => Err(error),
    }
}

/// Removes the transfer state of a destination that already matches the
/// server, and reports the bytes reclaimed.
///
/// A cancelled or failed transfer keeps its partial payload deliberately, and
/// the published file is never replaced until that payload is complete. Once
/// the published file matches the listing again, those bytes are unreachable:
/// nothing schedules the file, so `Partial::open` is never reached to resume
/// them, and they would be discarded anyway as soon as the remote size or
/// timestamp changed. State for a file that is *still* stale is left alone,
/// which is the case resume exists for.
pub(crate) fn discard_state(destination: &Destination) -> Result<u64> {
    let (directory, key) = state_paths(&destination.relative)?;
    let part = directory.join(format!("{key}.part"));
    // A file that was simply already current has no state at all, so the
    // common case takes no lock and creates no state directory for it.
    // Resolved by descriptor, like every other look at the output tree.
    if !matches!(safe_file::metadata_beneath(&destination.root, &part), Ok(Some(_))) {
        return Ok(0);
    }
    let Some(_lock) = try_lock_output(&destination.root, &destination.relative)? else {
        // Another transfer owns this destination, so its state is in use.
        return Ok(0);
    };
    let reclaimed = match safe_file::metadata_beneath(&destination.root, &part) {
        Ok(Some(meta)) => meta.len(),
        // Anything else is not ours to account for. The unlink below still
        // refuses to follow it.
        _ => 0,
    };
    if safe_file::unlink_beneath(&destination.root, &part).is_err() {
        return Ok(0);
    }
    let _ = safe_file::unlink_beneath(&destination.root, &directory.join(format!("{key}.json")));
    Ok(reclaimed)
}
