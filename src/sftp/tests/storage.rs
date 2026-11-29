use std::io::{Cursor, Seek, Write};
use std::path::Path;
use tokio_util::sync::CancellationToken;

use crate::sftp::checkpoint::Partial;
use crate::sftp::local::{Destination, STATE_DIR};
use crate::sftp::stamp::{FileStamp, Identity};
use crate::sftp::transfer::copy_data;

fn identity(size: u64) -> Identity {
    Identity {
        url: String::from("sftp://alice@example.test:22/file"),
        host_key: String::from("test-key"),
        stamp: FileStamp { size, modified: Some(1_700_000_000) },
    }
}

#[test]
fn resume_requires_the_same_host_key_url_size_and_mtime() {
    let original = identity(10);
    assert!(original.can_resume(&original));
    let mut changed = original.clone();
    changed.stamp.size += 1;
    assert!(!original.can_resume(&changed));
    changed = original.clone();
    changed.stamp.modified = Some(2);
    assert!(!original.can_resume(&changed));
    changed = original.clone();
    changed.url.push('x');
    assert!(!original.can_resume(&changed));
    changed = original.clone();
    changed.host_key.push('x');
    assert!(!original.can_resume(&changed));
    changed.stamp.modified = None;
    assert!(!changed.can_resume(&changed));
}

#[test]
fn checkpoints_discard_uncommitted_tail_bytes_after_a_crash() {
    let root = tempfile::tempdir().unwrap();
    let destination = Destination::beneath(root.path(), "file").unwrap();
    let mut partial = Partial::open(destination.clone(), identity(8)).unwrap();
    partial.file.write_all(b"abc").unwrap();
    partial.checkpoint(3).unwrap();
    partial.file.write_all(b"unsynced").unwrap();
    drop(partial);
    let resumed = Partial::open(destination, identity(8)).unwrap();
    assert_eq!(resumed.offset, 3);
    assert_eq!(resumed.file.metadata().unwrap().len(), 3);
}

#[test]
fn a_different_remote_cannot_reuse_old_partial_bytes() {
    let root = tempfile::tempdir().unwrap();
    let destination = Destination::beneath(root.path(), "file").unwrap();
    let mut partial = Partial::open(destination.clone(), identity(8)).unwrap();
    partial.file.write_all(b"old").unwrap();
    partial.checkpoint(3).unwrap();
    drop(partial);
    let mut changed = identity(8);
    changed.stamp.modified = Some(1_700_000_001);
    let reset = Partial::open(destination, changed).unwrap();
    assert_eq!(reset.offset, 0);
    assert_eq!(reset.file.metadata().unwrap().len(), 0);
}

#[test]
fn transfers_to_the_same_output_are_exclusive() {
    let root = tempfile::tempdir().unwrap();
    let destination = Destination::beneath(root.path(), "file").unwrap();
    let partial = Partial::open(destination.clone(), identity(8)).unwrap();
    assert!(Partial::open(destination.clone(), identity(8)).is_err());
    drop(partial);
    assert!(Partial::open(destination, identity(8)).is_ok());
}

#[test]
fn publication_never_clobbers_without_explicit_overwrite() {
    let root = tempfile::tempdir().unwrap();
    let destination = Destination::beneath(root.path(), "file").unwrap();
    std::fs::write(destination.path(), b"original").unwrap();
    let mut partial = Partial::open(destination.clone(), identity(3)).unwrap();
    partial.file.write_all(b"new").unwrap();
    assert!(partial.publish(false).is_err());
    drop(partial);
    assert_eq!(std::fs::read(destination.path()).unwrap(), b"original");
    let mut partial = Partial::open(destination.clone(), identity(3)).unwrap();
    partial.file.write_all(b"new").unwrap();
    partial.publish(true).unwrap();
    assert_eq!(std::fs::read(destination.path()).unwrap(), b"new");
}

#[test]
fn failed_publication_preserves_completed_bytes_for_resume() {
    let root = tempfile::tempdir().unwrap();

    // Small file (< 8 MiB): no checkpoint existed before publish failed.
    let small_dest = Destination::beneath(root.path(), "small.bin").unwrap();
    std::fs::write(small_dest.path(), b"existing").unwrap();
    let small_payload = b"fresh-data";
    let small_id = identity(small_payload.len() as u64);
    let mut partial = Partial::open(small_dest.clone(), small_id.clone()).unwrap();
    copy_data(
        &mut Cursor::new(small_payload.as_slice()),
        &mut partial,
        small_payload.len() as u64,
        &CancellationToken::new(),
        &crate::ui::Silent,
    )
    .unwrap();
    assert!(partial.publish(false).is_err());
    partial.checkpoint_progress().unwrap();
    drop(partial);

    let mut resumed = Partial::open(small_dest.clone(), small_id).unwrap();
    assert_eq!(resumed.offset, small_payload.len() as u64);
    assert_eq!(resumed.file.metadata().unwrap().len(), small_payload.len() as u64);
    resumed.publish(true).unwrap();
    assert_eq!(std::fs::read(small_dest.path()).unwrap(), small_payload);

    // Multi-chunk file (> 8 MiB): uncheckpointed tail past 8 MiB must survive failed publish.
    let big_len = 8 * 1024 * 1024 + 512;
    let big_payload: Vec<u8> = (0..big_len).map(|i| (i % 251) as u8).collect();
    let big_dest = Destination::beneath(root.path(), "big.bin").unwrap();
    std::fs::write(big_dest.path(), b"existing").unwrap();
    let big_id = identity(big_len as u64);
    let mut partial = Partial::open(big_dest.clone(), big_id.clone()).unwrap();
    copy_data(
        &mut Cursor::new(big_payload.as_slice()),
        &mut partial,
        big_len as u64,
        &CancellationToken::new(),
        &crate::ui::Silent,
    )
    .unwrap();
    assert!(partial.publish(false).is_err());
    partial.checkpoint_progress().unwrap();
    drop(partial);

    let mut resumed = Partial::open(big_dest.clone(), big_id).unwrap();
    assert_eq!(resumed.offset, big_len as u64);
    assert_eq!(resumed.file.metadata().unwrap().len(), big_len as u64);
    resumed.publish(true).unwrap();
    assert_eq!(std::fs::read(big_dest.path()).unwrap(), big_payload);
}

#[test]
fn checkpoint_failure_is_included_in_error_context() {
    use crate::sftp::download::retryable;
    use crate::sftp::session::sanitize_ssh_error;
    use crate::sftp::transfer::{RemoteRead, with_checkpoint};

    let root = tempfile::tempdir().unwrap();
    let destination = Destination::beneath(root.path(), "file.bin").unwrap();
    let mut partial = Partial::open(destination.clone(), identity(16)).unwrap();
    partial.file.write_all(b"partial").unwrap();

    // Replace `.rdm-sftp` with a regular file so checkpoint creation fails
    // deterministically (ENOTDIR), even when tests run as root.
    let state_dir = root.path().join(STATE_DIR);
    std::fs::remove_dir_all(&state_dir).unwrap();
    std::fs::write(&state_dir, b"not-a-dir").unwrap();

    let io_err: anyhow::Error = RemoteRead(std::io::Error::new(
        std::io::ErrorKind::ConnectionReset,
        "reset",
    ))
    .into();
    let wrapped_io = with_checkpoint(io_err, &mut partial);
    let io_chain = format!("{wrapped_io:#}");
    assert!(io_chain.contains("SFTP resume checkpoint was not saved"));
    assert!(io_chain.contains("SFTP read failed"));
    assert!(retryable(&wrapped_io));

    let ssh_err: anyhow::Error = ssh2::Error::from_errno(ssh2::ErrorCode::Session(-13)).into();
    let wrapped_ssh = sanitize_ssh_error(with_checkpoint(ssh_err, &mut partial));
    let ssh_chain = format!("{wrapped_ssh:#}");
    assert!(ssh_chain.contains("SFTP resume checkpoint was not saved"));
    assert!(ssh_chain.contains("SSH/SFTP operation failed"));
    assert!(retryable(&wrapped_ssh));
}

#[test]
fn empty_files_are_published_and_short_reads_are_not() {
    let root = tempfile::tempdir().unwrap();
    let empty = Destination::beneath(root.path(), "empty").unwrap();
    let mut partial = Partial::open(empty.clone(), identity(0)).unwrap();
    copy_data(&mut Cursor::new(b""), &mut partial, 0, &CancellationToken::new(), &crate::ui::Silent).unwrap();
    partial.publish(false).unwrap();
    assert_eq!(std::fs::metadata(empty.path()).unwrap().len(), 0);
    let short = Destination::beneath(root.path(), "short").unwrap();
    let mut partial = Partial::open(short.clone(), identity(10)).unwrap();
    assert!(copy_data(&mut Cursor::new(b"abc"), &mut partial, 10, &CancellationToken::new(), &crate::ui::Silent).is_err());
    assert!(!short.path().exists());
}

#[test]
fn cancellation_stops_before_writing_or_publishing() {
    let root = tempfile::tempdir().unwrap();
    let destination = Destination::beneath(root.path(), "file").unwrap();
    let mut partial = Partial::open(destination.clone(), identity(3)).unwrap();
    let cancel = CancellationToken::new();
    cancel.cancel();
    assert!(copy_data(&mut Cursor::new(b"abc"), &mut partial, 3, &cancel, &crate::ui::Silent).is_err());
    assert_eq!(partial.file.metadata().unwrap().len(), 0);
    assert!(!destination.path().exists());
}

#[test]
fn directory_and_state_symlinks_cannot_redirect_writes() {
    let root = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    std::os::unix::fs::symlink(outside.path(), root.path().join("linked")).unwrap();
    let linked = Destination::beneath(root.path(), "linked/file").unwrap();
    assert!(Partial::open(linked, identity(1)).is_err());
    assert!(!outside.path().join("file").exists());
    std::os::unix::fs::symlink(outside.path(), root.path().join(STATE_DIR)).unwrap();
    let file = Destination::beneath(root.path(), "file").unwrap();
    assert!(Partial::open(file, identity(1)).is_err());
    assert_eq!(std::fs::read_dir(outside.path()).unwrap().count(), 0);
}

/// The destination stat is the decision that skips or classifies a download,
/// so it has to be as unforgeable as the write is.
#[test]
fn destination_metadata_is_never_read_through_a_swapped_parent() {
    let root = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    std::fs::write(outside.path().join("file"), b"not ours").unwrap();
    std::os::unix::fs::symlink(outside.path(), root.path().join("linked")).unwrap();

    let linked = Destination::beneath(root.path(), "linked/file").unwrap();
    assert!(linked.metadata().is_err(), "a file outside the root was inspected");

    let plain = Destination::beneath(root.path(), "file").unwrap();
    assert!(plain.metadata().unwrap().is_none());
    std::fs::write(plain.path(), b"abc").unwrap();
    assert_eq!(plain.metadata().unwrap().unwrap().len(), 3);
}

#[test]
fn outside_outputs_do_not_turn_untrusted_parents_into_roots() {
    let destination = Destination::from_output(Path::new("/tmp/elsewhere/a/file"), Path::new("/tmp/downloads")).unwrap();
    assert_eq!(destination.root, Path::new("/"));
    assert_eq!(destination.relative, Path::new("tmp/elsewhere/a/file"));
    assert!(Destination::from_output(
        Path::new("/tmp/downloads/.rdm-sftp/payload"),
        Path::new("/tmp/downloads"),
    ).is_err());
}

#[test]
fn destination_metadata_does_not_create_missing_subdirectories() {
    let root = tempfile::tempdir().unwrap();
    let nested = Destination::beneath(root.path(), "a/b/file.bin").unwrap();
    assert!(nested.metadata().unwrap().is_none());
    assert!(!root.path().join("a").exists());

    std::fs::write(root.path().join("not_a_dir"), b"file").unwrap();
    let invalid = Destination::beneath(root.path(), "not_a_dir/file.bin").unwrap();
    assert!(invalid.metadata().is_err());
}

#[test]
fn unchanged_and_initial_checkpoints_are_skipped_without_losing_recovery() {
    use std::os::unix::fs::MetadataExt;
    use crate::sftp::local::state_paths;

    let root = tempfile::tempdir().unwrap();
    let destination = Destination::beneath(root.path(), "file").unwrap();
    let (dir, key) = state_paths(&destination.relative).unwrap();
    let metadata_path = root.path().join(&dir).join(format!("{key}.json"));
    let part_path = root.path().join(&dir).join(format!("{key}.part"));

    // Fresh open does not create or sync a checkpoint before bytes move.
    let mut partial = Partial::open(destination.clone(), identity(16)).unwrap();
    assert!(!metadata_path.exists());
    partial.checkpoint(0).unwrap();
    assert!(!metadata_path.exists());

    // Simulate interruption before any checkpoint: uncommitted bytes are discarded.
    partial.file.write_all(b"uncommitted").unwrap();
    drop(partial);
    let mut partial = Partial::open(destination.clone(), identity(16)).unwrap();
    assert_eq!(partial.offset, 0);
    assert_eq!(partial.file.metadata().unwrap().len(), 0);
    assert!(!metadata_path.exists());

    // Checkpoint real progress, then confirm unchanged checkpoint and resume keep the inode.
    partial.file.write_all(b"abcd").unwrap();
    partial.checkpoint(4).unwrap();
    assert!(metadata_path.exists());
    let initial_ino = std::fs::metadata(&metadata_path).unwrap().ino();
    partial.checkpoint(4).unwrap();
    assert_eq!(std::fs::metadata(&metadata_path).unwrap().ino(), initial_ino);
    drop(partial);

    let mut resumed = Partial::open(destination.clone(), identity(16)).unwrap();
    assert_eq!(resumed.offset, 4);
    assert_eq!(std::fs::metadata(&metadata_path).unwrap().ino(), initial_ino);
    resumed.file.write_all(b"efgh").unwrap();
    resumed.checkpoint(8).unwrap();
    let updated_ino = std::fs::metadata(&metadata_path).unwrap().ino();
    assert_ne!(updated_ino, initial_ino);

    // Publish cleans up both .part and .json when metadata exists.
    resumed.file.write_all(b"ijklmnop").unwrap();
    resumed.publish(false).unwrap();
    assert_eq!(std::fs::read(destination.path()).unwrap(), b"abcdefghijklmnop");
    assert!(!part_path.exists());
    assert!(!metadata_path.exists());
}

#[test]
fn recovery_at_eight_mib_boundary_and_after_invalidation_or_identity_reset() {
    use std::io::Read;
    use std::os::unix::fs::MetadataExt;
    use crate::sftp::local::state_paths;

    struct FailAfter {
        data: Vec<u8>,
        pos: usize,
        fail_at: usize,
    }

    impl Read for FailAfter {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            if self.pos >= self.fail_at {
                return Err(std::io::Error::new(std::io::ErrorKind::ConnectionReset, "drop"));
            }
            let avail = (self.fail_at - self.pos).min(self.data.len() - self.pos).min(buf.len());
            if avail == 0 {
                return Ok(0);
            }
            buf[..avail].copy_from_slice(&self.data[self.pos..self.pos + avail]);
            self.pos += avail;
            Ok(avail)
        }
    }

    let eight_mib = 8 * 1024 * 1024;
    let total = eight_mib + 1024;
    let payload: Vec<u8> = (0..total).map(|i| (i % 251) as u8).collect();
    let root = tempfile::tempdir().unwrap();
    let destination = Destination::beneath(root.path(), "big.bin").unwrap();
    let (dir, key) = state_paths(&destination.relative).unwrap();
    let metadata_path = root.path().join(&dir).join(format!("{key}.json"));

    // Interrupt immediately after the 8 MiB checkpoint boundary.
    let mut partial = Partial::open(destination.clone(), identity(total as u64)).unwrap();
    let mut reader = FailAfter { data: payload.clone(), pos: 0, fail_at: eight_mib };
    assert!(copy_data(&mut reader, &mut partial, total as u64, &CancellationToken::new(), &crate::ui::Silent).is_err());
    let boundary_ino = std::fs::metadata(&metadata_path).unwrap().ino();
    let committed = partial.file.stream_position().unwrap();
    assert_eq!(committed, eight_mib as u64);
    partial.checkpoint(committed).unwrap();
    assert_eq!(std::fs::metadata(&metadata_path).unwrap().ino(), boundary_ino);
    drop(partial);

    // Resume from the 8 MiB boundary and finish cleanly.
    let mut resumed = Partial::open(destination.clone(), identity(total as u64)).unwrap();
    assert_eq!(resumed.offset, eight_mib as u64);
    copy_data(
        &mut Cursor::new(&payload[eight_mib..]),
        &mut resumed,
        total as u64,
        &CancellationToken::new(),
        &crate::ui::Silent,
    )
    .unwrap();
    resumed.publish(false).unwrap();
    assert_eq!(std::fs::read(destination.path()).unwrap(), payload);
    assert!(!metadata_path.exists());

    // Identity mismatch unlinks stale metadata so reverting to the old identity
    // cannot trust uncommitted bytes written under the newer identity.
    let other_dest = Destination::beneath(root.path(), "revert.bin").unwrap();
    let (other_dir, other_key) = state_paths(&other_dest.relative).unwrap();
    let other_meta = root.path().join(&other_dir).join(format!("{other_key}.json"));
    let id_a = identity(10);
    let mut id_b = identity(10);
    id_b.stamp.modified = Some(1_700_000_009);

    let mut p_a = Partial::open(other_dest.clone(), id_a.clone()).unwrap();
    p_a.file.write_all(b"aaaa").unwrap();
    p_a.checkpoint(4).unwrap();
    drop(p_a);

    let mut p_b = Partial::open(other_dest.clone(), id_b).unwrap();
    assert!(!other_meta.exists());
    p_b.file.write_all(b"bbbbbb").unwrap();
    drop(p_b);

    let mut reverted = Partial::open(other_dest, id_a).unwrap();
    assert_eq!(reverted.offset, 0);
    assert_eq!(reverted.file.metadata().unwrap().len(), 0);
    reverted.file.write_all(b"xx").unwrap();
    reverted.checkpoint(2).unwrap();
    reverted.invalidate().unwrap();
    assert_eq!(reverted.offset, 0);
    assert_eq!(reverted.file.metadata().unwrap().len(), 0);
    assert!(!other_meta.exists());
}
