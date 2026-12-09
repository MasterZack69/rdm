//! SFTP mirrors compare sizes, repair timestamps, and replace stale files
//! atomically. Nothing is transferred to correct metadata alone.

use anyhow::{Context, Result, ensure};
use std::collections::HashSet;
use std::path::Path;
use tokio_util::sync::CancellationToken;

use crate::config::Config;
use crate::engine::ExistingPolicy;
use crate::safe_file;
use crate::sftp::{self, SftpOptions, SftpUrl, discard_state};
use crate::sftp::batch::{Batch, download_files};
use crate::sftp::local::{Destination, STATE_DIR, lock_file};
use crate::sftp::stamp::{Compare, Difference, FileStamp, Verdict, modify_window};
use crate::ui;

use super::report::confirm_bulk_delete;
use super::sftp_orphans::{self, matches_extension};

/// How many stale files are explained before the transfers begin.
const SAMPLE: usize = 5;

/// What the scan decided, with enough detail to explain a surprising run.
#[derive(Default)]
struct Plan {
    current: usize,
    retimed: usize,
    busy: usize,
    missing: usize,
    replaced: usize,
    resized: usize,
    restamped: usize,
    reclaimed: u64,
    sample: Vec<String>,
}

impl Plan {
    fn stale(&mut self, reason: Difference, relative: &str, stamp: &FileStamp) {
        match reason {
            Difference::Missing => self.missing += 1,
            Difference::Replaced => self.replaced += 1,
            Difference::Size { .. } => self.resized += 1,
            Difference::Modified { .. } => self.restamped += 1,
        }
        if self.sample.len() < SAMPLE {
            // A listing chooses these names, so they are only ever drawn safely.
            self.sample.push(format!(
                "{} - {}", ui::terminal_safe(relative), explain(reason, stamp),
            ));
        }
    }
}

/// The reason in the terms a user can check with `ls -l` and `stat`.
fn explain(reason: Difference, stamp: &FileStamp) -> String {
    match reason {
        // The name is already on the line; what the reader does not know is
        // how much this run is about to pull down.
        Difference::Missing => format!("not here yet; {} to fetch", ui::format_size(stamp.size)),
        Difference::Replaced => String::from("changed locally while sync was inspecting it"),
        Difference::Size { local } => format!("{local} bytes locally, {} remotely", stamp.size),
        Difference::Modified { local } => match (local, stamp.modified) {
            (Some(local), Some(remote)) => format!("mtime {local} locally, {remote} remotely"),
            (None, Some(remote)) => format!("no usable local mtime, {remote} remotely"),
            (Some(local), None) => format!("mtime {local} locally, none reported remotely"),
            (None, None) => String::from("no usable timestamps"),
        },
    }
}

struct MirrorPlan {
    mirror_lock: std::fs::File,
    listing: Option<sftp::Listing>,
    skipped: usize,
    plan: Plan,
    to_download: Vec<sftp::RemoteFile>,
    orphans: Vec<sftp_orphans::Orphan>,
}

fn evaluate_entry(
    root: &Path,
    relative_path: &str,
    stamp: &FileStamp,
    compare: Compare,
    window: u64,
    plan: &mut Plan,
) -> Result<Option<Difference>> {
    let destination = Destination::beneath(root, relative_path)?;
    let verdict = match destination.metadata()? {
        None => Verdict::Stale(Difference::Missing),
        Some(local) => match stamp.compare_local(&local, compare, window) {
            // A repair moves no payload bytes, so it happens here rather
            // than being queued as a transfer.
            Verdict::Retime { seconds } => destination.align_modified(&local, seconds)?,
            verdict => verdict,
        },
    };
    match verdict {
        // An interrupted run keeps its partial payload, and this file's
        // published copy already matches the server, so those bytes can
        // never be resumed. Reclaim them instead of leaving them to rot.
        Verdict::Current => {
            plan.current += 1;
            plan.reclaimed += discard_state(&destination)?;
            Ok(None)
        }
        Verdict::Retime { .. } => {
            plan.retimed += 1;
            plan.reclaimed += discard_state(&destination)?;
            Ok(None)
        }
        // Downloading or sweeping would only fight whoever owns it.
        Verdict::Busy => {
            plan.busy += 1;
            Ok(None)
        }
        Verdict::Stale(reason) => Ok(Some(reason)),
    }
}

#[allow(clippy::too_many_arguments)]
fn plan_mirror(
    root: &Path,
    listing: sftp::Listing,
    folder_prefix: Option<&str>,
    delete: bool,
    extensions: &super::Filter,
    compare: Compare,
    window: u64,
    cancel: &CancellationToken,
) -> Result<MirrorPlan> {
    ensure!(!cancel.is_cancelled(), "SFTP sync cancelled during planning");
    std::fs::create_dir_all(root).context("Cannot create SFTP mirror root")?;
    if delete {
        // Only this user-selected root is canonicalised, never a path from
        // the listing. Also catches aliases such as /tmp/.. and home symlinks.
        let actual_root = std::fs::canonicalize(root)?;
        ensure!(actual_root != Path::new("/"), "Refusing to mirror-delete the filesystem root");
        if let Some(home) = dirs::home_dir() {
            ensure!(actual_root != std::fs::canonicalize(home)?, "Refusing to mirror-delete the home directory");
        }
    }
    safe_file::create_dirs_beneath(root, Path::new(STATE_DIR))?;
    let mirror_lock = lock_file(root, &Path::new(STATE_DIR).join("sync.lock"))?;
    let skipped = listing.skipped;
    let mut plan = Plan::default();
    let mut to_download = Vec::new();
    let (orphans, retained_listing) = if delete {
        debug_assert!(folder_prefix.is_none());
        let mut keep: HashSet<&str> = HashSet::with_capacity(listing.files.len());
        for remote in &listing.files {
            ensure!(!cancel.is_cancelled(), "SFTP sync cancelled during planning");
            if !matches_extension(&remote.relative_path, extensions) { continue; }
            // The same string the orphan sweep reads off disk, so a file this
            // run keeps can never be collected as an orphan of the same run.
            keep.insert(remote.relative_path.as_str());
            let stamp = FileStamp { size: remote.size, modified: remote.modified };
            if let Some(reason) = evaluate_entry(
                root, &remote.relative_path, &stamp, compare, window, &mut plan,
            )? {
                plan.stale(reason, &remote.relative_path, &stamp);
                to_download.push(remote.clone());
            }
        }
        let orphans = sftp_orphans::collect(root, &keep, extensions, cancel)?;
        drop(keep);
        let retained = (!orphans.is_empty()).then_some(listing);
        (orphans, retained)
    } else {
        for mut file in listing.files {
            ensure!(!cancel.is_cancelled(), "SFTP sync cancelled during planning");
            if !matches_extension(&file.relative_path, extensions) { continue; }
            if let Some(folder) = folder_prefix {
                file.relative_path = format!("{folder}/{}", file.relative_path);
            }
            let stamp = FileStamp { size: file.size, modified: file.modified };
            if let Some(reason) = evaluate_entry(
                root, &file.relative_path, &stamp, compare, window, &mut plan,
            )? {
                plan.stale(reason, &file.relative_path, &stamp);
                to_download.push(file);
            }
        }
        (Vec::new(), None)
    };
    debug_assert!(to_download.windows(2).all(|w| w[0].relative_path <= w[1].relative_path));
    Ok(MirrorPlan {
        mirror_lock,
        listing: retained_listing,
        skipped,
        plan,
        to_download,
        orphans,
    })
}

fn delete_orphans_with(
    root: &Path,
    orphans: &[sftp_orphans::Orphan],
    _mirror_lock: std::fs::File,
    cancel: &CancellationToken,
    mut before_remove: impl FnMut(&Path),
) -> Result<()> {
    // Keep `_mirror_lock` owned by this blocking worker so aborting the async
    // caller cannot release `sync.lock` while unlinks are still executing.
    for orphan in orphans {
        ensure!(!cancel.is_cancelled(), "SFTP sync cancelled during deletion");
        before_remove(&orphan.relative);
        let label = crate::sftp::local::path_text(&orphan.relative)?;
        sftp_orphans::remove(root, orphan).with_context(|| {
            format!("Cannot remove orphan {}", ui::terminal_safe(label))
        })?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn run(
    cfg: &Config,
    url: &str,
    requested_connections: Option<usize>,
    parallel: usize,
    delete: bool,
    extensions: super::Filter,
    allow_private: bool,
    output_dir: Option<String>,
    cancel: CancellationToken,
) -> Result<()> {
    ensure!(!delete || output_dir.is_some(), "SFTP sync --delete requires -o naming a dedicated mirror directory");
    let compare = Compare::from_env()?;
    let window = modify_window()?;
    let target = SftpUrl::parse(url)?;
    let options = SftpOptions::from_config(cfg)?;
    let listing = sftp::list_scoped(
        url,
        &options,
        allow_private,
        cancel.clone(),
        extensions.no_folders,
    )
    .await?
    .context("SFTP sync requires a directory, not a single file")?;
    ensure!(
        !cancel.is_cancelled(),
        "SFTP sync cancelled during scanning"
    );
    ensure!(
        !delete || listing.skipped == 0,
        "SFTP listing omitted symlinks or special files; refusing --delete"
    );
    let root = std::path::absolute(output_dir.as_deref().unwrap_or(&cfg.download_dir))?;
    if requested_connections.is_some_and(|count| count > 1) {
        eprintln!("  SFTP uses one stream per file; -p controls concurrent files.");
    }
    let folder_prefix = output_dir.is_none().then(|| target.folder_name().to_owned());
    let plan_root = root.clone();
    let plan_extensions = extensions.clone();
    let plan_cancel = cancel.clone();
    let MirrorPlan { mirror_lock, listing, skipped, plan, to_download, orphans } =
        tokio::task::spawn_blocking(move || {
            plan_mirror(
                &plan_root,
                listing,
                folder_prefix.as_deref(),
                delete,
                &plan_extensions,
                compare,
                window,
                &plan_cancel,
            )
        })
        .await
        .context("SFTP planning worker panicked")??;
    let download_count = to_download.len();
    eprintln!("  Up to date : {}", plan.current);
    if plan.retimed > 0 {
        eprintln!("  Retimed    : {} (same size; timestamp taken from the server)", plan.retimed);
    }
    if plan.busy > 0 {
        eprintln!("  In use     : {} (another transfer owns them; left untouched)", plan.busy);
    }
    if plan.reclaimed > 0 {
        eprintln!("  Reclaimed  : {} of abandoned partial data", ui::format_size(plan.reclaimed));
    }
    // Built from the nonzero reasons only, so it always adds up to the total
    // and never invites a reader to scan categories that do not apply.
    let breakdown: Vec<String> = [
        (plan.missing, "new"),
        (plan.resized, "different size"),
        (plan.restamped, "different timestamp"),
        (plan.replaced, "changed mid-scan"),
    ]
    .into_iter()
    .filter(|(count, _)| *count > 0)
    .map(|(count, label)| format!("{count} {label}"))
    .collect();
    if breakdown.is_empty() {
        eprintln!("  To download: 0");
    } else {
        eprintln!("  To download: {download_count} ({})", breakdown.join(", "));
    }
    eprintln!("  Skipped    : {skipped} symlink(s) or special file(s)");
    if !plan.sample.is_empty() {
        eprintln!("  Will download:");
        for line in &plan.sample {
            eprintln!("    + {line}");
        }
        // Five lines under a count of six reads as the whole list. Say so.
        let hidden = download_count.saturating_sub(plan.sample.len());
        if hidden > 0 {
            eprintln!("    … and {hidden} more");
        }
    }
    if delete { eprintln!("  To delete  : {}", orphans.len()); }
    // This does not touch the persistent queue or run unrelated queue items.
    // Every error is propagated before the deletion phase can be reached.
    download_files(to_download, options.clone(), Batch {
        root: root.clone(),
        parallel,
        allow_private,
        policy: ExistingPolicy::Overwrite,
        quiet: false,
    }, cancel.clone()).await?;
    ensure!(!cancel.is_cancelled(), "SFTP sync cancelled; no orphan deletion performed");
    if !orphans.is_empty() {
        let listing = listing.context("Missing SFTP listing for deletion check")?;
        // A listing is not a server-side snapshot. Re-read it immediately
        // before deleting so a tree that changed during download is refused.
        let refreshed = sftp::list_scoped(
            url,
            &options,
            allow_private,
            cancel.clone(),
            extensions.no_folders,
        )
        .await?
        .context("SFTP source stopped being a directory; refusing deletion")?;
        ensure!(
            refreshed == listing,
            "SFTP tree changed during sync; no orphan deletion performed"
        );
        let local_total = plan.current + plan.retimed + plan.busy + download_count + orphans.len();
        if !confirm_bulk_delete(orphans.len(), local_total) {
            return Ok(());
        }
        let delete_root = root.clone();
        let delete_cancel = cancel.clone();
        tokio::task::spawn_blocking(move || {
            delete_orphans_with(&delete_root, &orphans, mirror_lock, &delete_cancel, |_| {})
        })
        .await
        .context("SFTP deletion worker panicked")??;
    }
    eprintln!("  SFTP sync complete.");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::{File, FileTimes};
    use std::time::{Duration, UNIX_EPOCH};

    fn remote(relative: &str, size: u64, modified: u64) -> sftp::RemoteFile {
        sftp::RemoteFile {
            url: format!("sftp://alice@example.test:22/root/{relative}"),
            relative_path: relative.to_owned(),
            size,
            modified: Some(modified),
        }
    }

    #[tokio::test]
    async fn planning_checks_cancellation_and_skips_dir_creation_for_current_and_missing_files() {
        let root = tempfile::tempdir().unwrap();
        let current_dir = root.path().join("existing");
        std::fs::create_dir(&current_dir).unwrap();
        let current_file = current_dir.join("ok.bin");
        std::fs::write(&current_file, b"hello").unwrap();
        File::options()
            .write(true)
            .open(&current_file)
            .unwrap()
            .set_times(FileTimes::new().set_modified(UNIX_EPOCH + Duration::from_secs(1_700_000_000)))
            .unwrap();

        let listing = sftp::Listing {
            root_url: String::from("sftp://alice@example.test:22/root"),
            files: vec![
                remote("existing/ok.bin", 5, 1_700_000_000),
                remote("missing/sub/new.bin", 12, 1_700_000_000),
            ],
            skipped: 0,
        };

        let cancel = CancellationToken::new();
        let plan_root = root.path().to_path_buf();
        let plan_cancel = cancel.clone();
        let listing_copy = listing.clone();
        let result = tokio::task::spawn_blocking(move || {
            plan_mirror(
                &plan_root,
                listing_copy,
                None,
                false,
                &Default::default(),
                Compare::Size,
                2,
                &plan_cancel,
            )
        })
        .await
        .unwrap()
        .unwrap();

        assert_eq!(result.plan.current, 1);
        assert_eq!(result.plan.missing, 1);
        assert_eq!(result.to_download.len(), 1);
        assert!(!current_dir.join(STATE_DIR).exists());
        assert!(!root.path().join("missing").exists());

        cancel.cancel();
        let plan_root = root.path().to_path_buf();
        let err = tokio::task::spawn_blocking(move || {
            plan_mirror(
                &plan_root,
                listing,
                None,
                false,
                &Default::default(),
                Compare::Size,
                2,
                &cancel,
            )
        })
        .await
        .unwrap()
        .err()
        .unwrap();
        assert!(err.to_string().contains("cancelled"));
    }

    #[test]
    fn delete_planning_keeps_listing_only_when_orphans_exist() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("keep.bin"), b"12345").unwrap();
        let listing = sftp::Listing {
            root_url: String::from("sftp://alice@example.test:22/root"),
            files: vec![remote("keep.bin", 5, 1_700_000_000)],
            skipped: 0,
        };
        let no_orphans = plan_mirror(
            root.path(),
            listing.clone(),
            None,
            true,
            &Default::default(),
            Compare::Size,
            2,
            &CancellationToken::new(),
        )
        .unwrap();
        assert!(no_orphans.orphans.is_empty());
        assert!(no_orphans.listing.is_none());
        drop(no_orphans);

        std::fs::write(root.path().join("stale.bin"), b"old").unwrap();
        let with_orphans = plan_mirror(
            root.path(),
            listing,
            None,
            true,
            &Default::default(),
            Compare::Size,
            2,
            &CancellationToken::new(),
        )
        .unwrap();
        assert_eq!(with_orphans.orphans.len(), 1);
        assert!(with_orphans.listing.is_some());
    }

    #[tokio::test]
    async fn deletion_worker_holds_mirror_lock_after_async_caller_is_aborted() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("stale.bin"), b"old").unwrap();
        let listing = sftp::Listing {
            root_url: String::from("sftp://alice@example.test:22/root"),
            files: Vec::new(),
            skipped: 0,
        };
        let planned = plan_mirror(
            root.path(),
            listing,
            None,
            true,
            &Default::default(),
            Compare::Size,
            2,
            &CancellationToken::new(),
        )
        .unwrap();
        assert_eq!(planned.orphans.len(), 1);

        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (proceed_tx, proceed_rx) = std::sync::mpsc::channel();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let root_path = root.path().to_path_buf();
        let MirrorPlan { mirror_lock, orphans, .. } = planned;
        let caller = tokio::spawn(async move {
            let cancel = CancellationToken::new();
            tokio::task::spawn_blocking(move || {
                let mut entered = Some(entered_tx);
                let res = delete_orphans_with(&root_path, &orphans, mirror_lock, &cancel, |_| {
                    if let Some(tx) = entered.take() {
                        let _ = tx.send(());
                    }
                    let _ = proceed_rx.recv();
                });
                let _ = done_tx.send(());
                res
            })
            .await
            .unwrap()
        });

        // Wait until the blocking deletion task is inside the loop, then abort the async caller.
        entered_rx.await.unwrap();
        caller.abort();
        let _ = caller.await;

        let lock_rel = Path::new(STATE_DIR).join("sync.lock");
        assert!(
            crate::sftp::local::try_lock_file(root.path(), &lock_rel).unwrap().is_none(),
            "mirror lock must stay held while deletion blocking worker is still running"
        );

        // Allow the deletion worker to finish and verify the lock is released once it exits.
        proceed_tx.send(()).unwrap();
        done_rx.await.unwrap();
        assert!(!root.path().join("stale.bin").exists());
        assert!(crate::sftp::local::try_lock_file(root.path(), &lock_rel).unwrap().is_some());
    }
}
