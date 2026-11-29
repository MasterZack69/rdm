//! Directory transfers reuse verified SSH/SFTP sessions across files on a
//! bounded worker pool while keeping blocking SSH work off Tokio threads.

use anyhow::{Context, Result};
use ssh2::{Session, Sftp};
use std::collections::VecDeque;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::engine::{ExistingPolicy, Outcome};
use crate::ui::{self, Board, Lane, ProgressSink};
use super::download::{retryable, wait_for_retry};
use super::local::Destination;
use super::options::Authentication;
use super::session::{Cancelled, sanitize_ssh_error, with_session};
use super::stamp::FileStamp;
use super::transfer::{RemoteRead, Transfer};
use super::{RemoteFile, SftpOptions, SftpUrl};

pub(crate) struct Batch {
    pub root: PathBuf,
    pub parallel: usize,
    pub allow_private: bool,
    pub policy: ExistingPolicy,
    pub quiet: bool,
}

struct Display {
    board: Board,
    renderer: tokio::task::JoinHandle<()>,
}

impl Drop for Display {
    fn drop(&mut self) {
        self.board.finish();
        self.renderer.abort();
    }
}

trait SessionDriver: Send {
    fn run_transfer(
        &mut self,
        transfer: &Transfer,
        cancel: &CancellationToken,
        sink: &Arc<dyn ProgressSink>,
    ) -> Result<Outcome>;
}

struct LiveSession<'a> {
    session: &'a Session,
    sftp: &'a Sftp,
}

impl SessionDriver for LiveSession<'_> {
    fn run_transfer(
        &mut self,
        transfer: &Transfer,
        cancel: &CancellationToken,
        sink: &Arc<dyn ProgressSink>,
    ) -> Result<Outcome> {
        transfer.run(self.session, self.sftp, cancel, sink)
    }
}

type SessionTask = Box<
    dyn FnOnce(&mut dyn SessionDriver, &SftpUrl, &CancellationToken) -> Result<SessionStop>
        + Send,
>;

trait SessionConnector: Send + Sync + 'static {
    fn connect_and_run(
        &self,
        target: SftpUrl,
        cancel: CancellationToken,
        run: SessionTask,
    ) -> Pin<Box<dyn Future<Output = Result<SessionStop>> + Send>>;
}

struct LiveConnector {
    authentication: Arc<Authentication>,
    allow_private: bool,
}

impl SessionConnector for LiveConnector {
    fn connect_and_run(
        &self,
        target: SftpUrl,
        cancel: CancellationToken,
        run: SessionTask,
    ) -> Pin<Box<dyn Future<Output = Result<SessionStop>> + Send>> {
        let authentication = Arc::clone(&self.authentication);
        let allow_private = self.allow_private;
        Box::pin(with_session(
            target,
            authentication,
            allow_private,
            cancel,
            move |session, sftp, session_target, worker_cancel| {
                let mut driver = LiveSession { session, sftp };
                run(&mut driver, session_target, worker_cancel)
            },
        ))
    }
}

struct SharedBatch {
    jobs: Mutex<VecDeque<(usize, RemoteFile)>>,
    first_error: Mutex<Option<anyhow::Error>>,
    board: Option<Board>,
    root: PathBuf,
    policy: ExistingPolicy,
    max_retries: u32,
}

impl SharedBatch {
    fn pop(&self) -> Option<(usize, RemoteFile)> {
        self.jobs.lock().unwrap_or_else(|poison| poison.into_inner()).pop_front()
    }

    fn record_error(&self, error: anyhow::Error) {
        let mut slot = self.first_error.lock().unwrap_or_else(|poison| poison.into_inner());
        if slot.is_none() {
            *slot = Some(error);
        }
    }

    fn take_error(&self) -> Option<anyhow::Error> {
        self.first_error.lock().unwrap_or_else(|poison| poison.into_inner()).take()
    }
}

struct PendingJob {
    relative_path: String,
    transfer: Transfer,
    lane: Option<Lane>,
    attempt: u32,
}

impl PendingJob {
    fn sink(&self) -> Arc<dyn ProgressSink> {
        self.lane.as_ref().map_or_else(ui::silent, Lane::sink)
    }

    fn finish_cancelled(self) {
        self.sink().finish();
    }

    fn fail(self, shared: &SharedBatch, error: anyhow::Error) {
        self.sink().finish();
        if let Some(board) = &shared.board {
            board.file_failed();
        }
        let label = ui::terminal_safe(&self.relative_path);
        shared.record_error(error.context(format!("SFTP file: {label}")));
    }
}

enum SessionStop {
    Finished,
    Broken,
    Reconnect(PendingJob),
    Retry(PendingJob),
}

pub(crate) async fn download_files(
    files: Vec<RemoteFile>,
    options: SftpOptions,
    batch: Batch,
    cancel: CancellationToken,
) -> Result<()> {
    let connector = Arc::new(LiveConnector {
        authentication: options.authentication,
        allow_private: batch.allow_private,
    });
    download_files_with(files, options.max_retries, batch, cancel, connector).await
}

async fn download_files_with(
    files: Vec<RemoteFile>,
    max_retries: u32,
    batch: Batch,
    cancel: CancellationToken,
    connector: Arc<dyn SessionConnector>,
) -> Result<()> {
    if files.is_empty() {
        return Ok(());
    }
    let parallel = batch.parallel.clamp(1, crate::args::MAX_PARALLEL);
    let worker_count = parallel.min(files.len());
    let display = if batch.quiet {
        None
    } else {
        let board = Board::new("SFTP", files.len(), worker_count);
        let renderer = board.spawn_renderer();
        Some(Display { board, renderer })
    };
    let shared = Arc::new(SharedBatch {
        jobs: Mutex::new(files.into_iter().enumerate().collect()),
        first_error: Mutex::new(None),
        board: display.as_ref().map(|display| display.board.clone()),
        root: batch.root,
        policy: batch.policy,
        max_retries,
    });
    let mut workers = JoinSet::new();
    for _ in 0..worker_count {
        let shared = Arc::clone(&shared);
        let cancel = cancel.clone();
        let connector = Arc::clone(&connector);
        workers.spawn(async move { worker_loop(shared, cancel, connector).await });
    }
    let mut worker_error = None;
    // Drain every worker before returning so cancelled or failing blocking
    // sessions close and release locks before a caller (such as sync) advances.
    while let Some(result) = workers.join_next().await {
        match result {
            Ok(Ok(())) => {}
            Ok(Err(error)) if worker_error.is_none() => worker_error = Some(error),
            Ok(Err(_)) => {}
            Err(error) if worker_error.is_none() => {
                worker_error = Some(anyhow::Error::new(error).context("SFTP batch worker failed"));
            }
            Err(_) => {}
        }
    }
    match shared.take_error().or(worker_error) {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

async fn worker_loop(
    shared: Arc<SharedBatch>,
    cancel: CancellationToken,
    connector: Arc<dyn SessionConnector>,
) -> Result<()> {
    let mut pending: Option<PendingJob> = None;
    loop {
        if cancel.is_cancelled() {
            if let Some(job) = pending {
                job.finish_cancelled();
            }
            return Err(Cancelled.into());
        }
        let job = match pending.take() {
            Some(job) => job,
            None => match next_job(&shared) {
                Some(job) => job,
                None => return Ok(()),
            },
        };
        let target = job.transfer.target.clone();
        let slot = Arc::new(Mutex::new(Some(job)));
        let run_slot = Arc::clone(&slot);
        let run_shared = Arc::clone(&shared);
        let outcome = connector
            .connect_and_run(
                target,
                cancel.clone(),
                Box::new(move |driver, session_target, worker_cancel| {
                    let current = run_slot
                        .lock()
                        .unwrap_or_else(|poison| poison.into_inner())
                        .take()
                        .context("SFTP worker started without a job")?;
                    run_on_session(driver, session_target, worker_cancel, current, &run_shared)
                }),
            )
            .await;
        match outcome {
            Ok(SessionStop::Finished) => return Ok(()),
            Ok(SessionStop::Broken) => {}
            Ok(SessionStop::Reconnect(next)) => pending = Some(next),
            Ok(SessionStop::Retry(mut job)) => {
                if cancel.is_cancelled() {
                    job.finish_cancelled();
                    return Err(Cancelled.into());
                }
                let sink = job.sink();
                if !wait_for_retry(job.attempt, &cancel, sink.as_ref()).await {
                    job.finish_cancelled();
                    return Err(Cancelled.into());
                }
                job.attempt += 1;
                pending = Some(job);
            }
            Err(error) => {
                let remaining = slot
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner())
                    .take();
                if cancel.is_cancelled() || error.is::<Cancelled>() {
                    if let Some(job) = remaining {
                        job.finish_cancelled();
                    }
                    return Err(Cancelled.into());
                }
                if let Some(mut job) = remaining {
                    if job.attempt < shared.max_retries && retryable(&error) {
                        let sink = job.sink();
                        if !wait_for_retry(job.attempt, &cancel, sink.as_ref()).await {
                            job.finish_cancelled();
                            return Err(Cancelled.into());
                        }
                        job.attempt += 1;
                        pending = Some(job);
                        continue;
                    }
                    job.fail(&shared, error);
                    // Connection/handshake/auth failed permanently; do not keep
                    // hammering the server for remaining files from this worker.
                    return Ok(());
                }
                shared.record_error(error);
                return Ok(());
            }
        }
    }
}

fn run_on_session(
    driver: &mut dyn SessionDriver,
    session_target: &SftpUrl,
    worker_cancel: &CancellationToken,
    mut current: PendingJob,
    shared: &SharedBatch,
) -> Result<SessionStop> {
    loop {
        if worker_cancel.is_cancelled() {
            current.finish_cancelled();
            return Err(Cancelled.into());
        }
        if !same_endpoint(session_target, &current.transfer.target) {
            return Ok(SessionStop::Reconnect(current));
        }
        let sink = current.sink();
        match driver.run_transfer(&current.transfer, worker_cancel, &sink) {
            Ok(Outcome::Completed { bytes, .. }) => {
                sink.finish();
                if let Some(board) = &shared.board {
                    board.file_completed(bytes);
                }
                drop(current);
            }
            Ok(Outcome::AlreadyPresent { .. }) => {
                sink.finish();
                if let Some(board) = &shared.board {
                    board.file_skipped();
                }
                drop(current);
            }
            Ok(Outcome::Cancelled) => {
                current.finish_cancelled();
                return Err(Cancelled.into());
            }
            Err(error) => {
                let error = sanitize_ssh_error(error);
                if worker_cancel.is_cancelled() || error.is::<Cancelled>() {
                    current.finish_cancelled();
                    return Err(Cancelled.into());
                }
                if current.attempt < shared.max_retries && retryable(&error) {
                    return Ok(SessionStop::Retry(current));
                }
                let broken = transport_broken(&error);
                current.fail(shared, error);
                if broken {
                    return Ok(SessionStop::Broken);
                }
            }
        }
        match next_job(shared) {
            Some(next) => current = next,
            None => return Ok(SessionStop::Finished),
        }
    }
}

fn next_job(shared: &SharedBatch) -> Option<PendingJob> {
    loop {
        let (index, file) = shared.pop()?;
        match prepare_job(index, file, shared) {
            Ok(job) => return Some(job),
            Err((relative_path, error)) => {
                if let Some(board) = &shared.board {
                    board.file_failed();
                }
                let label = ui::terminal_safe(&relative_path);
                shared.record_error(error.context(format!("SFTP file: {label}")));
            }
        }
    }
}

fn prepare_job(
    index: usize,
    file: RemoteFile,
    shared: &SharedBatch,
) -> std::result::Result<PendingJob, (String, anyhow::Error)> {
    let target = match SftpUrl::parse(&file.url) {
        Ok(target) => target,
        Err(error) => return Err((file.relative_path, error)),
    };
    let destination = match Destination::beneath(&shared.root, &file.relative_path) {
        Ok(destination) => destination,
        Err(error) => return Err((file.relative_path, error)),
    };
    let lane = match shared.board.as_ref() {
        Some(board) => match board
            .claim(index as u64, &ui::terminal_safe(&file.relative_path))
            .context("SFTP progress board has no free lane")
        {
            Ok(lane) => Some(lane),
            Err(error) => return Err((file.relative_path, error)),
        },
        None => None,
    };
    Ok(PendingJob {
        relative_path: file.relative_path,
        transfer: Transfer {
            target,
            destination,
            expected: Some(FileStamp { size: file.size, modified: file.modified }),
            policy: shared.policy,
        },
        lane,
        attempt: 0,
    })
}

fn same_endpoint(left: &SftpUrl, right: &SftpUrl) -> bool {
    left.host() == right.host()
        && left.port() == right.port()
        && left.username() == right.username()
}

fn transport_broken(error: &anyhow::Error) -> bool {
    if error.downcast_ref::<RemoteRead>().is_some() || error.is::<tokio::time::error::Elapsed>() {
        return true;
    }
    if let Some(ssh) = error.downcast_ref::<ssh2::Error>() {
        return !matches!(ssh.code(), ssh2::ErrorCode::SFTP(1..=5 | 8));
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    fn sample_files(count: usize, host: &str) -> Vec<RemoteFile> {
        (0..count)
            .map(|i| RemoteFile {
                url: format!("sftp://alice@{host}:22/dir/file-{i}.bin"),
                relative_path: format!("file-{i}.bin"),
                size: 10,
                modified: Some(1_700_000_000),
            })
            .collect()
    }

    type MockHandler = Box<
        dyn Fn(usize, &Transfer, &CancellationToken) -> Result<Outcome> + Send + Sync,
    >;

    struct MockDriver<'a> {
        session_id: usize,
        handler: &'a MockHandler,
    }

    impl SessionDriver for MockDriver<'_> {
        fn run_transfer(
            &mut self,
            transfer: &Transfer,
            cancel: &CancellationToken,
            _sink: &Arc<dyn ProgressSink>,
        ) -> Result<Outcome> {
            (self.handler)(self.session_id, transfer, cancel)
        }
    }

    struct SafeMockConnector {
        inner: Arc<MockState>,
    }

    struct MockState {
        connections: AtomicUsize,
        active_blocking: AtomicUsize,
        drained_before_return: AtomicBool,
        handled: Mutex<Vec<(usize, String)>>,
        handler: MockHandler,
    }

    impl SessionConnector for SafeMockConnector {
        fn connect_and_run(
            &self,
            target: SftpUrl,
            cancel: CancellationToken,
            run: SessionTask,
        ) -> Pin<Box<dyn Future<Output = Result<SessionStop>> + Send>> {
            let state = Arc::clone(&self.inner);
            Box::pin(async move {
                let session_id = state.connections.fetch_add(1, Ordering::SeqCst);
                state.active_blocking.fetch_add(1, Ordering::SeqCst);
                struct ActiveGuard(Arc<MockState>);
                impl Drop for ActiveGuard {
                    fn drop(&mut self) {
                        self.0.active_blocking.fetch_sub(1, Ordering::SeqCst);
                    }
                }
                let _guard = ActiveGuard(Arc::clone(&state));
                let worker_cancel = cancel.child_token();
                let state_blocking = Arc::clone(&state);
                let mut blocking = tokio::task::spawn_blocking(move || {
                    let handler: MockHandler = Box::new(move |sid, transfer, c| {
                        state_blocking
                            .handled
                            .lock()
                            .unwrap()
                            .push((sid, transfer.destination.relative.to_string_lossy().into_owned()));
                        (state_blocking.handler)(sid, transfer, c)
                    });
                    let mut driver = MockDriver { session_id, handler: &handler };
                    run(&mut driver, &target, &worker_cancel)
                });
                tokio::select! {
                    biased;
                    result = &mut blocking => result.context("mock panic")?,
                    _ = cancel.cancelled() => {
                        let _ = blocking.await;
                        state.drained_before_return.store(true, Ordering::SeqCst);
                        Err(Cancelled.into())
                    }
                }
            })
        }
    }

    fn batch_cfg(root: &Path, parallel: usize) -> Batch {
        Batch {
            root: root.to_path_buf(),
            parallel,
            allow_private: true,
            policy: ExistingPolicy::Overwrite,
            quiet: true,
        }
    }

    #[tokio::test]
    async fn reuses_bounded_worker_sessions_across_batch() {
        let root = tempfile::tempdir().unwrap();
        let connector = Arc::new(SafeMockConnector {
            inner: Arc::new(MockState {
                connections: AtomicUsize::new(0),
                active_blocking: AtomicUsize::new(0),
                drained_before_return: AtomicBool::new(false),
                handled: Mutex::new(Vec::new()),
                handler: Box::new(|_, transfer, _| {
                    Ok(Outcome::Completed {
                        path: transfer.destination.display_path()?,
                        bytes: 10,
                    })
                }),
            }),
        });
        download_files_with(
            sample_files(20, "example.test"),
            2,
            batch_cfg(root.path(), 3),
            CancellationToken::new(),
            connector.clone(),
        )
        .await
        .unwrap();
        assert!(connector.inner.connections.load(Ordering::SeqCst) <= 3);
        assert!(connector.inner.connections.load(Ordering::SeqCst) >= 1);
        assert_eq!(connector.inner.handled.lock().unwrap().len(), 20);
    }

    #[tokio::test(start_paused = true)]
    async fn reconnects_after_transport_failure_and_keeps_reusing_new_session() {
        let root = tempfile::tempdir().unwrap();
        let failed_once = Arc::new(AtomicBool::new(false));
        let failed_flag = Arc::clone(&failed_once);
        let connector = Arc::new(SafeMockConnector {
            inner: Arc::new(MockState {
                connections: AtomicUsize::new(0),
                active_blocking: AtomicUsize::new(0),
                drained_before_return: AtomicBool::new(false),
                handled: Mutex::new(Vec::new()),
                handler: Box::new(move |_sid, transfer, _| {
                    if transfer.destination.relative == Path::new("file-2.bin")
                        && !failed_flag.swap(true, Ordering::SeqCst)
                    {
                        return Err(RemoteRead(std::io::Error::new(
                            std::io::ErrorKind::ConnectionReset,
                            "reset",
                        ))
                        .into());
                    }
                    Ok(Outcome::Completed {
                        path: transfer.destination.display_path()?,
                        bytes: 10,
                    })
                }),
            }),
        });
        download_files_with(
            sample_files(5, "example.test"),
            1,
            batch_cfg(root.path(), 1),
            CancellationToken::new(),
            connector.clone(),
        )
        .await
        .unwrap();
        // 1 initial connection + 1 reconnect after transport failure.
        assert_eq!(connector.inner.connections.load(Ordering::SeqCst), 2);
        let handled = connector.inner.handled.lock().unwrap();
        assert_eq!(handled.len(), 6);
        assert_eq!(handled[0].0, 0);
        assert_eq!(handled[1].0, 0);
        assert_eq!(handled[2].0, 0); // failed attempt
        assert_eq!(handled[3].0, 1); // retried on new session
        assert_eq!(handled[4].0, 1); // reused new session
        assert_eq!(handled[5].0, 1);
    }

    #[tokio::test]
    async fn endpoint_change_triggers_new_verified_session() {
        let root = tempfile::tempdir().unwrap();
        let mut files = sample_files(1, "host-a.test");
        files.extend(sample_files(1, "host-b.test"));
        files[1].relative_path = String::from("file-b.bin");
        let connector = Arc::new(SafeMockConnector {
            inner: Arc::new(MockState {
                connections: AtomicUsize::new(0),
                active_blocking: AtomicUsize::new(0),
                drained_before_return: AtomicBool::new(false),
                handled: Mutex::new(Vec::new()),
                handler: Box::new(|_, transfer, _| {
                    Ok(Outcome::Completed {
                        path: transfer.destination.display_path()?,
                        bytes: 10,
                    })
                }),
            }),
        });
        download_files_with(
            files,
            0,
            batch_cfg(root.path(), 1),
            CancellationToken::new(),
            connector.clone(),
        )
        .await
        .unwrap();
        assert_eq!(connector.inner.connections.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn cancellation_closes_and_drains_active_workers_before_returning() {
        let root = tempfile::tempdir().unwrap();
        let started = Arc::new(AtomicUsize::new(0));
        let started_ref = Arc::clone(&started);
        let connector = Arc::new(SafeMockConnector {
            inner: Arc::new(MockState {
                connections: AtomicUsize::new(0),
                active_blocking: AtomicUsize::new(0),
                drained_before_return: AtomicBool::new(false),
                handled: Mutex::new(Vec::new()),
                handler: Box::new(move |_, _, cancel| {
                    started_ref.fetch_add(1, Ordering::SeqCst);
                    while !cancel.is_cancelled() {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    // Simulate slight teardown work before blocking task exits.
                    std::thread::sleep(Duration::from_millis(20));
                    Err(Cancelled.into())
                }),
            }),
        });
        let cancel = CancellationToken::new();
        let cancel_trigger = cancel.clone();
        let handle = tokio::spawn(download_files_with(
            sample_files(6, "example.test"),
            0,
            batch_cfg(root.path(), 2),
            cancel,
            connector.clone(),
        ));
        while started.load(Ordering::SeqCst) < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cancel_trigger.cancel();
        let result = handle.await.unwrap();
        assert!(result.is_err());
        assert_eq!(connector.inner.active_blocking.load(Ordering::SeqCst), 0);
        assert!(connector.inner.drained_before_return.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn non_retryable_file_error_reuses_session_and_processes_remaining_files() {
        let root = tempfile::tempdir().unwrap();
        let connector = Arc::new(SafeMockConnector {
            inner: Arc::new(MockState {
                connections: AtomicUsize::new(0),
                active_blocking: AtomicUsize::new(0),
                drained_before_return: AtomicBool::new(false),
                handled: Mutex::new(Vec::new()),
                handler: Box::new(|_, transfer, _| {
                    if transfer.destination.relative == Path::new("file-1.bin") {
                        return Err(ssh2::Error::from_errno(ssh2::ErrorCode::SFTP(3)).into());
                    }
                    Ok(Outcome::Completed {
                        path: transfer.destination.display_path()?,
                        bytes: 10,
                    })
                }),
            }),
        });
        let err = download_files_with(
            sample_files(4, "example.test"),
            2,
            batch_cfg(root.path(), 1),
            CancellationToken::new(),
            connector.clone(),
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("file-1.bin"));
        assert_eq!(connector.inner.connections.load(Ordering::SeqCst), 1);
        assert_eq!(connector.inner.handled.lock().unwrap().len(), 4);
    }

    struct FailingConnect {
        attempts: AtomicUsize,
    }

    impl SessionConnector for FailingConnect {
        fn connect_and_run(
            &self,
            _target: SftpUrl,
            _cancel: CancellationToken,
            _run: SessionTask,
        ) -> Pin<Box<dyn Future<Output = Result<SessionStop>> + Send>> {
            self.attempts.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {
                Err(anyhow::anyhow!("SSH host key mismatch"))
            })
        }
    }

    #[tokio::test]
    async fn fatal_connect_error_does_not_hammer_remaining_files() {
        let root = tempfile::tempdir().unwrap();
        let connector = Arc::new(FailingConnect { attempts: AtomicUsize::new(0) });
        let err = download_files_with(
            sample_files(10, "example.test"),
            2,
            batch_cfg(root.path(), 1),
            CancellationToken::new(),
            connector.clone(),
        )
        .await
        .unwrap_err();
        assert!(format!("{err:#}").contains("host key mismatch"));
        assert_eq!(connector.attempts.load(Ordering::SeqCst), 1);
    }
}
