//! Blocking libssh2 operations never run on Tokio's executor threads.

use anyhow::{Context, Result, ensure};
use ssh2::{CheckResult, KnownHosts, Session, Sftp};
use std::net::{Shutdown, TcpStream};
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use super::{SftpUrl, options::Authentication};

const TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Debug)]
pub(crate) struct Cancelled;

impl std::fmt::Display for Cancelled {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SFTP operation cancelled")
    }
}

impl std::error::Error for Cancelled {}

pub(crate) fn check_cancel(cancel: &CancellationToken) -> Result<()> {
    if cancel.is_cancelled() { Err(Cancelled.into()) } else { Ok(()) }
}

struct Interrupt {
    socket: TcpStream,
    cancel: CancellationToken,
}

impl Drop for Interrupt {
    fn drop(&mut self) {
        self.cancel.cancel();
        let _ = self.socket.shutdown(Shutdown::Both);
    }
}

pub(crate) async fn with_session<T, F>(
    target: SftpUrl,
    authentication: Arc<Authentication>,
    allow_private: bool,
    cancel: CancellationToken,
    operation: F,
) -> Result<T>
where
    T: Send + 'static,
    F: FnOnce(&Session, &Sftp, &SftpUrl, &CancellationToken) -> Result<T> + Send + 'static,
{
    let guard = crate::net::ScopeGuard::new(allow_private);
    let addresses = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err(Cancelled.into()),
        result = tokio::time::timeout(TIMEOUT, guard.resolve(target.address_url())) =>
            result.context("SFTP DNS lookup timed out")??,
    };
    // Dial only vetted addresses: a second DNS lookup would permit rebinding.
    let tcp = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err(Cancelled.into()),
        result = tokio::time::timeout(TIMEOUT, tokio::net::TcpStream::connect(addresses.as_slice())) =>
            result.context("SFTP connection timed out")?.context("Cannot connect to SFTP server")?,
    };
    let tcp = tcp.into_std().context("Cannot configure SSH socket")?;
    tcp.set_nonblocking(false)?;
    let worker_cancel = cancel.child_token();
    let interrupt = Interrupt { socket: tcp.try_clone()?, cancel: worker_cancel.clone() };
    let mut worker = tokio::task::spawn_blocking(move || {
        check_cancel(&worker_cancel)?;
        let trusted = super::hostkeys::read(&authentication.known_hosts)?;
        let mut session = Session::new().context("Cannot initialise SSH")?;
        session.set_timeout(15_000);
        session.set_tcp_stream(tcp);
        // Negotiate only types we can verify. Otherwise libssh2 may present an RSA
        // key for a host enrolled by ed25519, and the comparison below reports
        // MISMATCH for a server that never changed its keys.
        if let Some(preference) = super::hostkeys::algorithms(&trusted, target.host(), target.port()) {
            session.method_pref(ssh2::MethodType::HostKey, &preference)
                .context("Cannot restrict SSH host-key algorithms to the enrolled types")?;
        }
        session.handshake().context("SSH handshake failed")?;
        let mut hosts = session.known_hosts().context("Cannot initialise host-key verification")?;
        super::hostkeys::load(&mut hosts, &trusted)?;
        let (key, kind) = session.host_key().context("SSH server supplied no host key")?;
        verify_host(&hosts, &target, key, kind)?;
        // Verification MUST precede every authentication attempt.
        check_cancel(&worker_cancel)?;
        authenticate(&session, &target, &authentication, &worker_cancel)?;
        let sftp = session.sftp().context("Server does not provide an SFTP subsystem")?;
        check_cancel(&worker_cancel)?;
        operation(&session, &sftp, &target, &worker_cancel)
    });
    let result = tokio::select! {
        biased;
        result = &mut worker => result.context("SFTP worker panicked")?,
        _ = cancel.cancelled() => {
            let _ = interrupt.socket.shutdown(Shutdown::Both);
            // Aborting a JoinHandle cannot stop spawn_blocking. Drain it so a
            // skipped queue item cannot write behind its replacement.
            let _ = worker.await;
            Err(Cancelled.into())
        }
    };
    drop(interrupt);
    result.map_err(sanitize_ssh_error)
}

pub(crate) fn sanitize_ssh_error(error: anyhow::Error) -> anyhow::Error {
    let Some(ssh) = error.downcast_ref::<ssh2::Error>() else {
        return error;
    };
    // Preserve the typed code, not an untrusted server-supplied error
    // message that could contain terminal escapes or echoed secrets.
    let sanitized = anyhow::Error::new(ssh2::Error::from_errno(ssh.code()))
        .context("SSH/SFTP operation failed");
    match error.downcast_ref::<super::transfer::CheckpointFailure>() {
        Some(checkpoint) => sanitized.context(checkpoint.clone()),
        None => sanitized,
    }
}

pub(crate) fn verify_host(hosts: &KnownHosts, target: &SftpUrl, key: &[u8], kind: ssh2::HostKeyType) -> Result<()> {
    match hosts.check_port(target.host(), target.port(), key) {
        CheckResult::Match => Ok(()),
        CheckResult::Mismatch => anyhow::bail!(
            "SSH host key mismatch: the server offered a {} key that does not match the entry enrolled for {}:{}. \
             If you have not enrolled every key type for this host, enrol the offered one; otherwise treat this as an attack",
            describe(kind), target.host(), target.port()
        ),
        CheckResult::NotFound => anyhow::bail!(
            "SSH host key is not trusted; verify its fingerprint independently and enrol it in known_hosts"
        ),
        CheckResult::Failure => anyhow::bail!("SSH host-key verification failed"),
    }
}

fn describe(kind: ssh2::HostKeyType) -> &'static str {
    match kind {
        ssh2::HostKeyType::Ed25519 => "ssh-ed25519",
        ssh2::HostKeyType::Ecdsa256 => "ecdsa-sha2-nistp256",
        ssh2::HostKeyType::Ecdsa384 => "ecdsa-sha2-nistp384",
        ssh2::HostKeyType::Ecdsa521 => "ecdsa-sha2-nistp521",
        ssh2::HostKeyType::Rsa => "ssh-rsa",
        ssh2::HostKeyType::Dss => "ssh-dss",
        ssh2::HostKeyType::Unknown => "unknown",
    }
}

fn authenticate(
    session: &Session,
    target: &SftpUrl,
    auth: &Authentication,
    cancel: &CancellationToken,
) -> Result<()> {
    if let Some(identity) = &auth.identity {
        session.userauth_pubkey_file(target.username(), None, identity, auth.passphrase.as_deref())
            .context("SSH identity authentication failed")?;
    } else if let Some(password) = &auth.password {
        session.userauth_password(target.username(), password)
            .context("SSH password authentication failed")?;
    } else {
        let mut agent = session.agent().context("Cannot initialise SSH agent")?;
        agent.connect().context(
            "Cannot connect to SSH agent; set RDM_SFTP_IDENTITY_FILE or RDM_SFTP_PASSWORD",
        )?;
        agent.list_identities().context("Cannot list SSH agent identities")?;
        for identity in agent.identities()?.iter().take(16) {
            check_cancel(cancel)?;
            if agent.userauth(target.username(), identity).is_ok() && session.authenticated() {
                return Ok(());
            }
        }
    }
    ensure!(session.authenticated(), "SSH authentication failed (at most 16 agent identities are tried)");
    Ok(())
}
