//! File-transfer helpers over dedicated BRN connections.
//!
//! These helpers use the routing messages understood by the supplied
//! BRN file-server example.
//!
//! They do not send file contents through typed JSON method calls.
//! Failed exchanges are not automatically replayed.
//!
//! Upload completion and publication are separate operations.

use std::fs::File;
use std::io;
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant};

use brn::{
    FileUpload, FileUploadConnection, FileUploadRotation, FileUploadSource, FileUploadStatus,
    ReadyClient,
};

pub use brn::file_download::DownloadInfo;

const UPLOAD_ROUTE: &[u8] = b"EXAMPLE-UPLOAD-1";
const PUBLISH_PREFIX: &[u8] = b"EXAMPLE-PUBLISH-1";

/// Client-side transfer policy.
///
/// `operation_budget` applies separately to each transfer exchange.
/// It is not a deadline for the complete file transfer.
///
/// `verification_timeout` bounds how long this helper waits for
/// server verification after all chunks have been acknowledged.
/// It cannot interrupt a blocked operation.
#[derive(Debug, Clone, Copy)]
pub struct FileTransferOptions {
    pub max_file_size: u64,
    pub operation_budget: Duration,
    pub verification_timeout: Duration,
    pub verification_poll_interval: Duration,
    pub rotation: FileUploadRotation,
}

impl Default for FileTransferOptions {
    fn default() -> Self {
        Self {
            max_file_size: 10_000_000_000,
            operation_budget: Duration::from_secs(10),
            verification_timeout: Duration::from_secs(5 * 60),
            verification_poll_interval: Duration::from_millis(200),
            rotation: FileUploadRotation::default(),
        }
    }
}

impl FileTransferOptions {
    fn validate(&self) -> io::Result<()> {
        if self.operation_budget.is_zero()
            || self.verification_timeout.is_zero()
            || self.verification_poll_interval.is_zero()
        {
            return Err(invalid_input(
                "file-transfer budgets and polling interval must be nonzero",
            ));
        }

        if self.rotation.max_exchanges == 0 {
            return Err(invalid_input(
                "upload rotation exchange limit must be nonzero",
            ));
        }

        self.operation_budget
            .checked_add(self.rotation.lifetime_margin)
            .ok_or_else(|| invalid_input("upload lifetime requirement overflow"))?;

        Ok(())
    }
}

/// Uploads and verifies a local regular file.
///
/// Same behaviour as [`upload_file_with_progress`] without progress reporting.
pub fn upload_file<C>(
    connect: C,
    path: impl AsRef<Path>,
    options: FileTransferOptions,
) -> io::Result<FileUpload>
where
    C: FnMut() -> io::Result<ReadyClient>,
{
    upload_file_with_progress(connect, path, options, |_, _| {})
}

/// Uploads and verifies a local regular file, reporting progress.
///
/// `progress(confirmed, total)` is called with `confirmed = 0` once before
/// the first chunk, then after every chunk the server has acknowledged, so
/// `confirmed` only counts bytes the server has confirmed. It runs on the
/// calling thread between exchanges; keep it quick, because time spent in it
/// is not part of any exchange budget.
///
/// The connector must return a newly connected, authenticated
/// ReadyClient with fresh application keys, without sending a route.
/// A separate upload-routing handshake is performed on every
/// connection created for this upload.
///
/// The source must remain unchanged throughout hashing and uploading.
/// Returns only after the server reports Complete. This does not
/// publish the file or register it for downloading.
///
/// Failed exchanges are not retried. This convenience function does
/// not return a checkpoint on error; applications requiring resumption
/// should use FileUploadSource and FileUploadConnection directly.
pub fn upload_file_with_progress<C, P>(
    mut connect: C,
    path: impl AsRef<Path>,
    options: FileTransferOptions,
    mut progress: P,
) -> io::Result<FileUpload>
where
    C: FnMut() -> io::Result<ReadyClient>,
    P: FnMut(u64, u64),
{
    options.validate()?;

    let mut source = FileUploadSource::open(path, options.max_file_size)?;
    let budget = options.operation_budget;
    let total = source.size();

    let mut connection = FileUploadConnection::new(
        || {
            let mut ready = connect()?;

            let response = ready.request(UPLOAD_ROUTE, budget)?;

            if response.as_slice() != b"OK" {
                ready.close();

                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "upload route rejected",
                ));
            }

            Ok(ready)
        },
        options.rotation,
    )?;

    let upload = connection.begin(&source, budget)?;
    let mut confirmed_offset = 0;

    progress(0, total);

    while confirmed_offset < total {
        confirmed_offset = connection.send_next(&mut source, &upload, confirmed_offset, budget)?;
        progress(confirmed_offset, total);
    }

    let started = Instant::now();

    let mut status = connection.finish(&upload, verification_budget(started, &options)?)?;

    loop {
        // Do not return success after the verification-wait budget.
        verification_budget(started, &options)?;

        match status {
            FileUploadStatus::Complete => {
                connection.close();
                return Ok(upload);
            }

            FileUploadStatus::Verifying => {
                let remaining = verification_remaining(started, &options)?;

                thread::sleep(options.verification_poll_interval.min(remaining));

                status = connection.status(&upload, verification_budget(started, &options)?)?;
            }

            FileUploadStatus::Receiving { .. } => {
                connection.close();

                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "server returned Receiving after upload Finish",
                ));
            }
        }
    }
}

/// Publishes a completed upload using the supplied example server.
///
/// `original_name` is display/publication metadata, not a server path.
/// This helper intentionally matches that server's filename policy.
///
/// Publication is not automatically retried. If the response is lost,
/// publication or download registration may already have occurred.
///
/// Returns the download ID used by that example server.
pub fn publish_file<C>(
    mut connect: C,
    upload: &FileUpload,
    original_name: &str,
    budget: Duration,
) -> io::Result<[u8; 16]>
where
    C: FnMut() -> io::Result<ReadyClient>,
{
    if budget.is_zero() {
        return Err(invalid_input("publication budget must be nonzero"));
    }

    if !valid_publication_name(original_name) {
        return Err(invalid_input("invalid publication filename"));
    }

    let id = upload.upload_id();

    let mut request = Vec::with_capacity(PUBLISH_PREFIX.len() + id.len() + original_name.len());

    request.extend_from_slice(PUBLISH_PREFIX);
    request.extend_from_slice(&id);
    request.extend_from_slice(original_name.as_bytes());

    let mut connection = connect()?;
    let result = connection.request(&request, budget);

    connection.close();

    let response = result?;

    if response.as_slice() != b"OK" {
        return Err(io::Error::other(
            "publication or download registration failed",
        ));
    }

    Ok(id)
}

/// Downloads into an empty caller-provided regular file.
///
/// The connector must return a fresh authenticated ReadyClient,
/// without an upload-routing handshake.
///
/// The underlying BRN helper verifies size and SHA-256 and supports
/// connection rotation. Failed exchanges are not automatically retried.
///
/// On error, output may contain unverified partial data. The caller
/// decides whether to retain or remove it.
///
/// Remote filename metadata is never used as a local output path.
pub fn download_file<C>(
    connect: C,
    file_id: [u8; 16],
    output: &mut File,
    max_file_size: u64,
    budget: Duration,
) -> io::Result<DownloadInfo>
where
    C: FnMut() -> io::Result<ReadyClient>,
{
    brn::file_download::download_to(connect, file_id, output, max_file_size, budget)
}

/// Same as `download_file`, reporting `progress(done, total)` per chunk.
pub fn download_file_with_progress<C, P>(
    connect: C,
    file_id: [u8; 16],
    output: &mut File,
    max_file_size: u64,
    budget: Duration,
    progress: P,
) -> io::Result<DownloadInfo>
where
    C: FnMut() -> io::Result<ReadyClient>,
    P: FnMut(u64, u64),
{
    brn::file_download::download_to_with_progress(
        connect, file_id, output, max_file_size, budget, progress,
    )
}

/// Downloads over several simultaneous connections (1 to 16) and verifies
/// size and SHA-256. The connector must be callable from several threads.
pub fn download_file_parallel<C, P>(
    connect: C,
    file_id: [u8; 16],
    output: &File,
    max_file_size: u64,
    budget: Duration,
    streams: usize,
    progress: P,
) -> io::Result<DownloadInfo>
where
    C: Fn() -> io::Result<ReadyClient> + Sync,
    P: Fn(u64, u64) + Sync,
{
    brn::file_download::download_parallel(
        connect, file_id, output, max_file_size, budget, streams, progress,
    )
}

fn verification_remaining(started: Instant, options: &FileTransferOptions) -> io::Result<Duration> {
    options
        .verification_timeout
        .checked_sub(started.elapsed())
        .filter(|remaining| !remaining.is_zero())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                "upload verification wait expired; server state is uncertain",
            )
        })
}

fn verification_budget(started: Instant, options: &FileTransferOptions) -> io::Result<Duration> {
    Ok(options
        .operation_budget
        .min(verification_remaining(started, options)?))
}

fn valid_publication_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && !name.starts_with('.')
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

fn invalid_input(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_default_options() {
        assert!(FileTransferOptions::default().validate().is_ok());
    }

    #[test]
    fn rejects_zero_operation_budget() {
        let options = FileTransferOptions {
            operation_budget: Duration::ZERO,
            ..FileTransferOptions::default()
        };

        assert!(options.validate().is_err());
    }

    #[test]
    fn rejects_zero_verification_timeout() {
        let options = FileTransferOptions {
            verification_timeout: Duration::ZERO,
            ..FileTransferOptions::default()
        };

        assert!(options.validate().is_err());
    }

    #[test]
    fn rejects_zero_poll_interval() {
        let options = FileTransferOptions {
            verification_poll_interval: Duration::ZERO,
            ..FileTransferOptions::default()
        };

        assert!(options.validate().is_err());
    }

    #[test]
    fn rejects_zero_rotation_limit() {
        let options = FileTransferOptions {
            rotation: FileUploadRotation {
                max_exchanges: 0,
                lifetime_margin: Duration::ZERO,
            },
            ..FileTransferOptions::default()
        };

        assert!(options.validate().is_err());
    }

    #[test]
    fn publication_names_match_example_policy() {
        for name in ["video.mp4", "file.bin", "my-video_01.mp4"] {
            assert!(valid_publication_name(name));
        }

        for name in [
            "",
            ".hidden",
            "../video.mp4",
            "folder/video.mp4",
            r"folder\video.mp4",
            "video name.mp4",
            "name:stream",
        ] {
            assert!(!valid_publication_name(name));
        }

        assert!(!valid_publication_name(&"a".repeat(129)));
    }

    #[test]
    fn exhausted_verification_wait_is_rejected() {
        let options = FileTransferOptions {
            verification_timeout: Duration::ZERO,
            ..FileTransferOptions::default()
        };

        let error = verification_remaining(Instant::now(), &options).unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    }
}
