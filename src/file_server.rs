use std::fs;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use brn::file_download::{DownloadCatalog, hash_file, is_download_request};
use brn::{ClientIdentity, FileTransferLimits, FileTransferService, ReadyServer};

const FILE_OPERATION_BUDGET: Duration = Duration::from_secs(10);
const IDLE_UPLOAD_TIMEOUT: Duration = Duration::from_secs(30 * 60);

const UPLOAD_ROUTE: &[u8] = b"EXAMPLE-UPLOAD-1";
const PUBLISH_PREFIX: &[u8] = b"EXAMPLE-PUBLISH-1";

/// Application policy (not BRN protocol limits).
const MAX_FILE_SIZE: u64 = 50_000_000_000;
const MAX_RESERVED_BYTES: u64 = 100_000_000_000;
const MAX_UPLOADS: usize = 64;
const MAX_UPLOADS_PER_OWNER: usize = 4;
const MAX_DOWNLOAD_ENTRIES: usize = 4096;
const MAX_DOWNLOAD_BYTES: u64 = 100_000_000_000;

static NEXT_STAGING_FILE: AtomicU64 = AtomicU64::new(0);

type Authorization = dyn Fn(&ClientIdentity) -> bool + Send + Sync + 'static;

/// File service state shared by all connection threads.
///
/// The lock is only ever held for local, non-network steps (one catalog
/// lookup/read, one upload request), never while waiting on a socket.
pub(crate) type SharedFileServer = Arc<Mutex<FileServer>>;

fn locked(files: &Mutex<FileServer>) -> MutexGuard<'_, FileServer> {
    files.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

pub(crate) struct FileServer {
    service: FileTransferService,
    downloads: DownloadCatalog,
    published_directory: PathBuf,
    authorize: Arc<Authorization>,
}

impl FileServer {
    pub(crate) fn create<F>(directory: &Path, authorize: F) -> io::Result<Self>
    where
        F: Fn(&ClientIdentity) -> bool + Send + Sync + 'static,
    {
        // Initial application policy, matching the supplied example
        // but sized for large files. These are not BRN protocol limits.
        let limits = FileTransferLimits {
            max_file_size: MAX_FILE_SIZE,
            max_reserved_bytes: MAX_RESERVED_BYTES,
            max_uploads: MAX_UPLOADS,
            max_uploads_per_owner: MAX_UPLOADS_PER_OWNER,
        };

        let mut downloads = DownloadCatalog::new(MAX_DOWNLOAD_ENTRIES, MAX_DOWNLOAD_BYTES)?;
        let service = FileTransferService::create(directory, limits)?;
        let published_directory = publication_directory(directory);

        match create_private_directory(&published_directory) {
            Ok(()) => {}
            Err(error)
                if error.kind() == io::ErrorKind::AlreadyExists && published_directory.is_dir() => {
            }
            Err(error) => return Err(error),
        }

        // Published files survive restarts; registrations do not, so
        // rebuild them from the restart records written at publication.
        restore_registrations(&mut downloads, &published_directory);

        Ok(Self {
            service,
            downloads,
            published_directory,
            authorize: Arc::new(authorize),
        })
    }

    /// Serves one file connection without holding the shared lock while
    /// waiting on the network, so transfers run concurrently.
    pub(crate) fn serve_shared(
        files: &Mutex<FileServer>,
        mut connection: ReadyServer,
        first_request: Vec<u8>,
    ) -> io::Result<()> {
        let owner = connection.identity().clone();
        let authorize = Arc::clone(&locked(files).authorize);

        if !authorize(&owner) {
            connection.close();

            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "file access is not authorized",
            ));
        }

        if is_download_request(&first_request) {
            let result = (|| -> io::Result<()> {
                let mut request = first_request;

                loop {
                    let response = {
                        let mut guard = locked(files);

                        guard
                            .downloads
                            .respond(&owner, &request, |identity| authorize(identity))
                    };

                    let response = match response {
                        Ok(response) => response,
                        Err(error) => {
                            connection.respond(b"E", FILE_OPERATION_BUDGET)?;

                            return Err(error);
                        }
                    };

                    connection.respond(&response, FILE_OPERATION_BUDGET)?;

                    request = connection.receive_request(FILE_OPERATION_BUDGET)?;
                }
            })();

            connection.close();

            return result;
        }

        if first_request.as_slice() == UPLOAD_ROUTE {
            let result = (|| -> io::Result<()> {
                connection.respond(b"OK", FILE_OPERATION_BUDGET)?;

                loop {
                    let started = Instant::now();
                    let request = connection.receive_request(FILE_OPERATION_BUDGET)?;

                    if !authorize(&owner) {
                        return Err(io::Error::new(
                            io::ErrorKind::PermissionDenied,
                            "file-transfer operation is not authorized",
                        ));
                    }

                    let response = {
                        let mut guard = locked(files);

                        guard.service.handle_request(&owner, &request)?
                    };

                    let remaining = FILE_OPERATION_BUDGET
                        .checked_sub(started.elapsed())
                        .filter(|remaining| !remaining.is_zero())
                        .ok_or_else(|| {
                            io::Error::new(
                                io::ErrorKind::TimedOut,
                                "file-transfer operation budget expired",
                            )
                        })?;

                    connection.respond(&response, remaining)?;
                }
            })();

            connection.close();

            return result;
        }

        if first_request.starts_with(PUBLISH_PREFIX) {
            // Copying and hashing happen WITHOUT the shared lock.
            let result = publish_shared(files, &owner, &first_request, &*authorize);

            let response: &[u8] = if result.is_ok() { b"OK" } else { b"ERROR" };

            let response_result = connection.respond(response, FILE_OPERATION_BUDGET);

            connection.close();

            response_result?;

            return result.map(|_| ());
        }

        let response_result = connection.respond(b"ERROR", FILE_OPERATION_BUDGET);

        connection.close();

        response_result?;

        Err(invalid_input("unknown file connection route"))
    }

    pub(crate) fn maintenance(&mut self) -> io::Result<()> {
        self.service.poll_verifications();

        self.service
            .cleanup_idle(IDLE_UPLOAD_TIMEOUT, 8)
            .map(|_| ())
    }
}

fn invalid_input(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.into())
}

fn valid_filename(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && !name.starts_with('.')
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

fn create_private_directory(path: &Path) -> io::Result<()> {
    let mut builder = fs::DirBuilder::new();

    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;

        builder.mode(0o700);
    }

    builder.create(path)
}

fn publication_directory(upload_directory: &Path) -> PathBuf {
    let mut value = upload_directory.as_os_str().to_os_string();

    value.push(".published");

    PathBuf::from(value)
}

// ---- restart records -------------------------------------------------
//
// Download registrations are in memory only. For every published file
// `<name>` a record `.<name>.meta` (owner and upload ID) is written next
// to it, so registrations can be rebuilt after a restart. Publication
// names cannot start with '.', so records never collide with files.

fn meta_path(directory: &Path, name: &str) -> PathBuf {
    directory.join(format!(".{name}.meta"))
}

fn to_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn from_hex<const N: usize>(text: &str) -> Option<[u8; N]> {
    let text = text.trim();

    if text.len() != N * 2 || !text.is_ascii() {
        return None;
    }

    let mut bytes = [0_u8; N];

    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[index * 2..index * 2 + 2], 16).ok()?;
    }

    Some(bytes)
}

/// Record format (one value per line): owner, upload ID, size, SHA-256.
fn write_meta(
    directory: &Path,
    name: &str,
    owner: &ClientIdentity,
    id: &[u8; 16],
    size: u64,
    sha256: &[u8; 32],
) -> io::Result<()> {
    let path = meta_path(directory, name);
    let temporary = directory.join(format!(".{name}.meta.tmp"));

    fs::write(
        &temporary,
        format!(
            "{}\n{}\n{}\n{}\n",
            owner.as_str(),
            to_hex(id),
            size,
            to_hex(sha256),
        ),
    )?;
    fs::rename(&temporary, &path)
}

/// Re-registers published files after a restart using their records.
///
/// Records with a size and SHA-256 are restored without re-reading the
/// file, so restart time does not grow with stored bytes. Older records
/// (owner and ID only) fall back to hashing. Entries that cannot be
/// restored are skipped with a warning.
fn restore_registrations(downloads: &mut DownloadCatalog, directory: &Path) {
    let Ok(entries) = fs::read_dir(directory) else {
        return;
    };

    for entry in entries.flatten() {
        let file_name = entry.file_name();

        let Some(file_name) = file_name.to_str() else {
            continue;
        };

        let Some(name) = file_name
            .strip_prefix('.')
            .and_then(|rest| rest.strip_suffix(".meta"))
        else {
            continue;
        };

        if !valid_filename(name) {
            continue;
        }

        let Ok(text) = fs::read_to_string(entry.path()) else {
            continue;
        };

        let mut lines = text.lines();

        let (Some(owner), Some(id_text)) = (lines.next(), lines.next()) else {
            continue;
        };

        let Some(id) = from_hex::<16>(id_text) else {
            continue;
        };

        let Ok(owner) = ClientIdentity::new(owner) else {
            continue;
        };

        let Ok(mut file) = fs::File::open(directory.join(name)) else {
            continue;
        };

        let recorded = match (lines.next(), lines.next()) {
            (Some(size), Some(hash)) => size
                .trim()
                .parse::<u64>()
                .ok()
                .zip(from_hex::<32>(hash)),
            _ => None,
        };

        let result = match recorded {
            Some((size, sha256)) => downloads
                .register_hashed(owner, id, name, file, size, sha256)
                .map(|_| ()),
            None => {
                let _ = &mut file;
                downloads.register(owner, id, name, file).map(|_| ())
            }
        };

        if let Err(error) = result {
            log::warn!(
                target: "brn_sdk::files",
                "could not restore download registration for {}: {}",
                name,
                error,
            );
        }
    }
}

fn publish_copy(source: &mut fs::File, directory: &Path, name: &str) -> io::Result<PathBuf> {
    if !valid_filename(name) {
        return Err(invalid_input("invalid publication filename"));
    }

    // Both directories and their parents must remain protected.
    // The completed source must not be modified during this copy.
    let source_metadata = source.metadata()?;

    if !source_metadata.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "completed source is not a regular file",
        ));
    }

    let expected_size = source_metadata.len();
    let number = NEXT_STAGING_FILE.fetch_add(1, Ordering::Relaxed);

    let staging = directory.join(format!(".publish-{}-{number}.part", std::process::id(),));

    let destination = directory.join(name);

    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);

    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;

        options.mode(0o600);
    }

    // If creation fails, do not remove a pre-existing staging path.
    let mut output = options.open(&staging).map_err(|error| {
        io::Error::new(
            error.kind(),
            format!(
                "creating publication staging file {}: {error}",
                staging.display(),
            ),
        )
    })?;

    let copy_result = (|| -> io::Result<()> {
        let mut copied = 0_u64;
        let mut buffer = [0_u8; 64 * 1024];

        loop {
            let count = match source.read(&mut buffer) {
                Ok(count) => count,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {
                    continue;
                }
                Err(error) => return Err(error),
            };

            if count == 0 {
                break;
            }

            copied = copied
                .checked_add(count as u64)
                .filter(|size| *size <= expected_size)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "completed source grew during publication",
                    )
                })?;

            output.write_all(&buffer[..count])?;
        }

        if copied != expected_size || source.metadata()?.len() != expected_size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "completed source changed during publication",
            ));
        }

        output.sync_all()
    })();

    drop(output);

    if let Err(error) = copy_result {
        if let Err(cleanup_error) = fs::remove_file(&staging) {
            log::warn!(
                target: "brn_sdk::files",
                "could not clean failed publication staging file {}: {}",
                staging.display(),
                cleanup_error,
            );
        }

        return Err(error);
    }

    // Publish the finished copy without replacing an existing name.
    // Staging and destination are on the same filesystem.
    //
    // No directory synchronization is performed here. This does not
    // promise crash-durable publication metadata.
    let publish_result = fs::hard_link(&staging, &destination).map_err(|error| {
        io::Error::new(
            error.kind(),
            format!(
                "publishing {} -> {}: {error}",
                staging.display(),
                destination.display(),
            ),
        )
    });

    if let Err(error) = fs::remove_file(&staging) {
        log::warn!(
            target: "brn_sdk::files",
            "could not remove publication staging file {}: {}",
            staging.display(),
            error,
        );
    }

    publish_result?;

    Ok(destination)
}

fn parse_publish(request: &[u8]) -> io::Result<([u8; 16], &str)> {
    let body = request
        .strip_prefix(PUBLISH_PREFIX)
        .ok_or_else(|| invalid_input("invalid publication request"))?;

    // Sixteen ID bytes, followed by 1..=128 filename bytes.
    if !(17..=144).contains(&body.len()) {
        return Err(invalid_input("invalid publication request length"));
    }

    let mut upload_id = [0_u8; 16];
    upload_id.copy_from_slice(&body[..16]);

    let name =
        std::str::from_utf8(&body[16..]).map_err(|_| invalid_input("filename must be UTF-8"))?;

    if !valid_filename(name) {
        return Err(invalid_input("unsupported publication filename"));
    }

    Ok((upload_id, name))
}

fn discard_published(path: &Path) {
    if let Err(error) = fs::remove_file(path) {
        log::warn!(
            target: "brn_sdk::files",
            "could not remove unregistered published file {}: {}",
            path.display(),
            error,
        );
    }
}

/// Publishes a completed upload.
///
/// The shared lock is held only for short, bounded steps (capacity check,
/// registration). The copy and the SHA-256 pass over a possibly huge file
/// run unlocked, so other uploads and downloads on this node keep flowing.
fn publish_shared(
    files: &Mutex<FileServer>,
    owner: &ClientIdentity,
    request: &[u8],
    authorized: &dyn Fn(&ClientIdentity) -> bool,
) -> io::Result<PathBuf> {
    let (upload_id, name) = parse_publish(request)?;

    // 1) Short lock: open the completed upload and fail fast if full.
    let (mut source, directory) = {
        let mut guard = locked(files);
        let FileServer {
            service,
            downloads,
            published_directory,
            ..
        } = &mut *guard;

        let source = service.open_completed(owner, upload_id, |identity| authorized(identity))?;

        downloads.check_capacity(source.metadata()?.len())?;

        (source, published_directory.clone())
    };

    // 2) No lock: copy into the published directory.
    let published_path = publish_copy(&mut source, &directory, name)?;

    drop(source);

    // 3) No lock: open the published copy and hash it once.
    let prepared = (|| -> io::Result<(fs::File, u64, [u8; 32])> {
        let mut file = fs::File::open(&published_path).map_err(|error| {
            io::Error::new(
                error.kind(),
                format!(
                    "opening published file {}: {error}",
                    published_path.display(),
                ),
            )
        })?;

        let (size, sha256) = hash_file(&mut file)?;

        Ok((file, size, sha256))
    })();

    let (file, size, sha256) = match prepared {
        Ok(values) => values,
        Err(error) => {
            discard_published(&published_path);

            return Err(error);
        }
    };

    // 4) Short lock: register (no hashing), write the restart record,
    // and release the private upload.
    let mut guard = locked(files);
    let FileServer {
        service,
        downloads,
        published_directory,
        ..
    } = &mut *guard;

    if let Err(error) = downloads.register_hashed(owner.clone(), upload_id, name, file, size, sha256)
    {
        log::warn!(
            target: "brn_sdk::files",
            "published file exists at {}, but download registration \
             failed; private upload retained: {}",
            published_path.display(),
            error,
        );

        // Publishing never replaces a name, so this copy is ours to remove;
        // the retained private upload still allows a later retry.
        discard_published(&published_path);

        return Err(error);
    }

    if let Err(error) = write_meta(published_directory, name, owner, &upload_id, size, &sha256) {
        log::warn!(
            target: "brn_sdk::files",
            "published {} but could not write its restart record: {}",
            name,
            error,
        );
    }

    if let Err(error) = service.discard_completed(owner, upload_id, |identity| authorized(identity))
    {
        log::warn!(
            target: "brn_sdk::files",
            "download registered for {}, but private-upload cleanup \
             failed; cleanup needs retry: {}",
            published_path.display(),
            error,
        );
    }

    Ok(published_path)
}

#[cfg(test)]
mod tests {
    use super::{from_hex, publication_directory, to_hex, valid_filename};
    use std::path::{Path, PathBuf};

    #[test]
    fn accepts_publication_filenames() {
        for name in ["james.mp4", "file.bin", "my-video_01.mp4"] {
            assert!(valid_filename(name));
        }
    }

    #[test]
    fn rejects_paths_and_unsupported_names() {
        for name in [
            "",
            ".",
            "..",
            ".hidden",
            "../james.mp4",
            "folder/james.mp4",
            r"folder\james.mp4",
            "james video.mp4",
            "name:stream",
        ] {
            assert!(!valid_filename(name));
        }

        assert!(!valid_filename(&"a".repeat(129)));
    }

    #[test]
    fn appends_publication_directory_suffix() {
        assert_eq!(
            publication_directory(Path::new("uploads")),
            PathBuf::from("uploads.published"),
        );

        assert_eq!(
            publication_directory(Path::new("uploads.example")),
            PathBuf::from("uploads.example.published"),
        );
    }

    #[test]
    fn restart_record_id_round_trips() {
        let id: [u8; 16] = core::array::from_fn(|index| (index as u8).wrapping_mul(17));

        assert_eq!(from_hex::<16>(&to_hex(&id)), Some(id));
        assert_eq!(from_hex::<16>("zz"), None);
        assert_eq!(from_hex::<16>(&"g".repeat(32)), None);

        let hash: [u8; 32] = core::array::from_fn(|index| index as u8);

        assert_eq!(from_hex::<32>(&to_hex(&hash)), Some(hash));
    }
}
