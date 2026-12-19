//! The instance owner and the HTTP verifier share this private local state.

use std::{
    fs::{self, File, OpenOptions},
    io::{self, ErrorKind, Read, Write},
    path::{Path, PathBuf},
};

use ring::digest::{digest, SHA256};
use serde::{Deserialize, Serialize};

const MODE: &[u8] = b"totp-v1\n";
const MAX_STATE_BYTES: u64 = 4096;

#[derive(Clone)]
pub(super) struct AuthStore(PathBuf);

#[derive(Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct StoredAuth {
    pub binding: Option<Binding>,
    pub pairing: Option<Pairing>,
    pub enrollment: Option<Enrollment>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Binding {
    pub secret: [u8; 20],
    pub last_step: u64,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Pairing {
    pub digest: [u8; 32],
    pub expires: u64,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Enrollment {
    pub digest: [u8; 32],
    pub secret: [u8; 20],
    pub expires: u64,
}

impl AuthStore {
    pub(super) fn account(&self) -> String {
        let hash = digest(&SHA256, self.0.to_string_lossy().as_bytes());
        data_encoding::HEXUPPER.encode(&hash.as_ref()[..4])
    }

    pub(super) fn open(config: &Path) -> io::Result<Self> {
        let root = config.join("control-auth.d");
        let builder = fs::DirBuilder::new();
        #[cfg(unix)]
        let builder = {
            use std::os::unix::fs::DirBuilderExt;
            let mut builder = builder;
            builder.mode(0o700);
            builder
        };
        match builder.create(&root) {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
        let metadata = fs::symlink_metadata(&root)?;
        if !metadata.is_dir() || redirected(&metadata) {
            return Err(invalid_state());
        }
        secure_directory(&root, &metadata)?;
        Ok(Self(root))
    }

    pub(super) fn instance_lock(&self) -> io::Result<File> {
        let lock = self.lock_file("instance.lock")?;
        fs2::FileExt::try_lock_exclusive(&lock)?;
        Ok(lock)
    }

    fn lock_file(&self, name: &str) -> io::Result<File> {
        let path = self.0.join(name);
        match fs::symlink_metadata(&path) {
            Ok(meta) if !meta.is_file() || redirected(&meta) => return Err(invalid_state()),
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)
    }

    pub(super) fn state_lock(&self) -> io::Result<File> {
        let lock = self.lock_file("state.lock")?;
        fs2::FileExt::lock_exclusive(&lock)?;
        Ok(lock)
    }

    pub(super) fn uses_totp(&self) -> io::Result<bool> {
        match self.read("mode") {
            Ok(bytes) if bytes == MODE => Ok(true),
            Ok(_) => Err(invalid_state()),
            Err(error) if error.kind() == ErrorKind::NotFound => {
                match fs::symlink_metadata(self.0.join("state.json")) {
                    Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
                    Err(error) => Err(error),
                    Ok(_) => Err(invalid_state()),
                }
            }
            Err(error) => Err(error),
        }
    }

    pub(super) fn enable_totp(&self) -> io::Result<()> {
        // Publish the non-secret mode first. A partial transition fails closed and
        // can be recovered with the stopped-instance reset command.
        self.replace("mode", MODE)?;
        self.save(&StoredAuth::default())
    }

    pub(super) fn load(&self) -> io::Result<StoredAuth> {
        serde_json::from_slice(&self.read("state.json")?).map_err(|_| invalid_state())
    }

    pub(super) fn save(&self, state: &StoredAuth) -> io::Result<()> {
        let bytes = serde_json::to_vec(state).map_err(|_| invalid_state())?;
        self.replace("state.json", &bytes)
    }

    fn read(&self, name: &str) -> io::Result<Vec<u8>> {
        let path = self.0.join(name);
        let meta = fs::symlink_metadata(&path)?;
        if !meta.is_file() || redirected(&meta) || meta.len() > MAX_STATE_BYTES {
            return Err(invalid_state());
        }
        let mut data = Vec::new();
        File::open(path)?
            .take(MAX_STATE_BYTES + 1)
            .read_to_end(&mut data)?;
        if data.len() as u64 > MAX_STATE_BYTES {
            return Err(invalid_state());
        }
        Ok(data)
    }

    fn replace(&self, name: &str, bytes: &[u8]) -> io::Result<()> {
        let mut pending = tempfile::NamedTempFile::new_in(&self.0)?;
        pending.write_all(bytes)?;
        pending.as_file().sync_all()?;
        pending
            .persist(self.0.join(name))
            .map_err(|error| error.error)?;
        #[cfg(unix)]
        File::open(&self.0)?.sync_all()?;
        Ok(())
    }
}

fn invalid_state() -> io::Error {
    io::Error::new(
        ErrorKind::InvalidData,
        "invalid local control authentication state",
    )
}

fn redirected(metadata: &fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const REPARSE_POINT: u32 = 0x400;
        metadata.file_attributes() & REPARSE_POINT != 0
    }
    #[cfg(not(windows))]
    {
        metadata.file_type().is_symlink()
    }
}

#[cfg(unix)]
pub fn secure_directory(_path: &Path, metadata: &fs::Metadata) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    if metadata.permissions().mode() & 0o077 != 0 {
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            "control authentication directory must be private",
        ));
    }
    Ok(())
}

#[cfg(windows)]
pub fn secure_directory(path: &Path, _metadata: &fs::Metadata) -> io::Result<()> {
    use std::{os::windows::process::CommandExt, process::Command};
    // Set an explicit protected DACL before opening any credential file.
    // The directory is sent on stdin and never interpolated into the script.
    // Owners can normally change the DACL without WRITE_OWNER. Asking to
    // assign the same owner nevertheless fails on Modify-only volumes.
    const PROTECT: &str = r#"
$ErrorActionPreference = 'Stop'
$p = [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String([Console]::ReadLine()))
$sid = [Security.Principal.WindowsIdentity]::GetCurrent().User
$type = [Security.Principal.SecurityIdentifier]
$acl = [Security.AccessControl.DirectorySecurity]::new()
if (![IO.Directory]::GetAccessControl($p).GetOwner($type).Equals($sid)) {
    $acl.SetOwner($sid)
}
$acl.SetAccessRuleProtection($true, $false)
$grant = [Security.AccessControl.FileSystemAccessRule]::new($sid, 'FullControl', 'ContainerInherit,ObjectInherit', 'None', 'Allow')
$acl.AddAccessRule($grant)
[IO.Directory]::SetAccessControl($p, $acl)
$saved = [IO.Directory]::GetAccessControl($p)
$rules = $saved.GetAccessRules($true, $true, $type)
if (!$saved.AreAccessRulesProtected -or !$saved.GetOwner($type).Equals($sid) -or
    $rules.Count -ne 1 -or !$rules[0].IdentityReference.Equals($sid) -or
    $rules[0].AccessControlType -ne $grant.AccessControlType -or $rules[0].FileSystemRights -ne $grant.FileSystemRights -or
    $rules[0].InheritanceFlags -ne $grant.InheritanceFlags -or $rules[0].PropagationFlags -ne $grant.PropagationFlags) {
    exit 1
}
"#;
    let powershell = std::env::var_os("SystemRoot")
        .map(PathBuf::from)
        .ok_or_else(|| io::Error::new(ErrorKind::NotFound, "cannot locate Windows SystemRoot"))?
        .join("System32/WindowsPowerShell/v1.0/powershell.exe");
    let mut child = Command::new(powershell)
        .args([
            "-NoLogo",
            "-NoProfile",
            "-NonInteractive",
            "-Command",
            PROTECT,
        ])
        .creation_flags(0x0800_0000)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()?;
    let path = path.to_str().ok_or_else(invalid_state)?;
    let path = path.strip_prefix(r"\\?\").unwrap_or(path);
    let mut stdin = child.stdin.take().ok_or_else(invalid_state)?;
    let result = writeln!(stdin, "{}", data_encoding::BASE64.encode(path.as_bytes()));
    drop(stdin);
    let status = child.wait()?;
    result?;
    if !status.success() {
        return Err(io::Error::new(
            ErrorKind::PermissionDenied,
            "could not restrict the Windows control authentication directory",
        ));
    }
    Ok(())
}

#[cfg(not(any(unix, windows)))]
pub fn secure_directory(_path: &Path, _metadata: &fs::Metadata) -> io::Result<()> {
    Err(io::Error::new(
        ErrorKind::Unsupported,
        "private control authentication storage is unavailable",
    ))
}
