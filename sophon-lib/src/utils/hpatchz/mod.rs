use std::path::{Path, PathBuf};

use tokio::{process::Command, sync::OnceCell};

mod platform;

use platform::HPATCHZ_BINARY;
const HPATCHZ_MD5: &str = env!("HPATCHZ_MD5");

/// Save the hpatchz binary to disk if this is run for the first time. Otherwise, just return the
/// path
async fn hpatchz_fs_binary() -> std::io::Result<&'static Path> {
    static FLAG: OnceCell<PathBuf> = OnceCell::const_new();

    FLAG.get_or_try_init(|| async move {
        let path = std::env::temp_dir().join(format!("hpatchz-{}", HPATCHZ_MD5));
        save_executable_to(&path).await?;
        Ok(path)
    })
    .await
    .map(PathBuf::as_path)
}

async fn save_executable_to(path: &Path) -> std::io::Result<()> {
    tokio::fs::write(path, HPATCHZ_BINARY).await?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o775)).await?;
    }
    Ok(())
}

#[derive(Debug, Clone)]
pub struct PatchArgs {
    input: PathBuf,
    output: PathBuf,
    patch: PathBuf,
}

/// Try to apply hdiff patch
#[tracing::instrument(err)]
pub async fn patch(args: &PatchArgs) -> std::io::Result<()> {
    let hpatchz = hpatchz_fs_binary().await?;

    let child = Command::new(hpatchz)
        .arg("-f")
        .arg(args.input.as_os_str())
        .arg(args.patch.as_os_str())
        .arg(args.output.as_os_str())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .stdin(std::process::Stdio::null())
        .spawn()?;

    let output = child.wait_with_output().await?;

    // todo: sharing patches (keep the random salt?)
    let _ = tokio::fs::remove_file(&args.patch).await;

    if output
        .stdout
        .array_windows::<_>()
        .any(|window| window == b"patch ok!")
    {
        Ok(())
    } else {
        let err = String::from_utf8_lossy(&output.stderr);

        Err(std::io::Error::other(format!(
            "Failed to apply hdiff patch: {err}"
        )))
    }
}
