use std::path::{Path, PathBuf};

use tokio::{process::Command, sync::OnceCell};

pub(crate) const HPATCHZ_BINARY: &[u8] = include_bytes!(cfg_select! {
    // still possible to run on aarch64 with emulators using binfmts
    target_os = "linux" => "../../../external/hpatchz/hpatchz-linux-x86_64",

    target_os = "windows" => "../../../external/hpatchz/hpatchz-windows-x86_64",

    // apparently multi-arch, neat
    target_os = "macos" => "../../../external/hpatchz/hpatchz-macos",
});

use crate::{updater::PatchArgs, utils::hashing::bytes_md5};

/// Save the hpatchz binary to disk if this is run for the first time. Otherwise, just return the
/// path
async fn hpatchz_fs_binary() -> std::io::Result<&'static Path> {
    static FLAG: OnceCell<PathBuf> = OnceCell::const_new();

    FLAG.get_or_try_init(|| async move {
        let hpatchz_md5 = bytes_md5(HPATCHZ_BINARY).await;
        let path = std::env::temp_dir().join(format!("hpatchz-{hpatchz_md5}"));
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

/// Try to apply hdiff patch
#[tracing::instrument(err)]
pub async fn patch(args: PatchArgs) -> std::io::Result<()> {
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
