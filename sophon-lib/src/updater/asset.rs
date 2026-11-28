use std::{
    collections::BTreeMap,
    io::Cursor,
    ops::ControlFlow,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::Arc,
};

use tokio::{
    fs::File,
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt, BufReader},
};
use tracing::Level;

use crate::{
    SizeAndHash, VerificationLevel,
    api::protos::{SophonPatchAssetChunk, SophonPatchAssetProperty},
    updater::{
        PatchArgs, PatchFn, SophonUpdater, UpdateError, patch::PatchDownload,
        progress::ProgressCounter,
    },
    utils::{
        attempts::with_retries,
        hashing::{check_file, file_md5},
        hdiff_newfile::{HdiffParseError, parse_hdiff, try_new_file_hdiff},
    },
};

impl SophonPatchAssetProperty {
    /// Returns [`None`] if there are no patches for the asset
    pub(crate) fn asset_patch(
        &self,
        updater: &Arc<SophonUpdater>,
        patcher: &PatchFn,
        game_dir: &Path,
        predownload_dir: &Option<PathBuf>,
    ) -> Option<AssetPatch> {
        if self.asset_patch_chunks.is_empty() {
            return None;
        }

        let target_path = game_dir.join(&self.asset_name);
        let patches = self
            .asset_patch_chunks
            .iter()
            .map(|(ver_from, patch)| {
                (
                    ver_from.clone(),
                    patch.patch_option(updater, game_dir, predownload_dir),
                )
            })
            .collect::<BTreeMap<_, _>>();

        let mut pre_verification = updater.settings.pre_patch_verification;

        if patches.iter().any(|(_, patch_option)| {
            patch_option
                .original_file
                .as_ref()
                .map(|(_, SizeAndHash { size, .. })| *size == self.asset_size)
                .unwrap_or(false)
        }) {
            pre_verification = VerificationLevel::SizeAndHash;
        }

        Some(AssetPatch {
            patches,
            patcher: patcher.clone(),
            target_path,
            size: self.asset_size,
            md5: self.asset_hash_md5.clone(),
            verification: updater.settings.file_verification,
            pre_verification,
        })
    }
}

impl SophonPatchAssetChunk {
    fn patch_option(
        &self,
        updater: &Arc<SophonUpdater>,
        game_dir: &Path,
        predownload_dir: &Option<PathBuf>,
    ) -> AssetPatchOption {
        let original_file = if self.original_file_name.is_empty() {
            None
        } else {
            Some((
                game_dir.join(&self.original_file_name),
                SizeAndHash {
                    size: self.original_file_length,
                    md5: self.original_file_md5.clone(),
                },
            ))
        };

        let patch_dl = self.patch_download(updater);

        AssetPatchOption {
            original_file,
            patch_dl,
            predownload_file: predownload_dir
                .as_ref()
                .map(|pre_dir| pre_dir.join(&self.patch_name)),
        }
    }
}

#[derive(Clone)]
pub(crate) struct AssetPatch {
    /// Different options for patching from different versions (usually 2 versions back at most)
    ///
    /// The right one to use can be determined by checking the hash and/or size of the original
    /// file. If there's no original file, or if the original file length and hash match, download
    /// from the latest option. Otherwise use the length check and hash check (if length is same
    /// but md5 is different) to select. If there's only one, just use that. If there's none, why
    /// is this even instantiated in the first place?
    patches: BTreeMap<String, AssetPatchOption>,
    patcher: PatchFn,
    target_path: PathBuf,
    size: u64,
    md5: String,
    verification: VerificationLevel,
    pre_verification: VerificationLevel,
}

impl std::fmt::Debug for AssetPatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AssetPatch")
            .field("patches", &self.patches)
            .field("target_path", &self.target_path)
            .field("size", &self.size)
            .field("md5", &self.md5)
            .field("verification", &self.verification)
            .field("pre_verification", &self.pre_verification)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone)]
struct AssetPatchOption {
    /// If there's no original file (`original_file_name == ""`), then it must be new
    original_file: Option<(PathBuf, SizeAndHash)>,
    patch_dl: PatchDownload,
    predownload_file: Option<PathBuf>,
}

impl AssetPatch {
    fn temp_path(&self) -> PathBuf {
        self.target_path.with_added_extension("tmp")
    }

    #[tracing::instrument(level = Level::ERROR, err, skip(self, retries_count, counter), fields(file = ?self.target_path))]
    pub(crate) async fn patch(
        self,
        retries_count: usize,
        counter: ProgressCounter,
    ) -> Result<(), UpdateError> {
        let parent_dir = self
            .target_path
            .parent()
            .expect("self.target_path cannot be a path that terminates in a root or prefix or be an empty string");
        tokio::fs::create_dir_all(&parent_dir).await?;

        let res = with_retries(|| self.clone().try_patch(), retries_count).await;

        res.inspect(|_| counter.file_patched())
    }

    pub(crate) async fn try_patch(self) -> Result<(), UpdateError> {
        let tmp_path = self.temp_path();

        let ControlFlow::Continue(patch_option) = self.check_existing().await? else {
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Ok(());
        };

        let ControlFlow::Continue(()) = self.check_tmp_exists(&tmp_path).await? else {
            // temporary file exists and is valid
            tokio::fs::rename(&tmp_path, &self.target_path).await?;
            if let Some((orig_path, _)) = &patch_option.original_file
                && orig_path != &self.target_path
            {
                let _ = tokio::fs::remove_file(orig_path).await;
            }
            return Ok(());
        };

        if let Some(predownload) = &patch_option.predownload_file
            && predownload.exists()
        {
            tracing::debug!(?predownload, "Predownload found");
            self.patch_from_predownload(patch_option, &tmp_path).await?;
        } else {
            self.download_and_patch(patch_option, &tmp_path).await?;
        }

        if let Some(check_fail) = self
            .verification
            .check_file(&tmp_path, self.size, &self.md5)
            .await?
        {
            let _ = tokio::fs::remove_file(&tmp_path).await;
            Err(UpdateError::FileCheckFailed(check_fail))
        } else {
            tokio::fs::rename(&tmp_path, &self.target_path).await?;

            // clean up if the patch is also a move
            if let Some((orig_path, _)) = &patch_option.original_file
                && orig_path != &self.target_path
            {
                let _ = tokio::fs::remove_file(orig_path).await;
            }

            Ok(())
        }
    }

    #[tracing::instrument(err, skip_all, fields(?patch_option))]
    async fn patch_from_predownload(
        &self,
        patch_option: &AssetPatchOption,
        tmp_path: &PathBuf,
    ) -> Result<(), UpdateError> {
        let predownload_file = patch_option
            .predownload_file
            .as_ref()
            .expect("this method is only called when this is Some");

        let mut predownload_file = File::open(predownload_file).await?;
        predownload_file
            .seek(std::io::SeekFrom::Start(patch_option.patch_dl.range.start))
            .await?;
        let mut predownload_patch_file =
            predownload_file.take(patch_option.patch_dl.download_size());

        let patch_tmp_path = self.target_path.with_added_extension("patch");
        let mut patch_tmp_file = File::create(&patch_tmp_path).await?;
        tokio::io::copy(&mut predownload_patch_file, &mut patch_tmp_file).await?;
        patch_tmp_file.flush().await?;
        let patch_tmp_file = File::open(&patch_tmp_path).await?;
        drop(predownload_patch_file);

        if let Some((
            orig_path,
            SizeAndHash {
                size: orig_size, ..
            },
        )) = &patch_option.original_file
        {
            let args = PatchArgs {
                input: orig_path.clone(),
                output: tmp_path.clone(),
                patch: patch_tmp_path.clone(),
            };
            tracing::debug!(?args, "Applying patch");
            let patch_res = (self.patcher)(args).await;
            let _ = tokio::fs::remove_file(&patch_tmp_path).await;
            match patch_res {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::Other && *orig_size == self.size => {
                    // potential bug with the "try any patch option available" approach
                    //
                    // if the new version is 3.3.0, and there are updates from 3.2.0 and 3.1.0,
                    // there will be files that only have an update from 3.1.0 but not from 3.2.0.
                    // If updating from 3.2.0, this will pick a 3.1.0 option, which will likely
                    // fail. however, the size check is enabled by default. The sizes do seem to
                    // differ after patching.
                    //
                    // The update manifest I have checked doesn't seem to encounter this, so I will
                    // keep it
                    //
                    // this bs would not be needed if the update process took an argument of version
                    // updating from, and lose the "feature" of "autodetecting" the source version.
                    // Which would be losing flexibility for the sake of reliability and yeah that
                    // makes sense.
                    //
                    // Optionally, keep both, making source version an optional setting that skips
                    // the determining step and puts the detection butden on the caller?..
                    //
                    // I am probably overthinking this.
                    tracing::warn!("Workaround");
                }
                Err(err) => return Err(err.into()),
            }
        } else {
            let mut patch_tmp_file = BufReader::new(patch_tmp_file);
            match parse_hdiff(&mut patch_tmp_file).await {
                Ok(hdiff_newfile) => {
                    tracing::debug!("Patch-based newfile");
                    hdiff_newfile
                        .extract(
                            patch_option.patch_dl.download_size(),
                            &mut patch_tmp_file,
                            tmp_path,
                        )
                        .await?;
                }
                Err(HdiffParseError::InvalidFormat(err)) => {
                    tracing::debug!(?err, "Not an hdiff");
                    tracing::debug!("Plain newfile");
                    tokio::fs::rename(&patch_tmp_path, tmp_path).await?;
                }
                Err(HdiffParseError::Io(ioerr)) => return Err(ioerr.into()),
            }
        }

        Ok(())
    }

    #[tracing::instrument(err, skip_all, fields(?patch_option))]
    async fn download_and_patch(
        &self,
        patch_option: &AssetPatchOption,
        tmp_path: &PathBuf,
    ) -> Result<(), UpdateError> {
        let (patch_data, buffer_permit) = patch_option.patch_dl.download().await?;

        if let Some((
            orig_path,
            SizeAndHash {
                size: orig_size, ..
            },
        )) = &patch_option.original_file
        {
            let patch_tmp_path = self.target_path.with_added_extension("patch");
            tokio::fs::write(&patch_tmp_path, &patch_data).await?;
            drop(patch_data);
            drop(buffer_permit);
            let args = PatchArgs {
                input: orig_path.clone(),
                output: tmp_path.clone(),
                patch: patch_tmp_path.clone(),
            };
            let patch_res = (self.patcher)(args).await;
            let _ = tokio::fs::remove_file(&patch_tmp_path).await;
            match patch_res {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::Other && *orig_size == self.size => {
                    // potential bug with the "try any patch option available" approach
                    //
                    // if the new version is 3.3.0, and there are udpates from 3.2.0 and 3.1.0,
                    // there will be files that only have an update from 3.1.0 but not from 3.2.0.
                    // If updating from 3.2.0, this will pick a 3.1.0 option, which will likely
                    // fail. however, the size check is enabled by default. The sizes do seem to
                    // differ after patching.
                    //
                    // The update manifest I have checked doesn't seem to encounter this, so I will
                    // keep it
                    //
                    // this bs would not be needed if the update process took an argument of version
                    // updating from, and lose the "feature" of "autodetecting" the source version.
                    // Which would be losing flexibility for the sake of reliability and yeah that
                    // makes sense.
                    //
                    // Optionally, keep both, making source version an optional setting that skips
                    // the determining step and puts the detection butden on the caller?..
                    //
                    // I am probably overthinking this.
                    tracing::warn!("Workaround");
                }
                Err(err) => return Err(err.into()),
            }
        } else {
            if try_new_file_hdiff(
                patch_data.len() as u64,
                &mut Cursor::new(&*patch_data),
                tmp_path,
            )
            .await?
            .is_none()
            {
                tokio::fs::write(&tmp_path, &patch_data).await?;
            }
            drop(buffer_permit);
        }

        Ok(())
    }

    async fn check_existing(&self) -> Result<ControlFlow<(), &AssetPatchOption>, UpdateError> {
        match self.target_path.try_exists() {
            Ok(file_exists) => {
                if file_exists
                    && self
                        .pre_verification
                        .check_file(&self.target_path, self.size, &self.md5)
                        .await?
                        .is_none()
                {
                    tracing::info!("File does not need patching");
                    return Ok(ControlFlow::Break(()));
                }
                self.find_matching_option().await.map(ControlFlow::Continue)
            }
            Err(err) => Err(err.into()),
        }
    }

    async fn check_tmp_exists(&self, tmp_path: &Path) -> Result<ControlFlow<(), ()>, UpdateError> {
        match tmp_path.try_exists() {
            Ok(false) => Ok(ControlFlow::Continue(())),
            Ok(true) => {
                if check_file(tmp_path, self.size, Some(&self.md5)).await? {
                    tracing::info!(
                        "Temporary file already downloaded and passed the check, skipping patching"
                    );
                    tokio::fs::rename(&tmp_path, &self.target_path).await?;

                    Ok(ControlFlow::Break(()))
                } else {
                    Ok(ControlFlow::Continue(()))
                }
            }
            Err(err) => Err(err.into()),
        }
    }

    #[tracing::instrument(ret(level = Level::DEBUG), err, skip(self))]
    async fn find_matching_option(&self) -> Result<&AssetPatchOption, UpdateError> {
        for (ver_from, option) in self.patches.iter().rev() {
            // if no original file is required, great, just pick this and proceed
            // if original file is requried, do a check
            if let Some(orig_file) = &option.original_file {
                if !orig_file.0.exists() {
                    continue;
                };

                if self.pre_verification.verify_size()
                    && tokio::fs::metadata(&orig_file.0).await?.size() != orig_file.1.size
                {
                    continue;
                }

                if self.pre_verification.verify_hash()
                    && !file_md5(orig_file.0.clone())
                        .await?
                        .eq_ignore_ascii_case(&orig_file.1.md5)
                {
                    continue;
                }
            };
            return Ok(option);
        }

        Err(UpdateError::NoPatchOption)
    }
}
