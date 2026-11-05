use std::{path::PathBuf, time::Duration};

use clap::Args;
use sophon_lib::{
    GameEdition,
    api::ApiContext,
    reqwest::{self},
};

use super::GameCommon;
use crate::{CustomPackageInfo, DownloadParameters, StatusFormat};

#[derive(Debug, Args)]
/// Download the game
pub struct DownloadArgs {
    #[command(flatten)]
    game: GameCommon,
    /// Omit to use latest
    #[arg(short, long)]
    version: Option<String>,
    /// Whether to use the preload
    #[arg(short, long)]
    preload: bool,

    /// Assemble files in-place in the game folder, without making temporary files in cache dir
    #[arg(short, long)]
    inplace: bool,

    #[command(flatten)]
    extra: DownloadParameters,

    #[command(flatten)]
    custom_package_info: CustomPackageInfo,
}

impl DownloadArgs {
    pub async fn download(
        self,
        edition: GameEdition,
        temp_dir: PathBuf,
        threads: usize,
    ) -> Result<(), String> {
        tokio::fs::create_dir_all(&self.game.game_dir)
            .await
            .unwrap();
        let components = self
            .game
            .component
            .unwrap_or_else(|| vec!["game".to_owned()]);
        let match_extra_components = components.iter().any(|c| c == "extra-components");
        // doing this conversion because the blocking client doesn't have these options
        let client = sophon_lib::client_builder()
            .build()
            .expect("Client config should be valid");

        let api = ApiContext { client, edition };

        let output_format = self
            .extra
            .status_format
            .unwrap_or_else(StatusFormat::select_default);

        let output = output_format.into_stateful();

        let package_info = if let Some(adhoc_package_info) =
            self.custom_package_info.assemble_adhoc()
        {
            output.print_msg("Using provided ad-hoc package info");
            api.wrap(adhoc_package_info)
        } else {
            output.print_msg("Fetching download information...");
            let branches = api
                .game_branches()
                .await
                .expect("Failed to get game branches");
            branches
                .as_ref()
                .package_latest_or_version(&self.game.game, self.version.as_deref(), self.preload)
                .expect("Failed to find game branch")
                .cloned()
        };

        let mut downloads_info = package_info
            .as_ref()
            .downloads()
            .await
            .expect("Failed to get download info");

        downloads_info.value.manifests.retain(|download_info| {
            components.contains(&download_info.matching_field)
                || (match_extra_components
                    && !(["zh-cn", "en-us", "ja-jp", "ko-kr"]
                        .iter()
                        .any(|locale| download_info.matching_field.ends_with(locale))))
        });

        output.dl_info(&downloads_info.value)?;

        for download_info in downloads_info.map(|downloads| downloads.manifests.into_iter()) {
            let total_download = download_info.value.stats.compressed_size;

            let matching_field = download_info.value.matching_field.clone();

            let updater = output
                .clone()
                .updater_download(matching_field, total_download);

            let manifest = download_info
                .as_ref()
                .download_manifest()
                .await
                .expect("manifest download failed")
                .value;

            let downloader = sophon_lib::downloader::SophonDownloader {
                api: api.clone(),
                download_info: download_info.value.clone(),
                manifest,
                target_dir: self.game.game_dir.clone(),
                concurrent_download_streams: self.extra.streams,
                concurrent_files: self.extra.files,
                total_buffer_limit: self.extra.memory_buffer_limit.unwrap_or(2 * 1024 * 1024)
                    as usize,
                chunk_retries: 5,
                file_retries: 2,
            };

            let res = if !self.extra.preload_pretend {
                downloader.download(Box::new(updater)).await
            } else {
                todo!()
                //downloader.pre_download(threads, Box::new(updater))
            };
            if let Err(why) = res {
                output.abort_msg(&format!(
                    "Failed to download component `{}`: {why:?}",
                    download_info.value.matching_field
                ));
            } else {
                output.print_msg(&format!(
                    "Finished downloading component `{}`",
                    download_info.value.matching_field
                ));
            }
        }

        Ok(())
    }
}
