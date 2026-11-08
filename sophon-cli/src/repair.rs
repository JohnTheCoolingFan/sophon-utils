use std::{path::PathBuf, time::Duration};

use clap::Args;
use sophon_lib::{
    GameEdition, api::ApiContext, client_builder, downloader::SophonDownloaderSettings, reqwest,
};

use super::{DownloadParameters, GameCommon};
use crate::{CustomPackageInfo, status_format::StatusFormat};

#[derive(Debug, Args)]
/// Check and repair game files
pub struct RepairArgs {
    #[command(flatten)]
    game: GameCommon,
    /// Omit to use latest
    #[arg(short, long)]
    version: Option<String>,

    /// Assemble files in-place in the game folder, without making temporary files in cache dir
    #[arg(short, long)]
    inplace: bool,
    /// Don't actually repair, only check and report broken files
    #[arg(short, long)]
    dry_run: bool,

    #[command(flatten)]
    extra: DownloadParameters,

    #[command(flatten)]
    custom_package_info: CustomPackageInfo,
}

impl RepairArgs {
    pub async fn repair(
        mut self,
        edition: GameEdition,
        temp_dir: PathBuf,
        threads: usize,
    ) -> Result<(), String> {
        let output_format = self
            .extra
            .status_format
            .unwrap_or_else(StatusFormat::select_default);

        let output = output_format.into_stateful();

        if let Some(game_ver) = &mut self.version
            && game_ver == "auto"
            && let Some(auto_ver) = sophon_lib::version_detect::game_scan(
                &self.game.game_dir,
                &self.game.game,
                &edition,
            )
            .await
            .inspect_err(|err| {
                output.print_msg(&format!("Error autodetecting game version: {err}"));
            })
            .unwrap_or(None)
        {
            *game_ver = auto_ver.to_string()
        }

        let components = self
            .game
            .component
            .unwrap_or_else(|| vec!["game".to_owned()]);
        // doing this conversion because the blocking client doesn't have these options
        let client = client_builder()
            .build()
            .expect("Client configuration should be valid");

        let api = ApiContext { client, edition };

        let package_info =
            if let Some(adhoc_package_info) = self.custom_package_info.assemble_adhoc() {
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
                    .package_latest_or_version(&self.game.game, self.version.as_deref(), false)
                    .expect("Failed to find game branch")
                    .cloned()
            };

        let mut downloads_info = package_info
            .as_ref()
            .downloads()
            .await
            .expect("Failed to get download info");

        downloads_info
            .value
            .manifests
            .retain(|download_info| components.contains(&download_info.matching_field));

        output.repair_info(&downloads_info.value)?;

        for download_info in downloads_info.map(|downloads| {
            downloads
                .manifests
                .into_iter()
                .filter(|download_info| components.contains(&download_info.matching_field))
        }) {
            let total_download = download_info.value.stats.compressed_size;

            let matching_field = download_info.value.matching_field.clone();

            let updater = output
                .clone()
                .updater_repair(matching_field.clone(), total_download);

            let downloader = self
                .extra
                .to_downloader_settings()
                .build(download_info)
                .await
                .expect("Manifest download failed");

            let res = if self.dry_run {
                downloader
                    .check(
                        self.game.game_dir.clone(),
                        sophon_lib::VerificationLevel::SizeAndHash,
                        Box::new(updater),
                    )
                    .await
            } else {
                todo!()
            };

            if let Err(why) = res {
                output.abort_msg(&format!(
                    "Failed to repair component `{}`: {why:?}",
                    matching_field
                ));
            } else if !output.is_finished() {
                output.print_msg(&format!(
                    "Component `{}`: not all files passed the check",
                    matching_field
                ));
            }
        }

        Ok(())
    }
}
