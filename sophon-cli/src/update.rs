use std::{path::PathBuf, sync::Arc};

use clap::Args;
use sophon_lib::{
    GameEdition,
    api::{ApiContext, ApiContextWrapper, schemas::package::PackageInfo},
    version_detect,
};

use super::{DownloadParameters, GameCommon};
use crate::status_format::StatusFormat;

#[derive(Debug, Args)]
/// Update the game from one version to anotehr
pub struct UpdateArgs {
    #[command(flatten)]
    game: GameCommon,
    /// Currently installed version to update from. Use value of `auto` to autodetect the installed
    /// game version
    #[arg(short, long)]
    from: String,
    /// Omit to use latest
    #[arg(short, long)]
    to: Option<String>,

    /// Perform an update predownload, downloading the patch files into the cache dir
    ///
    /// Can later be used to update without having to downlaod the patches. The specific location
    /// is <cache dir>/<game>/<matching field>
    #[arg(short, long, alias = "preload")]
    predownload: bool,

    /// Download a normal update as a predownload
    #[arg(long, alias = "preload-pretend")]
    predownload_pretend: bool,

    #[command(flatten)]
    extra: DownloadParameters,

    #[arg(long = "package-info", value_parser = crate::json_package_info_arg)]
    custom_package_info: Option<PackageInfo>,
}

impl UpdateArgs {
    pub async fn update(
        mut self,
        game_edition: GameEdition,
        cache_dir: PathBuf,
        thread_count: usize,
    ) -> Result<(), String> {
        let output_format = self
            .extra
            .status_format
            .unwrap_or_else(StatusFormat::select_default);

        let output = output_format.into_stateful();

        if self.from == "auto"
            && let Some(auto_ver) =
                version_detect::game_scan(&self.game.game_dir, &self.game.game, &game_edition)
                    .await
                    .map_err(|e| e.to_string())
                    .inspect_err(|err| eprintln!("Error autodetecting game version: {err}"))
                    .unwrap_or(None)
        {
            output.print_msg(&format!("Autodetected {auto_ver}"));
            self.from = auto_ver.to_string();
        };

        if self.from == "auto" {
            output.abort_msg("Could not autodetect game version");
            return Ok(());
        }
        if self.game.component.is_none() {
            self.game.component = Some(vec!["game".to_owned()]);
        };
        let components = self.game.component.as_ref().expect("was just set to Some");

        let api = ApiContext::new(game_edition);

        let package_info = if let Some(adhoc_package_info) = self.custom_package_info {
            output.print_msg("Using provided ad-hoc package info");
            ApiContextWrapper {
                ctx: &api,
                value: adhoc_package_info,
            }
        } else {
            output.print_msg("Fetching update information...");
            api.game_branches()
                .await
                .expect("Failed to get game branches")
                .as_ref()
                .package_latest_or_version(&self.game.game, self.to.as_deref(), self.predownload)
                .expect("Failed to find game branch")
                .cloned()
        };

        let mut diffs = package_info
            .as_ref()
            .diffs()
            .await
            .expect("Failed to get update info");

        if diffs.value.tag == self.from {
            output.abort_msg("Attempting to update the version to itself, this is a no-op");
            return Ok(());
        }

        diffs
            .value
            .manifests
            .retain(|diff| components.contains(&diff.matching_field));

        output.update_info(&diffs.value)?;

        for update_manifest in diffs.map(|diffs| diffs.manifests.into_iter()) {
            let matching_field = update_manifest.value.matching_field.clone();

            let msg_sink = output.clone().updater_update();

            let settings = self.extra.to_updater_settings();
            let updater = settings
                .build(update_manifest)
                .await
                .expect("Failed to fetch manifest");

            let predownload_dir =
                cache_dir.join(format!("predownload/{}/{}", self.game.game, matching_field));

            let res = if !(self.predownload_pretend || self.predownload) {
                let res = updater
                    .update(
                        self.game.game_dir.clone(),
                        Some(predownload_dir.clone()),
                        Arc::new(msg_sink),
                    )
                    .await;
                if res.is_ok() {
                    // cleanup predownloaded files after applying the patch
                    let _ = tokio::fs::remove_dir_all(&predownload_dir).await;
                };
                res
            } else {
                tokio::fs::create_dir_all(&predownload_dir)
                    .await
                    .map_err(|err| err.to_string())?;
                updater
                    .predownload(predownload_dir, Arc::new(msg_sink))
                    .await
            };

            if let Err(why) = res {
                output.abort_msg(&format!(
                    "Failed to update component `{matching_field}`: {why:?}",
                ));
            } else {
                if self.predownload_pretend || self.predownload {
                    output.print_msg(&format!(
                        "Predownload complete for component `{matching_field}`",
                    ));
                } else {
                    output.print_msg(&format!("Done updating component `{matching_field}`",));
                }
            }
        }

        Ok(())
    }
}
