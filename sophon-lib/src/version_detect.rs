use std::path::Path;

use tracing::Level;

use crate::{
    GameEdition,
    api::{ApiContext, ApiError},
    utils::{hashing::file_md5_hash_str, version::Version},
};

/// Detect game version using game scan, the simplest method
#[tracing::instrument(level = Level::ERROR, ret(level=Level::INFO), err)]
pub async fn game_scan(
    game_folder: &Path,
    game: &str,
    edition: &GameEdition,
) -> Result<Option<Version>, ApiError> {
    let api = ApiContext::new(edition.clone());

    let game_scan_info = api.game_scan().await?.value;
    let game_configs = api.game_configs().await?.value;

    let game_id = game_configs
        .launch_configs
        .iter()
        .find(|config| config.game.biz == game)
        .map(|config| config.game.id.as_ref())
        .inspect(|game_id| tracing::info!("Game biz `{game}` matched to id `{game_id}`"))
        .unwrap_or(game);
    let Some(filtered) = game_scan_info
        .game_scan_info
        .into_iter()
        .find(|scan_info| scan_info.game_id == game_id)
    else {
        tracing::warn!("Game with id `{game_id}` not found");
        return Ok(None);
    };

    let Some(exe_name) = game_configs
        .launch_configs
        .iter()
        .find_map(|launch_config| {
            (launch_config.game.id == game_id).then_some(launch_config.exe_file_name.clone())
        })
    else {
        tracing::warn!("Launch config for id `{game_id}` was not found");
        return Ok(None);
    };
    let exe_path = game_folder.join(exe_name);
    let exe_hash = tokio::task::spawn_blocking(|| file_md5_hash_str(exe_path))
        .await
        .expect("Hashing panicked")?;

    Ok(filtered
        .game_exe_list
        .into_iter()
        .find_map(|hash| (hash.md5 == exe_hash).then_some(hash.version)))
}
