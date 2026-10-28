use serde::{Deserialize, Serialize};
use serde_with::{DisplayFromStr, serde_as};

use crate::{api::ApiContext, utils::version::Version};

/// See also [`ApiContext::game_scan`]
#[derive(Debug, Clone, Hash, PartialEq, Eq, Serialize, Deserialize)]
pub struct GameScanInfo {
    pub game_scan_info: Vec<ScanInfo>,
}

impl GameScanInfo {
    pub fn game(&self, game_id: &str) -> Option<&ScanInfo> {
        self.game_scan_info
            .iter()
            .find(|scan| scan.game_id == game_id)
    }
}

#[derive(Debug, Clone, Hash, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanInfo {
    pub game_id: String,
    pub game_exe_list: Vec<GameExeHash>,
}

impl ScanInfo {
    pub fn exe_by_hash(&self, md5_hash: &str) -> Option<Version> {
        self.game_exe_list
            .iter()
            .find_map(|GameExeHash { version, md5 }| {
                md5_hash.eq_ignore_ascii_case(md5).then_some(*version)
            })
    }
}

#[serde_as]
#[derive(Debug, Clone, Hash, PartialEq, Eq, Serialize, Deserialize)]
pub struct GameExeHash {
    #[serde_as(as = "DisplayFromStr")]
    pub version: Version,
    pub md5: String,
}

impl ApiContext {
    fn game_scan_info_url(&self) -> String {
        format!(
            "{}/hyp/hyp-connect/api/getGameScanInfo?launcher_id={}",
            self.edition.branches_host(),
            self.edition.launcher_id()
        )
    }

    crate::api::api_methods! {
        game_scan(get, url = game_scan_info_url()) -> GameScanInfo,
        game_scan_raw(get, raw, url = game_scan_info_url()) -> String
    }
}
