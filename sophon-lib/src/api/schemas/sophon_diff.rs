use std::collections::BTreeMap;

use bytes::Bytes;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_with::{DisplayFromStr, serde_as};

use super::sophon_manifests::{DownloadInfo, Manifest, ManifestStats};
use crate::{
    api::{ApiContextWrapper, ApiError, protos::SophonPatchProto},
    utils::version::Version,
};

/// Obtained from [`ApiContextWrapper<&PackageInfo>::diffs`]
///
/// See also [`ApiContextWrapper<&SophonDiffs>`]
#[serde_as]
#[derive(Debug, Clone, Hash, PartialEq, Eq, Serialize, Deserialize)]
pub struct SophonDiffs {
    pub build_id: String,
    pub patch_id: String,
    #[serde_as(as = "DisplayFromStr")]
    pub tag: Version,
    pub manifests: Vec<SophonDiff>,
}

impl SophonDiffs {
    /// `matching_field` is usually either `game` or one of the voiceover
    /// language options
    pub fn get_manifests_for(&self, matching_field: &str) -> Option<&SophonDiff> {
        self.manifests
            .iter()
            .find(|manifest| manifest.matching_field == matching_field)
    }
}

impl<'ctx> ApiContextWrapper<'ctx, &SophonDiffs> {
    pub fn for_component(
        &self,
        matching_field: &str,
    ) -> Option<ApiContextWrapper<'ctx, &SophonDiff>> {
        self.map(|diffs| diffs.get_manifests_for(matching_field))
            .into()
    }
}

/// Obtained from [`ApiContextWrapper<&SophonDiffs>::for_component`]
///
/// See also [`ApiContextWrapper<&SophonDiff>`]
#[serde_as]
#[derive(Debug, Clone, Hash, PartialEq, Eq, Serialize, Deserialize)]
pub struct SophonDiff {
    pub category_id: String,
    pub category_name: String,
    pub matching_field: String,
    pub manifest: Manifest,
    pub diff_download: DownloadInfo,
    pub manifest_download: DownloadInfo,
    #[serde_as(as = "BTreeMap<DisplayFromStr, _>")]
    pub stats: BTreeMap<Version, ManifestStats>,
}

impl SophonDiff {
    fn manifest_url(&self) -> String {
        let url_prefix = &self.manifest_download.url_prefix;
        let url_suffix = &self.manifest_download.url_suffix;
        let manifest_id = &self.manifest.id;

        format!("{url_prefix}{url_suffix}/{manifest_id}")
    }

    /// Recommended to use [`ApiContextWrapper::patch_manifest`] instead
    pub async fn patch_manifest(&self, client: &Client) -> Result<SophonPatchProto, ApiError> {
        crate::api::get_protobuf_from_url(
            client,
            self.manifest_url(),
            self.manifest_download.compression == 1,
        )
        .await
    }

    /// Recommended to use [`ApiContextWrapper::patch_manifest_raw`] instead
    pub async fn patch_manifest_raw(&self, client: &Client) -> Result<Bytes, ApiError> {
        crate::api::get_protobuf_from_url_raw(
            client,
            self.manifest_url(),
            self.manifest_download.compression == 1,
        )
        .await
    }

    pub fn latest_version(&self) -> Version {
        *self
            .stats
            .keys()
            .last()
            .expect("must have at least one version")
    }
}

impl<'ctx> ApiContextWrapper<'ctx, &SophonDiff> {
    crate::api::api_wrappers_forward! {
        patch_manifest: SophonPatchProto,
        patch_manifest_raw: Bytes
    }
}
