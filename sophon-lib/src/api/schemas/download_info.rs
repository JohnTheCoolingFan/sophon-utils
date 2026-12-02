use bytes::Bytes;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_with::{DisplayFromStr, serde_as};

use crate::{
    api::{ApiContextWrapper, ApiError, protos::SophonManifestProto},
    utils::version::Version,
};

/// Obtained from [`ApiContextWrapper<&PackageInfo>::downloads`]
///
/// See also [`ApiContextWrapper<&SophonDownloads>`]
#[serde_as]
#[derive(Debug, Clone, Hash, PartialEq, Eq, Serialize, Deserialize)]
pub struct Downloads {
    pub build_id: String,
    #[serde_as(as = "DisplayFromStr")]
    pub tag: Version,
    pub manifests: Vec<ComponentDownloadInfo>,
}

impl Downloads {
    /// `matching_field` is usually either `game` or one of the voiceover language options
    pub fn get_manifests_for(&self, matching_field: &str) -> Option<&ComponentDownloadInfo> {
        self.manifests
            .iter()
            .find(|manifest| manifest.matching_field == matching_field)
    }
}

impl<'ctx> ApiContextWrapper<'ctx, &Downloads> {
    pub fn for_component(
        &self,
        matching_field: &str,
    ) -> Option<ApiContextWrapper<'ctx, &ComponentDownloadInfo>> {
        self.map(|downloads| downloads.get_manifests_for(matching_field))
            .into()
    }
}

/// Obtained from [`ApiContextWrapper<&SophonDownloads>::for_component`]
///
/// See also [`ApiContextWrapper<&SophonDownloadInfo>`]
#[derive(Debug, Clone, Hash, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComponentDownloadInfo {
    pub category_id: String,
    pub category_name: String,
    pub matching_field: String,
    pub manifest: Manifest,
    pub chunk_download: DownloadInfo,
    pub manifest_download: DownloadInfo,
    pub stats: ManifestStats,
    pub deduplicated_stats: ManifestStats,
}

impl ComponentDownloadInfo {
    fn manifest_url(&self) -> String {
        let url_prefix = &self.manifest_download.url_prefix;
        let url_suffix = &self.manifest_download.url_suffix;
        let manifest_id = &self.manifest.id;
        format!("{url_prefix}{url_suffix}/{manifest_id}")
    }

    async fn download_manifest(&self, client: &Client) -> Result<SophonManifestProto, ApiError> {
        let url = self.manifest_url();
        crate::api::get_protobuf_from_url(client, url, self.manifest_download.compression == 1)
            .await
    }

    async fn download_manifest_raw(&self, client: &Client) -> Result<Bytes, ApiError> {
        let url = self.manifest_url();
        crate::api::get_protobuf_from_url_raw(client, url, self.manifest_download.compression == 1)
            .await
    }
}

impl<'ctx> ApiContextWrapper<'ctx, &ComponentDownloadInfo> {
    crate::api::api_wrappers_forward! {
        download_manifest: SophonManifestProto,
        download_manifest_raw: Bytes
    }
}

#[serde_as]
#[derive(Debug, Clone, Hash, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    pub id: String,
    pub checksum: String,
    #[serde_as(as = "DisplayFromStr")]
    pub compressed_size: u64,
    #[serde_as(as = "DisplayFromStr")]
    pub uncompressed_size: u64,
}

#[derive(Debug, Clone, Hash, PartialEq, Eq, Serialize, Deserialize)]
pub struct DownloadInfo {
    pub encryption: u8,
    pub password: String,
    pub compression: u8,
    pub url_prefix: String,
    pub url_suffix: String,
}

impl DownloadInfo {
    pub fn download_url(&self, id: &str) -> String {
        format!("{}{}/{id}", self.url_prefix, self.url_suffix)
    }

    pub fn is_compressed(&self) -> bool {
        self.compression == 1
    }
}

#[serde_as]
#[derive(Debug, Clone, Hash, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestStats {
    #[serde_as(as = "DisplayFromStr")]
    pub compressed_size: u64,
    #[serde_as(as = "DisplayFromStr")]
    pub uncompressed_size: u64,
    #[serde_as(as = "DisplayFromStr")]
    pub file_count: u64,
    #[serde_as(as = "DisplayFromStr")]
    pub chunk_count: u64,
}
