use serde::{Deserialize, Serialize};
use serde_with::{DisplayFromStr, serde_as};

use crate::{
    GameEdition,
    api::{
        ApiContextWrapper,
        schemas::{
            game_branches::{GameBranches, GameBranchesIter},
            sophon_diff::SophonDiffs,
            sophon_manifests::SophonDownloads,
        },
    },
    utils::version::Version,
};

/// See also methods on [`ApiContextWrapper<&GameBranches>`] and [`ApiContextWrapper<&PackageInfo>`]
#[serde_as]
#[derive(Debug, Clone, Hash, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackageInfo {
    pub package_id: String,
    pub branch: String,
    pub password: String,
    #[serde_as(as = "DisplayFromStr")]
    pub tag: Version,
    pub diff_tags: Vec<String>,
    pub categories: Vec<PackageCategory>,
    pub required_client_version: String,
}

#[derive(Debug)]
pub struct PackageIter<'a, 'b> {
    pub(crate) branches_iter: GameBranchesIter<'a, 'b>,
    pub(crate) predownload: bool,
}

impl<'a, 'b> Iterator for PackageIter<'a, 'b> {
    type Item = &'b PackageInfo;

    fn next(&mut self) -> Option<Self::Item> {
        self.branches_iter.find_map(|branch_info| {
            if self.predownload {
                branch_info.pre_download.as_ref()
            } else {
                branch_info.main.as_ref()
            }
        })
    }
}

impl PackageInfo {
    fn downloads_url(&self, edition: &GameEdition) -> String {
        format!(
            "{}/downloader/sophon_chunk/api/getBuild?branch={}&password={}&package_id={}&tag={}",
            edition.api_host(),
            self.branch,
            self.password,
            self.package_id,
            self.tag
        )
    }

    fn diffs_url(&self, edition: &GameEdition) -> String {
        format!(
            "{}/downloader/sophon_chunk/api/getPatchBuild?branch={}&password={}&package_id={}&tag={}",
            edition.api_host(),
            self.branch,
            self.password,
            self.package_id,
            self.tag
        )
    }
}

#[derive(Debug, Clone, Hash, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackageCategory {
    pub category_id: String,
    pub matching_field: String,
    #[serde(rename = "type")]
    pub category_type: String,
    pub scenarios: Vec<String>,
}

impl<'ctx> ApiContextWrapper<'ctx, &PackageInfo> {
    fn downloads_url(&self) -> String {
        self.value.downloads_url(&self.ctx.edition)
    }

    fn diffs_url(&self) -> String {
        self.value.diffs_url(&self.ctx.edition)
    }

    crate::api::api_wrapper_methods! {
        downloads(get, url = downloads_url()) -> SophonDownloads,
        downloads_raw(get, raw, url = downloads_url()) -> String,
        diffs(post, url = diffs_url()) -> SophonDiffs,
        diffs_raw(post, url = diffs_url()) -> String
    }
}

impl<'ctx, 'b> ApiContextWrapper<'ctx, &'b GameBranches> {
    pub fn package_latest(
        &self,
        id_or_biz: &str,
        predownload: bool,
    ) -> Option<ApiContextWrapper<'ctx, &'b PackageInfo>> {
        self.map(|branches| branches.get_package_by_id_or_biz_latest(id_or_biz, predownload))
            .into()
    }

    pub fn package_version(
        &self,
        id_or_biz: &str,
        version: &str,
        predownload: bool,
    ) -> Option<ApiContextWrapper<'ctx, &'b PackageInfo>> {
        self.map(|branches| {
            branches
                .get_packages_by_id_or_biz(id_or_biz, Some(version), predownload)
                .next()
        })
        .into()
    }

    pub fn package_latest_or_version(
        &self,
        id_or_biz: &str,
        version: Option<&str>,
        predownload: bool,
    ) -> Option<ApiContextWrapper<'ctx, &'b PackageInfo>> {
        version
            .map(|version| self.package_version(id_or_biz, version, predownload))
            .unwrap_or_else(|| self.package_latest(id_or_biz, predownload))
    }

    pub fn packages_iter<'a>(
        &self,
        id_or_biz: &'a str,
        version: Option<&'a str>,
        predownload: bool,
    ) -> ApiContextWrapper<'ctx, PackageIter<'a, 'b>> {
        self.map(|branches| branches.get_packages_by_id_or_biz(id_or_biz, version, predownload))
    }
}

impl<'ctx, 'b> ApiContextWrapper<'ctx, GameBranches> {
    pub fn package_latest(
        &'b self,
        id_or_biz: &str,
        predownload: bool,
    ) -> Option<ApiContextWrapper<'ctx, &'b PackageInfo>> {
        self.as_ref().package_latest(id_or_biz, predownload)
    }

    pub fn package_version(
        &'b self,
        id_or_biz: &str,
        version: &str,
        predownload: bool,
    ) -> Option<ApiContextWrapper<'ctx, &'b PackageInfo>> {
        self.as_ref()
            .package_version(id_or_biz, version, predownload)
    }

    pub fn package_latest_or_version(
        &'b self,
        id_or_biz: &str,
        version: Option<&str>,
        predownload: bool,
    ) -> Option<ApiContextWrapper<'ctx, &'b PackageInfo>> {
        self.as_ref()
            .package_latest_or_version(id_or_biz, version, predownload)
    }

    pub fn packages_iter<'a>(
        &'b self,
        id_or_biz: &'a str,
        version: Option<&'a str>,
        predownload: bool,
    ) -> ApiContextWrapper<'ctx, PackageIter<'a, 'b>> {
        self.as_ref().packages_iter(id_or_biz, version, predownload)
    }
}
