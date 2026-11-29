fn main() {
    prost_build::Config::new()
        .btree_map(["."])
        .message_attribute(
            ".",
            "#[derive(serde::Serialize)] #[serde(rename_all=\"snake_case\")]",
        )
        .message_attribute(
            "SophonManifestProto",
            "#[doc=\"Obtained from [`ApiContextWrapper<&SophonDownloadInfo>::download_manifest`](crate::api::ApiContextWrapper::download_manifest)\"]",
        )
        .message_attribute(
            "SophonPatchProto",
            "#[doc=\"Obtained from [`ApiContextWrapper<&SophonDiff>::download_manifest`](crate::api::ApiContextWrapper::patch_manifest)\"]",
        )
        .compile_protos(
            &[
                "src/api/protos/SophonManifest.proto",
                "src/api/protos/SophonPatch.proto",
            ],
            &["src/api/protos"],
        )
        .unwrap();
}
