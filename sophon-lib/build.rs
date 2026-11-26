include!("src/utils/hpatchz/platform.rs");

fn main() {
    #[cfg(feature = "vendored-hpatchz")]
    {
        use base16ct::HexDisplay;
        use md5::{Digest, Md5};

        println!("cargo::rerun-if-changed={HPATCHZ_PATH}");
        let digest = Md5::digest(HPATCHZ_BINARY);
        let hpatchz_md5 = HexDisplay(digest.as_ref());
        println!("cargo::rustc-env=HPATCHZ_MD5={hpatchz_md5:x}");
    }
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
