macro_rules! hpatchz_at {
    ($path:literal) => {
        pub(crate) const HPATCHZ_BINARY: &[u8] = include_bytes!($path);
        #[allow(unused, reason = "used in build.rs")]
        pub(crate) const HPATCHZ_PATH: &str = $path;
    };
}

#[cfg(target_os = "linux")]
cfg_select! {
    // still possible to run on aarch64 with emulators using binfmts
    target_os = "linux" => {
        hpatchz_at!("external/hpatchz/hpatchz-linux-x86_64");
    }

    target_os = "windows" => {
        hpatchz_at!("external/hpatchz/hpatchz-windows-x86_64");
    }

    // apparently multi-arch, neat
    target_os = "macos" => {
        hpatchz_at!("external/hpatchz/hpatchz-macos");
    }
}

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
