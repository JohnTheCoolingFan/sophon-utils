// Platform-dependent definitions, used both at runtime and in the build script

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
        hpatchz_at!("../../../external/hpatchz/hpatchz-linux-x86_64");
    }

    target_os = "windows" => {
        hpatchz_at!("../../../external/hpatchz/hpatchz-windows-x86_64");
    }

    // apparently multi-arch, neat
    target_os = "macos" => {
        hpatchz_at!("../../../external/hpatchz/hpatchz-macos");
    }
}
