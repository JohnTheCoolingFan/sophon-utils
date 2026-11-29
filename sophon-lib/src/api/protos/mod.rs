include!(concat!(env!("OUT_DIR"), "/protos.rs"));

impl SophonManifestProto {
    pub fn total_bytes_compressed(&self) -> u64 {
        self.assets
            .iter()
            .flat_map(|asset| &asset.asset_chunks)
            .map(|asset_chunk| asset_chunk.chunk_size)
            .sum()
    }

    pub fn total_bytes_decompressed(&self) -> u64 {
        self.assets
            .iter()
            .flat_map(|asset| &asset.asset_chunks)
            .map(|asset_chunk| asset_chunk.chunk_size_decompressed)
            .sum()
    }

    pub fn total_chunks(&self) -> u64 {
        self.assets
            .iter()
            .flat_map(|asset| &asset.asset_chunks)
            .count() as u64
    }

    pub fn total_files(&self) -> u64 {
        self.assets.len() as u64
    }

    /// Add the assets from `other` into `self`
    pub fn merge(&mut self, other: Self) {
        self.extend(other)
    }
}

impl IntoIterator for SophonManifestProto {
    type Item = SophonManifestAssetProperty;
    type IntoIter = <Vec<SophonManifestAssetProperty> as IntoIterator>::IntoIter;

    fn into_iter(self) -> Self::IntoIter {
        self.assets.into_iter()
    }
}

impl Extend<SophonManifestAssetProperty> for SophonManifestProto {
    fn extend<T: IntoIterator<Item = SophonManifestAssetProperty>>(&mut self, iter: T) {
        self.assets.extend(iter)
    }
}

impl SophonPatchProto {
    /// Add unused and patched assets from `other` into `self`
    pub fn merge(&mut self, other: Self) {
        // unused assets
        for (version, other_unused) in other.unused_assets {
            let self_unused = self.unused_assets.entry(version).or_default();
            self_unused.assets.extend(other_unused.assets);
        }
        // patched assets
        self.patch_assets.extend(other.patch_assets);
    }
}

// TODO: merge for the diffs (but be aware downlaod URLs are different)
// another TODO: merge with respect to the download/patch info containing stats
//      change the API to keep these connected when fetching protobuf manifests?
