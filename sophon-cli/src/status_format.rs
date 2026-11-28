use std::time::Duration;

use clap::ValueEnum;
use indicatif::{ProgressBar, ProgressStyle};
use sophon_lib::{
    api::schemas::{sophon_diff::SophonDiffs, sophon_manifests::SophonDownloads},
    downloader::RepairProgress,
};

use super::ndjson_messages::NdJsonMessage;
use crate::pretty_print::PrettyPrint;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum StatusFormat {
    ProgressBar,
    #[value(alias = "jsonl")]
    Ndjson,
}

impl StatusFormat {
    pub fn select_default() -> Self {
        if super::is_piped() {
            StatusFormat::Ndjson
        } else {
            StatusFormat::ProgressBar
        }
    }

    #[allow(dead_code)]
    pub fn print_msg(&self, msg: &str) {
        match self {
            Self::ProgressBar => println!("{msg}"),
            Self::Ndjson => NdJsonMessage::msg(msg).print(),
        }
    }

    pub fn into_stateful(self) -> StatusFormatStateful {
        StatusFormatStateful(match self {
            Self::ProgressBar => StatusFormatStateInner::ProgressBar(ProgressBar::new(0)),
            Self::Ndjson => StatusFormatStateInner::NdJson,
        })
    }
}

/// The inner field is explicitly private to avoid access outside of this module and make sure
/// other modules use teh generalized API.
/// If you need more `updater`s - clone the updater.
#[derive(Debug, Clone)]
pub struct StatusFormatStateful(StatusFormatStateInner);

#[derive(Debug, Clone)]
enum StatusFormatStateInner {
    ProgressBar(indicatif::ProgressBar),
    NdJson,
}

impl StatusFormatStateful {
    pub fn print_msg(&self, msg: &str) {
        match &self.0 {
            StatusFormatStateInner::ProgressBar(pb) => pb.println(msg),
            StatusFormatStateInner::NdJson => NdJsonMessage::msg(msg).print(),
        }
    }

    pub fn abort_msg(&self, msg: &str) {
        match &self.0 {
            StatusFormatStateInner::ProgressBar(pb) => pb.abandon_with_message(msg.to_owned()),
            StatusFormatStateInner::NdJson => NdJsonMessage::fail(msg).print(),
        }
    }

    pub fn is_finished(&self) -> bool {
        match &self.0 {
            StatusFormatStateInner::ProgressBar(pb) => pb.is_finished(),
            StatusFormatStateInner::NdJson => true,
        }
    }

    pub fn dl_info(&self, dl_info: &SophonDownloads) -> Result<(), String> {
        match &self.0 {
            StatusFormatStateInner::ProgressBar(_) => {
                dl_info.pretty_print(0);
                println!();

                if !dialoguer::Confirm::new()
                    .with_prompt("Proceed with download?")
                    .interact()
                    .map_err(|e| e.to_string())?
                {
                    return Err("Aborted by user".to_owned());
                }

                Ok(())
            }
            StatusFormatStateInner::NdJson => {
                NdJsonMessage::DownloadInfo(dl_info).print();
                Ok(())
            }
        }
    }

    pub fn repair_info(&self, dl_info: &SophonDownloads) -> Result<(), String> {
        match &self.0 {
            StatusFormatStateInner::ProgressBar(_) => {
                dl_info.pretty_print(0);
                println!();

                if !dialoguer::Confirm::new()
                    .with_prompt("Proceed with repair?")
                    .interact()
                    .map_err(|e| e.to_string())?
                {
                    return Err("Aborted by user".to_owned());
                }

                Ok(())
            }
            StatusFormatStateInner::NdJson => {
                NdJsonMessage::RepairInfo(dl_info).print();
                Ok(())
            }
        }
    }

    pub fn update_info(&self, upd_info: &SophonDiffs) -> Result<(), String> {
        match &self.0 {
            StatusFormatStateInner::ProgressBar(_) => {
                upd_info.pretty_print(0);
                println!();

                if !dialoguer::Confirm::new()
                    .with_prompt("Proceed with update?")
                    .interact()
                    .map_err(|e| e.to_string())?
                {
                    return Err("Aborted by user".to_owned());
                }
                Ok(())
            }
            StatusFormatStateInner::NdJson => {
                NdJsonMessage::UpdateInfo(upd_info).print();
                Ok(())
            }
        }
    }

    pub fn updater_download<'a>(
        self,
        total_download: u64,
    ) -> impl Fn(sophon_lib::downloader::Message) + Clone + Send + 'a {
        let download_style =
                ProgressStyle::default_bar()
                .template("{msg}\n{spinner} [{elapsed_precise}] [{wide_bar}] {bytes}/{total_bytes} ({bytes_per_sec}, {eta})")
                .expect("Template should be valid");

        if let StatusFormatStateInner::ProgressBar(pb) = &self.0 {
            pb.reset();
            pb.set_length(total_download);
            pb.set_style(download_style.clone());
            pb.enable_steady_tick(Duration::from_secs_f32(0.25));
        }

        move |msg| match &self.0 {
            StatusFormatStateInner::ProgressBar(progress_bar) => {
                Self::download_msg_progressbar(progress_bar, msg);
            }
            StatusFormatStateInner::NdJson => NdJsonMessage::dlmsg(msg).print(),
        }
    }

    fn download_msg_progressbar(progress_bar: &ProgressBar, msg: sophon_lib::downloader::Message) {
        match msg {
            sophon_lib::downloader::Message::DownloadProgress { progress, .. } => {
                let reset_eta = progress_bar.position() == 0;
                progress_bar.set_position(progress);
                if reset_eta {
                    progress_bar.reset_elapsed();
                    progress_bar.reset_eta();
                }
            }
            _ => {}
        }
    }

    pub fn updater_repair<'a>(
        self,
        total_files: u64,
    ) -> impl Fn(sophon_lib::downloader::RepairProgress) + Clone + 'a {
        let file_check_style = ProgressStyle::default_bar()
            .template("{msg}\n{spinner} [{elapsed_precise}] [{wide_bar}] {pos}/{len} {percent}%")
            .expect("Template should be valid");

        if let StatusFormatStateInner::ProgressBar(pb) = &self.0 {
            pb.reset();
            pb.set_length(total_files);
            pb.set_style(file_check_style.clone());
            pb.enable_steady_tick(Duration::from_secs_f32(0.25));
        }

        move |msg| match &self.0 {
            StatusFormatStateInner::ProgressBar(progress_bar) => {
                Self::repair_msg_progerssbar(progress_bar, msg);
            }
            StatusFormatStateInner::NdJson => NdJsonMessage::repmsg(msg).print(),
        }
    }

    fn repair_msg_progerssbar(
        progress_bar: &ProgressBar,
        msg: sophon_lib::downloader::RepairProgress,
    ) {
        let RepairProgress {
            checked,
            passed,
            repaired,
            total,
        } = msg;

        progress_bar.set_position(checked as u64);
        progress_bar.set_message(format!("{passed} passed, {repaired} repaired"));

        if passed == total {
            progress_bar.finish();
        }
    }

    pub fn updater_update<'a>(self) -> impl Fn(sophon_lib::updater::Message) + Clone + 'a {
        // TODO: when update has download-based progress reporting, add back the bytes and ETA
        let progress_bar_style = ProgressStyle::default_bar()
            .template("{msg}\n{spinner} [{elapsed_precise}] [{wide_bar}] {bytes_per_sec} {bytes}/{total_bytes} {percent}% {eta}")
            .expect("Template should be valid");

        if let StatusFormatStateInner::ProgressBar(pb) = &self.0 {
            pb.reset();
            // message gets overridden in regular patchign but not in predownload
            pb.set_message("Downloading update");
            pb.set_style(progress_bar_style);
            pb.enable_steady_tick(Duration::from_secs_f32(0.25));
        }

        move |msg| match &self.0 {
            StatusFormatStateInner::ProgressBar(progress_bar) => {
                Self::update_msg_progerssbar(progress_bar, msg)
            }
            StatusFormatStateInner::NdJson => NdJsonMessage::updmsg(msg).print(),
        }
    }

    fn update_msg_progerssbar(progress_bar: &ProgressBar, msg: sophon_lib::updater::Message) {
        match msg {
            sophon_lib::updater::Message::RemovingUnused { total, progress } => {
                progress_bar.set_message("Removing unused files");
                progress_bar.set_length(total);
                progress_bar.set_position(progress);
            }
            sophon_lib::updater::Message::PatchProgress { total, progress } => {
                progress_bar.set_message(format!("Patched files {progress}/{total}"));
            }
            sophon_lib::updater::Message::DownloadProgress { total, progress } => {
                progress_bar.set_length(total);
                progress_bar.set_position(progress);
            }
        }
    }
}
