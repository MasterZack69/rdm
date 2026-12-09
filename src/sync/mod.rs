//! `rdm sync` — mirror a remote directory listing into a local folder.
//!
//! Scanning, verification, and deletion all report through [`crate::ui`], and
//! the actual downloading is handed to [`crate::queue`], so a sync shows the
//! same live per-file board as `rdm queue start`.
//!
//! MEGA, OneDrive, Google Drive and pixeldrain shares take separate paths
//! through [`run()`]. Almost none of the HTTP machinery applies to them: there
//! is no HTML listing to scrape, no `HEAD` request to compare sizes with, and
//! no per-file URL that could become a queue item. What they do give is a
//! listing with sizes in it, which makes the whole verification phase
//! unnecessary.
//!
//! The module is laid out as:
//!
//! - `dispatch`: protocol selection.
//! - `run`: the generic HTTP mirror.
//! - `sftp`, `sftp_orphans`: SFTP metadata-based mirroring and guarded deletion.
//! - `mega`, `onedrive`, `gdrive`, `pixeldrain`: one share path each.
//! - `orphans`: what `--delete` may remove, and the empty-directory sweep.
//! - `report`: the plan sample, and the bulk-delete prompt.
//! - `paths`: turning listing entries into local paths.

mod dispatch;
mod gdrive;
mod mega;
mod onedrive;
mod orphans;
mod paths;
mod pixeldrain;
mod report;
mod run;
mod sftp;
mod sftp_orphans;

pub use dispatch::run;

#[derive(Clone, Default)]
pub struct Filter {
    pub whitelist: Option<std::collections::HashSet<String>>,
    pub blacklist: Option<std::collections::HashSet<String>>,
    pub no_folders: bool,
}

impl Filter {
    fn retain<T>(&self, files: &mut Vec<T>, filename: impl Fn(&T) -> &str) {
        if self.whitelist.is_some() || self.blacklist.is_some() {
            let total = files.len();
            files.retain(|file| self.accepts(filename(file)));
            eprintln!(
                "  🔎 Extension filters selected {} of {total} files",
                files.len()
            );
        }
    }

    fn accepts(&self, name: &str) -> bool {
        self.whitelist
            .as_ref()
            .is_none_or(|set| paths::file_has_ext(name, set))
            && !self
                .blacklist
                .as_ref()
                .is_some_and(|set| paths::file_has_ext(name, set))
    }
}

impl From<Option<std::collections::HashSet<String>>> for Filter {
    fn from(whitelist: Option<std::collections::HashSet<String>>) -> Self {
        Self {
            whitelist,
            ..Self::default()
        }
    }
}
