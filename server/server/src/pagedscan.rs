//! Paged scans for the background jobs (object GC, spiller). A big volume is not scanned in one transaction: a volume with 130 MB of inline chunk rows (4,300 rows of 30 kB) would make it very long
//! (one long transaction would hold its snapshot and locks). `paged_sized!` walks ALL rows of a record type, one transaction per page of `$page` rows, resuming with `RawScanStartKey::After(last primary key)`.
//! Consequence: the pages are different snapshots, so a tool built on it is exact only on a QUIET volume.
macro_rules! paged_sized {
    ($raw_db:expr, $T:ty, $page:expr) => {{
        let mut out: Vec<($T, i64)> = Vec::new();
        let mut cursor: Option<Vec<bloom_fs_store::ElementOwned>> = None;
        loop {
            let start = match &cursor {
                None => bloom_fs_store::RawScanStartKey::Beginning,
                Some(pk) => bloom_fs_store::RawScanStartKey::After(pk.clone()),
            };
            let page: Vec<($T, i64)> = $raw_db
                .run(|ldb| {
                    let start = start.clone();
                    async move {
                        Ok::<_, bloom_fs_core::error::BloomFsError>(
                            ldb.scan_raw_records_sized::<$T>(
                                &start,
                                &bloom_fs_store::RawScanEndKey::End,
                                bloom_fs_store::ScanLimit::Count($page),
                                bloom_fs_store::RecordReadMode::Snapshot,
                                bloom_fs_store::ScanProperty::Forward,
                            )
                            .await?,
                        )
                    }
                })
                .await
                .map_err(|e| e.to_string())?;
            let n = page.len();
            if let Some((last, _)) = page.last() {
                cursor = Some(bloom_fs_store::PrimaryKey::get_primary_key(last).map_err(|e| e.to_string())?);
            }
            out.extend(page);
            if n < $page {
                break;
            }
        }
        out
    }};
}
