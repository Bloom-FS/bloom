//! Glue between the core and the PG store: the inode-block source (a block of ids reserved in a transaction of its own, committed before the caller's).
use std::sync::Arc;

use bloom_fs_store::{ModelGeneration, PgStore, RecordMetadata, is_retryable};

/// The server's inode-block source on PG: one block of ids per transaction of its own (committed before the caller's).
pub struct PgBlockSource {
    pub dsn: String,
    pub schema: String,
    pub meta: Arc<RecordMetadata>,
    pub generation: ModelGeneration,
}
impl crate::fsops::InoBlockSource for PgBlockSource {
    fn reserve<'a>(
        &'a self,
        _vol: &'a str,
        n: i64,
    ) -> crate::fsops::BoxFut<'a, Result<i64, crate::error::BloomFsError>> {
        Box::pin(async move {
            let mut tries = 0u32;
            loop {
                tries += 1;
                let mut s = PgStore::connect(&self.dsn, &self.schema, Arc::clone(&self.meta), self.generation).await?;
                s.begin().await?;
                match crate::fsops::reserve_ino_block(&mut s, n).await {
                    Ok(first) => match s.commit().await {
                        Ok(()) => return Ok(first),
                        Err(e) if is_retryable(&e) && tries < 20 => continue,
                        Err(e) => return Err(e.into()),
                    },
                    Err(e) => {
                        let _ = s.rollback().await;
                        if tries < 20 && e.is_retryable() {
                            continue;
                        }
                        return Err(e);
                    }
                }
            }
        })
    }
}
