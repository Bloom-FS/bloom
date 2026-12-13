//! Inode id block source: reserves ids in a committed transaction of its own, see `fsops::InoBlockSource`.
use std::sync::Arc;

use bloom_fs_core::error::BloomFsError;
use bloom_fs_core::fsops::{self, BoxFut, InoBlockSource};

use crate::backend::Fleet;

pub struct FleetBlocks {
    pub fleet: Arc<Fleet>,
}

impl InoBlockSource for FleetBlocks {
    fn reserve<'a>(&'a self, vol: &'a str, n: i64) -> BoxFut<'a, Result<i64, BloomFsError>> {
        // detached: the reservation commits even if the RPC that asked for it is cancelled
        let (fleet, vol, n) = (self.fleet.clone(), vol.to_string(), n);
        Box::pin(async move {
            let t = tokio::spawn(async move {
                fleet
                    .backend()
                    .run_nested(&vol, |s| async move {
                        let mut s = s;
                        fsops::reserve_ino_block(&mut s, n).await
                    })
                    .await
            });
            t.await
                .map_err(|e| BloomFsError::Internal(format!("block reservation task failed: {e}")))?
        })
    }
}
