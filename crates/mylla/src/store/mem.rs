use std::{
    collections::BTreeMap,
    sync::{Mutex, MutexGuard, PoisonError},
};

use ::iroh::endpoint::{RecvStream, SendStream};
use async_trait::async_trait;
use bytes::Bytes;
use iroh_blobs::store::readonly_mem::ReadonlyMemStore;
use mylla_core::id::Hash;

use super::{ContentStore, Result, StoreError, transfer};

/// A content store in memory, for tests.
#[derive(Default)]
pub struct MemStore(Mutex<BTreeMap<Hash, Bytes>>);

impl MemStore {
    fn blobs(&self) -> MutexGuard<'_, BTreeMap<Hash, Bytes>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[async_trait]
impl ContentStore for MemStore {
    async fn put(&self, blob: Bytes) -> Result<Hash> {
        let id = Hash::of(&blob);
        self.blobs().insert(id, blob);
        Ok(id)
    }

    async fn get(&self, id: Hash, max: u64) -> Result<Option<Bytes>> {
        match self.blobs().get(&id) {
            Some(blob) if blob.len() as u64 > max => Err(StoreError::TooLarge(max)),
            blob => Ok(blob.cloned()),
        }
    }

    async fn has(&self, id: Hash) -> Result<bool> {
        Ok(self.blobs().contains_key(&id))
    }

    async fn flush(&self) -> Result<()> {
        Ok(())
    }

    async fn size(&self) -> Result<u64> {
        Ok(self.blobs().values().map(|blob| blob.len() as u64).sum())
    }

    async fn serve(&self, to: SendStream, from: RecvStream) -> Result<()> {
        let request = transfer::Request::read(to, from).await?;
        let blob = self.blobs().get(&request.id()).cloned();
        match blob {
            Some(blob) => request.answer(&ReadonlyMemStore::new([blob])).await,
            None => Ok(()),
        }
    }
}
