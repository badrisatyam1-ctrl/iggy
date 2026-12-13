// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Local files participate in the same reads, admission and eviction as objects.
//! An active tail can change while a read waits, so only its committed bytes
//! are returned and none of its short block is retained.

use std::ops::Range;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use iggy_object_store::ObjectPrefix;
use server_common::disk_io::{BLOCK_SIZE, DataFile, DiskIo, covering_extent};
use server_common::iobuf::{Frozen, IOV_MAX, Owned};
use tracing::warn;

use super::{
    AheadFetch, BlockSource, FetchKind, Flight, NextSegment, OWN_STORE, ObjectId, ObjectName,
    ReadCache, ReadOwner, RunOutcome, assemble,
};
use crate::poll_plan::DiskFault;
use crate::remote_segments::ReadPolicy;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct LocalSegmentId(u64);

impl Default for LocalSegmentId {
    fn default() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

/// A snapshot of one committed end. A path can name another segment after
/// an install, even at the same offset.
#[derive(Debug, Clone, Copy, Default)]
pub struct LocalSegment {
    identity: LocalSegmentId,
    committed: u64,
    sealed: bool,
}

impl LocalSegment {
    pub(crate) const fn new(identity: LocalSegmentId, committed: u64, sealed: bool) -> Self {
        Self {
            identity,
            committed,
            sealed,
        }
    }

    pub(super) const fn object(self) -> ObjectId {
        ObjectId {
            store: OWN_STORE,
            owner: 0,
            name: ObjectName::Local {
                identity: self.identity,
                sealed: self.sealed,
            },
            end: Some(self.committed),
        }
    }
}

struct Cached {
    cache: Rc<ReadCache>,
    prefix: ObjectPrefix,
    segment: LocalSegment,
    policy: ReadPolicy,
}

/// A poll's read-only handle. Bulk scans and buffered nodes bypass the cache.
pub struct LocalFile {
    file: DataFile,
    cached: Option<Cached>,
}

impl LocalFile {
    pub(crate) fn new(
        file: DataFile,
        cache: Option<Rc<ReadCache>>,
        prefix: ObjectPrefix,
        segment: LocalSegment,
        policy: ReadPolicy,
    ) -> Self {
        Self {
            file,
            cached: cache.map(|cache| Cached {
                cache,
                prefix,
                segment,
                policy,
            }),
        }
    }

    pub(crate) const fn uncached(file: DataFile) -> Self {
        Self { file, cached: None }
    }

    pub(crate) async fn read_range(
        &self,
        offset: u64,
        length: usize,
    ) -> Result<Frozen<BLOCK_SIZE>, DiskFault> {
        self.read(offset, length, None, None).await
    }

    pub(crate) async fn read(
        &self,
        offset: u64,
        length: usize,
        next: Option<NextSegment<'_>>,
        poll_offset: Option<u64>,
    ) -> Result<Frozen<BLOCK_SIZE>, DiskFault> {
        let Some(Cached {
            cache,
            prefix,
            segment,
            policy,
        }) = &self.cached
        else {
            return self.read_file(offset, length).await;
        };
        let end = offset
            .checked_add(length as u64)
            .filter(|end| *end <= segment.committed)
            .ok_or(DiskFault::Unreadable)?;
        let settings = policy.current();
        if settings.left_shard() {
            return Err(DiskFault::Retryable);
        }
        let owner = ReadOwner {
            store: OWN_STORE,
            prefix: *prefix,
        };
        let reading = cache
            .keeps_fetched()
            .then(|| cache.reading(owner, &settings))
            .flatten();
        if let Some(reading) = reading
            && (segment.sealed
                || offset / cache.block_bytes < segment.committed / cache.block_bytes)
        {
            let range = offset..end;
            let source = BlockSource::Local(&self.file);
            let object = segment.object();
            if let Some(bytes) = cache.cached(&reading, object, source, &range, next, poll_offset) {
                return Ok(bytes);
            }
            let held = cache
                .blocks(reading, object, source, &range, next, poll_offset)
                .await?;
            return assemble(&held.blocks, held.first, cache.block_bytes, &range)
                .map_err(|_| DiskFault::Unreadable);
        }
        let (_, _, extent) = covering_extent(offset, length).map_err(|_| DiskFault::Unreadable)?;
        let _permit = cache.demand.acquire(extent).await;
        let bytes = self.read_file(offset, length).await?;
        let mut counted = cache.counted.get();
        counted.local_bypass_bytes += length as u64;
        cache.counted.set(counted);
        Ok(bytes)
    }

    pub(crate) fn forget(&self, offset: u64, length: usize) {
        let Some(Cached { cache, segment, .. }) = &self.cached else {
            return;
        };
        let object = segment.object();
        let range = offset..offset.saturating_add(length as u64);
        let Some(blocks) = object.blocks_of(&range, cache.block_bytes) else {
            return;
        };
        let mut held = cache.cache.borrow_mut();
        for index in blocks {
            held.remove(&object.block(index, cache.block_bytes));
        }
    }

    async fn read_file(&self, offset: u64, length: usize) -> Result<Frozen<BLOCK_SIZE>, DiskFault> {
        self.file.read_range(offset, length).await.map_err(|error| {
            warn!(target: "iggy.partitions.diag", plane = "partitions", offset, length, %error, "local segment read failed");
            DiskFault::Retryable
        })
    }
}

impl Flight {
    pub(super) async fn fetch_local(self, source: LocalSource) -> RunOutcome {
        let super::Fetched::Blocks(run) = &self.fetched else {
            return Err(DiskFault::Unreadable);
        };
        let block_bytes = self.cache.block_bytes;
        let range = self.object.bytes_of(run, block_bytes);
        let budget = match self.kind {
            FetchKind::Demand => &self.cache.demand,
            FetchKind::Ahead => &self.cache.speculative,
        };
        let size = usize::try_from(range.end - range.start)
            .ok()
            .and_then(|size| size.checked_next_multiple_of(BLOCK_SIZE))
            .ok_or(DiskFault::Unreadable)?;
        let _permit = budget.acquire(size).await;
        if self.reading.left_shard()
            || (self.kind == FetchKind::Ahead
                && !self
                    .cache
                    .wants_ahead(self.fetched.keys(self.object, block_bytes)))
        {
            return Err(DiskFault::Retryable);
        }
        let file = match source {
            LocalSource::Open(file) => file,
            LocalSource::Next(path) => DataFile::open(path, DiskIo::Direct)
                .await
                .map_err(|_| DiskFault::Retryable)?,
        };
        if self.kind == FetchKind::Ahead {
            let mut ahead = self.cache.fetching_ahead.borrow_mut();
            for key in self.fetched.keys(self.object, block_bytes) {
                if let Some(slot) = ahead.get_mut(&key) {
                    *slot = AheadFetch::Submitted;
                }
            }
        }
        let blocks = read_blocks(&file, range, block_bytes).await?;
        self.cache.keep(
            self.kind,
            &self.reading,
            self.object,
            &self.fetched,
            &blocks,
        );
        Ok(blocks)
    }
}

pub(super) enum LocalSource {
    Open(DataFile),
    Next(String),
}

async fn read_blocks(file: &DataFile, range: Range<u64>, block_bytes: u64) -> RunOutcome {
    let count = (range.end - range.start).div_ceil(block_bytes);
    let mut blocks = Vec::with_capacity(usize::try_from(count).map_err(|_| DiskFault::Unreadable)?);
    let mut offset = range.start;
    while offset < range.end {
        let remaining = (range.end - offset).div_ceil(block_bytes);
        let width = remaining.min(IOV_MAX as u64);
        let mut buffers =
            Vec::with_capacity(usize::try_from(width).map_err(|_| DiskFault::Unreadable)?);
        let start = offset;
        for _ in 0..width {
            let logical = block_bytes.min(range.end - offset);
            let capacity = usize::try_from(logical)
                .map_err(|_| DiskFault::Unreadable)?
                .next_multiple_of(BLOCK_SIZE);
            // compio builds readv's iovecs from initialized slices.
            buffers.push(Owned::zeroed(capacity));
            offset += logical;
        }
        let (read, buffers) = file.read_vectored_at(start, buffers).await.map_err(|error| {
            warn!(target: "iggy.partitions.diag", plane = "partitions", start, %error, "direct segment read failed");
            DiskFault::Retryable
        })?;
        if (read as u64) < offset - start {
            warn!(target: "iggy.partitions.diag", plane = "partitions", start, read, required = offset - start, "short direct segment read");
            return Err(DiskFault::Retryable);
        }
        for (index, buffer) in (0..).zip(buffers) {
            let at = start + index * block_bytes;
            let logical = usize::try_from(block_bytes.min(range.end - at))
                .map_err(|_| DiskFault::Unreadable)?;
            if buffer.as_slice().len() < logical {
                return Err(DiskFault::Retryable);
            }
            blocks.push(Bytes::from_owner(buffer).slice(..logical));
        }
    }
    Ok(blocks)
}
