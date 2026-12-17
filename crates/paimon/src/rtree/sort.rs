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

//! External Hilbert sort for a shard of staged R-tree envelopes.

use super::format::{get_box, long, ENTRY_SIZE};
use super::{invalid, BoundingBox};
use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};
use std::fs::File;
use std::io::{self, BufReader, BufWriter, Read, Seek, Write};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tempfile::{NamedTempFile, TempDir, TempPath};
use tokio::sync::{mpsc, oneshot};

const FAN_IN: usize = 32;
const BATCH_SIZE: usize = 1024;
const HILBERT_SIZE: usize = 4;
const KEY_SIZE: usize = HILBERT_SIZE + ENTRY_SIZE;
const SIGN: u64 = 1 << 63;

/// Java sorts by Hilbert bytes, then four doubles and the row ID.
/// Each component uses big-endian byte order so the record is directly comparable.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct SortKey([u8; KEY_SIZE]);

impl SortKey {
    fn new(entry: &[u8; ENTRY_SIZE], shard: BoundingBox) -> io::Result<Self> {
        let bounds = get_box(&entry[..32])?;
        let x = grid_coordinate(bounds.min_x(), bounds.max_x(), shard.min_x(), shard.max_x());
        let y = grid_coordinate(bounds.min_y(), bounds.max_y(), shard.min_y(), shard.max_y());
        let mut key = [0; KEY_SIZE];
        key[..HILBERT_SIZE].copy_from_slice(&hilbert_index(x, y).to_be_bytes());
        key[HILBERT_SIZE..].copy_from_slice(entry);
        for coord in key[HILBERT_SIZE..HILBERT_SIZE + 32].as_chunks_mut::<8>().0 {
            // Preserve Java's Double.compare ordering, including negative zero.
            let bits = u64::from_be_bytes(*coord);
            let ordered = if bits & SIGN == 0 { bits ^ SIGN } else { !bits };
            *coord = ordered.to_be_bytes();
        }
        Ok(Self(key))
    }

    fn into_entry(mut self) -> io::Result<(BoundingBox, u64)> {
        let entry = &mut self.0[HILBERT_SIZE..];
        for coord in entry[..32].as_chunks_mut::<8>().0 {
            let ordered = u64::from_be_bytes(*coord);
            let bits = if ordered & SIGN == 0 {
                !ordered
            } else {
                ordered ^ SIGN
            };
            *coord = bits.to_be_bytes();
        }
        Ok((get_box(&entry[..32])?, long(entry, 32)))
    }
}

pub(super) struct SortedEnvelopes {
    batches: mpsc::Receiver<Vec<SortKey>>,
    pending: std::vec::IntoIter<SortKey>,
    cancelled: Arc<AtomicBool>,
    worker: Option<oneshot::Receiver<io::Result<()>>>,
}

impl SortedEnvelopes {
    pub(super) fn start(
        file: File,
        shard: BoundingBox,
        items: u64,
        budget: usize,
    ) -> io::Result<Self> {
        let (sender, batches) = mpsc::channel(1);
        let (complete, worker) = oneshot::channel();
        let cancelled = Arc::new(AtomicBool::new(false));
        let worker_cancelled = Arc::clone(&cancelled);
        // Backpressure from output must leave Tokio's blocking pool available for file I/O.
        std::thread::Builder::new()
            .name("paimon-rtree-sort".into())
            .spawn(move || {
                let result = send_batches(file, shard, items, budget, &worker_cancelled, sender);
                let _ = complete.send(result);
            })?;
        Ok(Self {
            batches,
            pending: Vec::new().into_iter(),
            cancelled,
            worker: Some(worker),
        })
    }

    pub(super) async fn next(&mut self) -> io::Result<Option<(BoundingBox, u64)>> {
        if self.pending.as_slice().is_empty() {
            let Some(batch) = self.batches.recv().await else {
                if let Some(worker) = self.worker.take() {
                    worker.await.map_err(io::Error::other)??;
                }
                return Ok(None);
            };
            self.pending = batch.into_iter();
        }
        self.pending.next().map(SortKey::into_entry).transpose()
    }
}

impl Drop for SortedEnvelopes {
    fn drop(&mut self) {
        self.cancelled.store(true, Ordering::Relaxed);
        self.batches.close();
    }
}

fn send_batches(
    file: File,
    shard: BoundingBox,
    items: u64,
    budget: usize,
    cancelled: &AtomicBool,
    sender: mpsc::Sender<Vec<SortKey>>,
) -> io::Result<()> {
    let mut pending = Vec::with_capacity(BATCH_SIZE);
    sort(file, shard, items, budget, cancelled, |key| {
        pending.push(key);
        if pending.len() == BATCH_SIZE {
            let batch = std::mem::replace(&mut pending, Vec::with_capacity(BATCH_SIZE));
            sender.blocking_send(batch).map_err(|_| interrupted())?;
        }
        Ok(())
    })?;
    if !pending.is_empty() {
        sender.blocking_send(pending).map_err(|_| interrupted())?;
    }
    Ok(())
}

fn sort(
    mut file: File,
    shard: BoundingBox,
    items: u64,
    budget: usize,
    cancelled: &AtomicBool,
    mut emit: impl FnMut(SortKey) -> io::Result<()>,
) -> io::Result<()> {
    check_cancelled(cancelled)?;
    let capacity = (budget / KEY_SIZE).min(usize::try_from(items).unwrap_or(usize::MAX));
    if capacity == 0 {
        return Err(invalid(
            "R-tree write-buffer-size cannot hold one sort record",
        ));
    }
    let mut keys = Vec::new();
    keys.try_reserve_exact(capacity).map_err(io::Error::other)?;
    file.rewind()?;
    let mut input = BufReader::with_capacity(64 << 10, file);
    let mut runs: Option<SpillRuns> = None;
    let mut entry = [0; ENTRY_SIZE];
    for _ in 0..items {
        check_cancelled(cancelled)?;
        if keys.len() == capacity {
            if runs.is_none() {
                runs = Some(SpillRuns::new()?);
            }
            runs.as_mut().unwrap().spill(&mut keys, cancelled)?;
        }
        input.read_exact(&mut entry)?;
        keys.push(SortKey::new(&entry, shard)?);
    }
    // The final spill/merge no longer needs the envelope spool.
    drop(input);
    if let Some(mut runs) = runs {
        runs.spill(&mut keys, cancelled)?;
        drop(keys);
        return runs.finish(cancelled, emit);
    }
    check_cancelled(cancelled)?;
    keys.sort_unstable();
    for key in keys {
        check_cancelled(cancelled)?;
        emit(key)?;
    }
    Ok(())
}

struct SpillRuns {
    levels: Vec<Vec<TempPath>>,
    directory: TempDir,
}

impl SpillRuns {
    fn new() -> io::Result<Self> {
        let mut directory = tempfile::Builder::new();
        directory.prefix("paimon-rtree-sort-");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            directory.permissions(std::fs::Permissions::from_mode(0o700));
        }
        Ok(Self {
            levels: Vec::new(),
            directory: directory.tempdir()?,
        })
    }

    fn spill(&mut self, keys: &mut Vec<SortKey>, cancelled: &AtomicBool) -> io::Result<()> {
        check_cancelled(cancelled)?;
        keys.sort_unstable();
        let mut file = NamedTempFile::new_in(self.directory.path())?;
        {
            let mut writer = BufWriter::new(file.as_file_mut());
            for key in keys.drain(..) {
                check_cancelled(cancelled)?;
                writer.write_all(&key.0)?;
            }
            writer.flush()?;
        }
        let mut run = file.into_temp_path();
        // Compact tiers only when they overflow. Normal shards keep their initial runs.
        for level in &mut self.levels {
            if level.len() < FAN_IN {
                level.push(run);
                return Ok(());
            }
            let merged = merge_to_run(self.directory.path(), std::mem::take(level), cancelled)?;
            level.push(run);
            run = merged;
        }
        self.levels.push(vec![run]);
        Ok(())
    }

    fn finish(
        self,
        cancelled: &AtomicBool,
        emit: impl FnMut(SortKey) -> io::Result<()>,
    ) -> io::Result<()> {
        let Self { levels, directory } = self;
        let mut runs: VecDeque<_> = levels.into_iter().flatten().collect();
        while runs.len() > FAN_IN {
            let count = (runs.len() - FAN_IN + 1).min(FAN_IN);
            let merged = merge_to_run(directory.path(), runs.drain(..count).collect(), cancelled)?;
            runs.push_back(merged);
        }
        // Stream the last merge into the page writer instead of writing another full run.
        merge_runs(runs.make_contiguous(), cancelled, emit)
    }
}

fn merge_to_run(
    directory: &Path,
    runs: Vec<TempPath>,
    cancelled: &AtomicBool,
) -> io::Result<TempPath> {
    let mut file = NamedTempFile::new_in(directory)?;
    {
        let mut writer = BufWriter::new(file.as_file_mut());
        merge_runs(&runs, cancelled, |key| writer.write_all(&key.0))?;
        writer.flush()?;
    }
    Ok(file.into_temp_path())
}

fn merge_runs(
    runs: &[TempPath],
    cancelled: &AtomicBool,
    mut emit: impl FnMut(SortKey) -> io::Result<()>,
) -> io::Result<()> {
    check_cancelled(cancelled)?;
    let mut readers = Vec::with_capacity(runs.len());
    let mut heap = BinaryHeap::with_capacity(runs.len());
    for (index, path) in runs.iter().enumerate() {
        let mut input = BufReader::new(File::open(path)?);
        if let Some(key) = read_key(&mut input)? {
            heap.push(Reverse((key, index)));
        }
        readers.push(input);
    }
    while let Some(Reverse((key, index))) = heap.pop() {
        check_cancelled(cancelled)?;
        emit(key)?;
        if let Some(next) = read_key(&mut readers[index])? {
            heap.push(Reverse((next, index)));
        }
    }
    Ok(())
}

fn read_key(input: &mut BufReader<File>) -> io::Result<Option<SortKey>> {
    let mut key = [0; KEY_SIZE];
    if input.read(&mut key[..1])? == 0 {
        return Ok(None);
    }
    input.read_exact(&mut key[1..])?;
    Ok(Some(SortKey(key)))
}

fn check_cancelled(cancelled: &AtomicBool) -> io::Result<()> {
    if cancelled.load(Ordering::Relaxed) {
        return Err(interrupted());
    }
    Ok(())
}

fn interrupted() -> io::Error {
    io::Error::new(io::ErrorKind::Interrupted, "R-tree sort cancelled")
}

fn grid_coordinate(min: f64, max: f64, range_min: f64, range_max: f64) -> u32 {
    if range_min == range_max {
        return 0;
    }
    let span = max - min;
    let center = if span.is_finite() {
        min + span / 2.0
    } else {
        min / 2.0 + max / 2.0
    };
    let range_span = range_max - range_min;
    let fraction = if range_span.is_finite() {
        (center - range_min) / range_span
    } else {
        (center / 2.0 - range_min / 2.0) / (range_max / 2.0 - range_min / 2.0)
    };
    (fraction * 65535.0).round().clamp(0.0, 65535.0) as u32
}

// Skilling's axes-to-transpose transform, matching HilbertCurve.bits(16).dimensions(2).
fn hilbert_index(x: u32, y: u32) -> u32 {
    let mut axes = [x, y];
    let mut q = 1 << 15;
    while q > 1 {
        let p = q - 1;
        for i in 0..2 {
            if axes[i] & q != 0 {
                axes[0] ^= p;
            } else {
                let t = (axes[0] ^ axes[i]) & p;
                axes[0] ^= t;
                axes[i] ^= t;
            }
        }
        q >>= 1;
    }
    axes[1] ^= axes[0];
    let mut t = 0;
    q = 1 << 15;
    while q > 1 {
        if axes[1] & q != 0 {
            t ^= q - 1;
        }
        q >>= 1;
    }
    axes[0] ^= t;
    axes[1] ^= t;
    let mut result = 0;
    for bit in (0..16).rev() {
        result = (result << 1) | ((axes[0] >> bit) & 1);
        result = (result << 1) | ((axes[1] >> bit) & 1);
    }
    result
}

#[cfg(test)]
mod tests {
    use super::super::format::put_box;
    use super::*;

    fn stage(x: f64, id: u64) -> [u8; ENTRY_SIZE] {
        let mut entry = [0; ENTRY_SIZE];
        put_box(&mut entry[..32], BoundingBox::new(x, 0.0, x, 0.0).unwrap());
        entry[32..].copy_from_slice(&id.to_be_bytes());
        entry
    }

    #[test]
    fn hilbert_ties_use_java_double_and_row_id_order() {
        let shard = BoundingBox::new(-0.0, 0.0, 0.0, 0.0).unwrap();
        let mut keys = [(0.0, 1), (-0.0, 2), (-0.0, 0)]
            .map(|(x, id)| SortKey::new(&stage(x, id), shard).unwrap());
        keys.sort_unstable();
        let entries = keys.map(|key| {
            let (bounds, id) = key.into_entry().unwrap();
            (bounds.min_x().to_bits(), id)
        });
        assert_eq!(entries, [(SIGN, 0), (SIGN, 2), (0, 1)]);
    }

    #[test]
    fn spilling_past_fan_in_preserves_sorted_output() {
        let count = (3 * FAN_IN) as u64;
        let shard = BoundingBox::new(0.0, 0.0, count as f64, 0.0).unwrap();
        let mut spool = tempfile::tempfile().unwrap();
        let entries: Vec<_> = (0..count).rev().map(|id| stage(id as f64, id)).collect();
        for entry in &entries {
            spool.write_all(entry).unwrap();
        }
        let mut expected: Vec<_> = entries
            .iter()
            .map(|entry| SortKey::new(entry, shard).unwrap())
            .collect();
        expected.sort_unstable();

        let mut actual = Vec::new();
        sort(
            spool,
            shard,
            count,
            KEY_SIZE,
            &AtomicBool::new(false),
            |row| {
                actual.push(row);
                Ok(())
            },
        )
        .unwrap();
        assert!(expected == actual);
    }

    #[test]
    fn final_merge_streams_original_runs_and_cleans_up_on_cancellation() {
        let cancelled = AtomicBool::new(false);
        let mut runs = SpillRuns::new().unwrap();
        let shard = BoundingBox::new(0.0, 0.0, 1.0, 0.0).unwrap();
        for row_id in 0..FAN_IN as u64 {
            let mut run = vec![SortKey::new(&stage(0.0, row_id), shard).unwrap()];
            runs.spill(&mut run, &cancelled).unwrap();
        }
        let directory = runs.directory.path().to_owned();
        let mut emits = 0;
        let error = runs
            .finish(&cancelled, |_| {
                assert_eq!(std::fs::read_dir(&directory)?.count(), FAN_IN);
                emits += 1;
                cancelled.store(true, Ordering::Relaxed);
                Ok(())
            })
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Interrupted);
        assert_eq!(emits, 1);
        assert!(!directory.exists());
    }

    #[test]
    fn backpressure_leaves_the_blocking_pool_free_and_drop_stops_the_sort() {
        let items = (BATCH_SIZE * 3 + 1) as u64;
        let mut spool = tempfile::tempfile().unwrap();
        for id in (0..items).rev() {
            spool.write_all(&stage(0.0, id)).unwrap();
        }
        let shard = BoundingBox::new(0.0, 0.0, 0.0, 0.0).unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_time()
            .build()
            .unwrap();
        runtime.block_on(async {
            let mut rows =
                SortedEnvelopes::start(spool, shard, items, BATCH_SIZE * KEY_SIZE).unwrap();
            assert_eq!(rows.next().await.unwrap().unwrap().1, 0);
            let timeout = std::time::Duration::from_secs(5);
            tokio::time::timeout(timeout, tokio::task::spawn_blocking(|| ()))
                .await
                .expect("blocked sort output must leave the blocking pool free")
                .unwrap();

            let worker = rows.worker.take().unwrap();
            drop(rows);
            let error = tokio::time::timeout(timeout, worker)
                .await
                .expect("cancelled sort worker must return")
                .unwrap()
                .unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::Interrupted);
        });
    }
}
