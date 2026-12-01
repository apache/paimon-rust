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

use bytes::Bytes;
use paimon::io::FileBlockCache;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::Notify;

/// Delay the first file's footer until a later file starts reading column data.
/// A cache miss hook supplies this ordering without changing the storage backend.
#[derive(Debug)]
pub struct DelayedFirstFile {
    first_file: String,
    later_file: String,
    pub first_waited: AtomicBool,
    pub later_data_started: AtomicBool,
    pub manually_released: AtomicBool,
    pub release_first: Notify,
}

impl DelayedFirstFile {
    pub fn new(first_file: &str, later_file: &str) -> Self {
        Self {
            first_file: first_file.into(),
            later_file: later_file.into(),
            first_waited: AtomicBool::new(false),
            later_data_started: AtomicBool::new(false),
            manually_released: AtomicBool::new(false),
            release_first: Notify::new(),
        }
    }
}

#[async_trait::async_trait]
impl FileBlockCache for DelayedFirstFile {
    async fn get(&self, path: &str, range: Range<u64>) -> Option<Bytes> {
        if path.ends_with(&self.later_file) && range.start == 0 {
            self.later_data_started.store(true, Ordering::SeqCst);
            self.release_first.notify_waiters();
        }
        if path.ends_with(&self.first_file) {
            let released = self.release_first.notified();
            tokio::pin!(released);
            released.as_mut().enable();
            self.first_waited.store(true, Ordering::SeqCst);
            if !self.later_data_started.load(Ordering::SeqCst)
                && !self.manually_released.load(Ordering::SeqCst)
            {
                released.await;
            }
        }
        None
    }

    async fn put(&self, _path: &str, _offset: u64, _data: Bytes) {}
    async fn invalidate_path(&self, _path: &str) {}
    async fn invalidate_prefix(&self, _prefix: &str) {}
}
