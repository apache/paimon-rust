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

use super::RTreePageCache;
use crate::{Error, Result};
use std::collections::HashMap;
use std::sync::Arc;

/// Block cache shared across queries using the same index.
pub(crate) struct RTreeReadContext {
    pub cache: Arc<RTreePageCache>,
}

const DEFAULT_CACHE_SIZE: usize = 128 << 20;
const DEFAULT_HIGH_PRIORITY_RATIO: f64 = 0.1;

impl Default for RTreeReadContext {
    fn default() -> Self {
        Self::new(DEFAULT_CACHE_SIZE, DEFAULT_HIGH_PRIORITY_RATIO)
    }
}

impl RTreeReadContext {
    pub fn from_options(map: &HashMap<String, String>) -> Result<Self> {
        let cache = memory_size(map, "rtree-index.cache-size", DEFAULT_CACHE_SIZE)?;
        let ratio = map.get("rtree-index.high-priority-pool-ratio").map_or(
            Ok(DEFAULT_HIGH_PRIORITY_RATIO),
            |value| {
                value
                    .parse::<f64>()
                    .ok()
                    .filter(|ratio| (0.0..1.0).contains(ratio))
                    .ok_or_else(|| Error::ConfigInvalid {
                        message: format!("Invalid rtree-index.high-priority-pool-ratio: {value}"),
                    })
            },
        )?;
        Ok(Self::new(cache, ratio))
    }

    fn new(cache_size: usize, priority_ratio: f64) -> Self {
        Self {
            cache: Arc::new(RTreePageCache::with_priority_pool(
                cache_size,
                priority_ratio,
            )),
        }
    }
}

pub(super) fn memory_size(
    map: &HashMap<String, String>,
    key: &str,
    default: usize,
) -> Result<usize> {
    map.get(key).map_or(Ok(default), |value| {
        crate::common::options::parse_memory_size(value)
            .ok()
            .and_then(|bytes| usize::try_from(bytes).ok())
            .ok_or_else(|| Error::ConfigInvalid {
                message: format!("Invalid {key}: {value}"),
            })
    })
}
