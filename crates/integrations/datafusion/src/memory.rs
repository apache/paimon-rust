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

//! Connect read, write and compaction working-memory reservations to the
//! executing DataFusion task.

use std::sync::Arc;

use datafusion::execution::memory_pool::{MemoryConsumer, MemoryLimit, MemoryReservation};
use datafusion::execution::TaskContext;
use paimon::resource::{MemoryPool, ResourceContext};

#[derive(Debug)]
struct DataFusionMemoryPool {
    reservation: MemoryReservation,
    unbounded: bool,
}

impl MemoryPool for DataFusionMemoryPool {
    fn try_reserve(&self, bytes: usize) -> paimon::Result<()> {
        self.reservation
            .try_grow(bytes)
            .map_err(|error| paimon::Error::ResourceExhausted {
                message: error.to_string(),
            })
    }

    fn release(&self, bytes: usize) {
        self.reservation.shrink(bytes);
    }

    fn is_unbounded(&self) -> bool {
        self.unbounded
    }
}

pub(crate) fn reader_resources(
    context: &TaskContext,
    partition: usize,
) -> paimon::Result<ResourceContext> {
    // Register per execution, not on the reusable plan. Reader working state
    // cannot spill; downstream operators account for batches they retain.
    resources(context, format!("PaimonTableScan[{partition}]"))
}

pub(crate) fn writer_resources(context: &TaskContext) -> paimon::Result<ResourceContext> {
    resources(context, "PaimonTableWrite")
}

pub(crate) fn compact_resources(context: &TaskContext) -> paimon::Result<ResourceContext> {
    resources(context, "PaimonTableCompact")
}

fn resources(
    context: &TaskContext,
    consumer: impl Into<String>,
) -> paimon::Result<ResourceContext> {
    ResourceContext::builder()
        .memory_pool(Arc::new(pool(context, consumer)))
        .build()
}

fn pool(context: &TaskContext, consumer: impl Into<String>) -> DataFusionMemoryPool {
    let pool = context.memory_pool();
    DataFusionMemoryPool {
        unbounded: matches!(pool.memory_limit(), MemoryLimit::Infinite),
        reservation: MemoryConsumer::new(consumer)
            .with_can_spill(false)
            .register(pool),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::execution::memory_pool::{FairSpillPool, GreedyMemoryPool};
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    use datafusion::prelude::{SessionConfig, SessionContext};

    #[test]
    fn only_a_pool_without_a_limit_is_unbounded() {
        // The default runtime uses DataFusion's unbounded pool.
        assert!(pool(&SessionContext::new().task_ctx(), "test").is_unbounded());

        let limited: [Arc<dyn datafusion::execution::memory_pool::MemoryPool>; 2] = [
            Arc::new(GreedyMemoryPool::new(1024)),
            Arc::new(FairSpillPool::new(1024)),
        ];
        for memory_pool in limited {
            let runtime = RuntimeEnvBuilder::new()
                .with_memory_pool(memory_pool)
                .build_arc()
                .unwrap();
            let context = SessionContext::new_with_config_rt(SessionConfig::new(), runtime);
            assert!(!pool(&context.task_ctx(), "test").is_unbounded());
        }
    }
}
