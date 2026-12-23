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

use std::ffi::c_void;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use paimon::resource::{MemoryPool, ResourceContext};

use crate::error::{check_non_null, paimon_error, PaimonErrorCode};
use crate::result::paimon_result_resource_context;
use crate::types::{
    paimon_memory_pool_callbacks_v1, paimon_resource_context, paimon_resource_metrics,
};

#[derive(Debug)]
struct CMemoryPool {
    try_reserve: unsafe extern "C" fn(*mut c_void, usize) -> i32,
    release: unsafe extern "C" fn(*mut c_void, usize),
    destroy: unsafe extern "C" fn(*mut c_void),
    user_data: *mut c_void,
    owns_user_data: AtomicBool,
}

// SAFETY: Only the host accesses user_data. The constructor requires that its
// callbacks support concurrent use and final destruction on any thread.
unsafe impl Send for CMemoryPool {}
unsafe impl Sync for CMemoryPool {}

impl MemoryPool for CMemoryPool {
    fn try_reserve(&self, bytes: usize) -> paimon::Result<()> {
        if unsafe { (self.try_reserve)(self.user_data, bytes) } == 0 {
            Ok(())
        } else {
            Err(paimon::Error::ResourceExhausted {
                message: format!("external memory pool refused {bytes} bytes"),
            })
        }
    }

    fn release(&self, bytes: usize) {
        unsafe { (self.release)(self.user_data, bytes) }
    }
}

impl Drop for CMemoryPool {
    fn drop(&mut self) {
        if self.owns_user_data.load(Ordering::Acquire) {
            unsafe { (self.destroy)(self.user_data) }
        }
    }
}

/// Create a reader and writer budget backed by a host pool. A positive local
/// limit is checked before calling the host. Zero skips the local limit only.
/// Host rejection rolls back local admission and returns ResourceExhausted.
///
/// The callback table is copied. Success transfers ownership of `user_data` to
/// Rust, which calls `destroy` once after the last context clone and reservation
/// are dropped. On error the caller retains ownership and no callback runs.
///
/// # Safety
/// `callbacks` must be readable for this call or null (returns InvalidInput).
/// All three functions are required. They and `user_data` must support concurrent
/// calls from any thread and remain valid through `destroy`. A null `user_data`
/// is allowed if all callbacks accept it.
#[no_mangle]
pub unsafe extern "C" fn paimon_resource_context_create_with_pool(
    memory_limit_bytes: usize,
    callbacks: *const paimon_memory_pool_callbacks_v1,
    user_data: *mut c_void,
) -> paimon_result_resource_context {
    let failure = |message: &str| paimon_result_resource_context {
        context: std::ptr::null_mut(),
        error: paimon_error::new(PaimonErrorCode::InvalidInput, message.to_owned()),
    };
    let Some(callbacks) = callbacks.as_ref() else {
        return failure("memory pool callbacks must not be null");
    };
    let (Some(try_reserve), Some(release), Some(destroy)) =
        (callbacks.try_reserve, callbacks.release, callbacks.destroy)
    else {
        return failure("memory pool callbacks must all be present");
    };
    let pool = Arc::new(CMemoryPool {
        try_reserve,
        release,
        destroy,
        user_data,
        owns_user_data: AtomicBool::new(false),
    });
    let mut builder = ResourceContext::builder().memory_pool(pool.clone());
    if memory_limit_bytes != 0 {
        builder = builder.memory_limit(memory_limit_bytes);
    }
    // The builder already holds the pool, but a failed build must leave
    // user_data with the caller.
    let result = resource_context_result(builder.build());
    if result.error.is_null() {
        pool.owns_user_data.store(true, Ordering::Release);
    }
    result
}

/// Create a shared reader and writer reservation budget in bytes.
/// Zero rejects nonempty reservations.
#[no_mangle]
pub extern "C" fn paimon_resource_context_create(
    memory_limit_bytes: usize,
) -> paimon_result_resource_context {
    resource_context_result(
        ResourceContext::builder()
            .memory_limit(memory_limit_bytes)
            .build(),
    )
}

fn resource_context_result(
    result: paimon::Result<ResourceContext>,
) -> paimon_result_resource_context {
    match result {
        Ok(resources) => paimon_result_resource_context {
            context: Box::into_raw(Box::new(paimon_resource_context {
                inner: Box::into_raw(Box::new(resources)) as *mut c_void,
            })),
            error: std::ptr::null_mut(),
        },
        Err(error) => paimon_result_resource_context {
            context: std::ptr::null_mut(),
            error: paimon_error::from_paimon(error),
        },
    }
}

/// Read current and peak reservation bytes from a shared context.
///
/// The counters are sampled independently. They are not process allocation metrics.
///
/// # Safety
/// `context` must be a valid resource context handle, or null (returns error).
/// `metrics` must point to writable storage, or be null (returns error).
#[no_mangle]
pub unsafe extern "C" fn paimon_resource_context_metrics(
    context: *const paimon_resource_context,
    metrics: *mut paimon_resource_metrics,
) -> *mut paimon_error {
    if let Err(error) = check_non_null(context, "context") {
        return error;
    }
    if let Err(error) = check_non_null(metrics, "metrics") {
        return error;
    }

    let resources = &*((*context).inner as *const ResourceContext);
    let snapshot = resources.metrics();
    *metrics = paimon_resource_metrics {
        reserved_memory_bytes: snapshot.reserved_memory_bytes,
        peak_reserved_memory_bytes: snapshot.peak_reserved_memory_bytes,
    };
    std::ptr::null_mut()
}

/// Free a resource context handle. Builders, streams, and writers retain their own clones.
///
/// # Safety
/// `context` must be a live handle from either resource context constructor, or null.
#[no_mangle]
pub unsafe extern "C" fn paimon_resource_context_free(context: *mut paimon_resource_context) {
    if !context.is_null() {
        let wrapper = Box::from_raw(context);
        if !wrapper.inner.is_null() {
            drop(Box::from_raw(wrapper.inner as *mut ResourceContext));
        }
    }
}

// Keep the existing constructor and the v1 callback ABI stable.
const _: extern "C" fn(usize) -> paimon_result_resource_context = paimon_resource_context_create;
const _: unsafe extern "C" fn(
    usize,
    *const paimon_memory_pool_callbacks_v1,
    *mut c_void,
) -> paimon_result_resource_context = paimon_resource_context_create_with_pool;
