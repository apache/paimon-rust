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

use super::*;
use paimon::resource::ResourceContext;

#[derive(Default)]
struct Host {
    limit: usize,
    used: usize,
    attempts: usize,
    released: usize,
}

unsafe extern "C" fn try_reserve(user_data: *mut c_void, bytes: usize) -> i32 {
    let mut host = (*user_data.cast::<Mutex<Host>>()).lock().unwrap();
    host.attempts += 1;
    if let Some(total) = host.used.checked_add(bytes).filter(|&n| n <= host.limit) {
        host.used = total;
        0
    } else {
        -1
    }
}

unsafe extern "C" fn release(user_data: *mut c_void, bytes: usize) {
    let mut host = (*user_data.cast::<Mutex<Host>>()).lock().unwrap();
    host.used -= bytes;
    host.released += bytes;
}

unsafe extern "C" fn destroy(user_data: *mut c_void) {
    drop(Arc::from_raw(user_data.cast::<Mutex<Host>>()));
}

fn callbacks() -> paimon_memory_pool_callbacks_v1 {
    paimon_memory_pool_callbacks_v1 {
        try_reserve: Some(try_reserve),
        release: Some(release),
        destroy: Some(destroy),
    }
}

unsafe fn create(host: &Arc<Mutex<Host>>, local_limit: usize) -> *mut paimon_resource_context {
    // Each context owns one reference to the same host. The callback table is temporary.
    let user_data = Arc::into_raw(host.clone()).cast_mut().cast();
    let result = paimon_resource_context_create_with_pool(local_limit, &callbacks(), user_data);
    assert!(result.error.is_null());
    assert!(!result.context.is_null());
    result.context
}

#[test]
fn readers_with_separate_contexts_compete_for_one_host_budget() {
    let path = "memory:/host_pool";
    let io = memory_file_io();
    setup_table_dirs(&io, path);
    let table = Table::new(
        io,
        Identifier::new("default", "test"),
        path.to_string(),
        simple_table_schema(),
        None,
    );
    write_data_rust(&table, &[make_batch(vec![1, 2], vec!["a", "b"])]);
    let host = Arc::new(Mutex::new(Host {
        limit: usize::MAX,
        ..Host::default()
    }));

    unsafe {
        let table = wrap_table(table);
        let first = create(&host, 0);
        let reader = read_stream_with_resources(table, first);
        paimon_resource_context_free(first);
        let batch = paimon_record_batch_reader_next(reader);
        assert!(batch.error.is_null());
        assert!(!batch.batch.array.is_null());
        let bytes = host.lock().unwrap().used;
        assert!(bytes > 0);
        host.lock().unwrap().limit = bytes;

        let second = create(&host, bytes);
        let blocked = read_stream_with_resources(table, second);
        let rejected = paimon_record_batch_reader_next(blocked);
        assert!(!rejected.error.is_null());
        assert_eq!(
            (*rejected.error).code,
            PaimonErrorCode::ResourceExhausted as i32
        );
        assert!(error_message(rejected.error)
            .contains(&format!("external memory pool refused {bytes} bytes")));
        paimon_error_free(rejected.error);
        paimon_record_batch_reader_free(blocked);
        assert_eq!(resource_metrics(second).peak_reserved_memory_bytes, 0);
        assert_eq!(host.lock().unwrap().used, bytes);
        assert_eq!(host.lock().unwrap().released, 0);

        // The stream holds the pool after the C handle is freed. Exported batches do not.
        assert_eq!(Arc::strong_count(&host), 3);
        paimon_record_batch_reader_free(reader);
        assert_eq!(Arc::strong_count(&host), 2);
        assert_eq!(host.lock().unwrap().used, 0);
        paimon_arrow_batch_free(batch.batch);

        // Retrying at the exact local cap also checks rollback of the rejected request.
        let retry = read_stream_with_resources(table, second);
        assert_eq!(collect_rows(retry), vec![(1, "a".into()), (2, "b".into())]);
        paimon_record_batch_reader_free(retry);
        let metrics = resource_metrics(second);
        assert_eq!(metrics.reserved_memory_bytes, 0);
        assert_eq!(metrics.peak_reserved_memory_bytes, bytes);
        paimon_resource_context_free(second);
        assert_eq!(Arc::strong_count(&host), 1);
        assert_eq!(host.lock().unwrap().released, 2 * bytes);
        assert_eq!(host.lock().unwrap().used, 0);
        unwrap_table(table);
    }
}

#[test]
fn local_limit_precedes_host_and_reservation_keeps_host_alive() {
    let host = Arc::new(Mutex::new(Host::default()));
    let mut reservation = unsafe {
        let context = create(&host, 32);
        let resources = &*(*context).inner.cast::<ResourceContext>();
        let reservation = resources.reservation();
        paimon_resource_context_free(context);
        reservation
    };
    assert_eq!(Arc::strong_count(&host), 2);
    assert!(reservation.try_grow(33).is_err());
    assert_eq!(host.lock().unwrap().attempts, 0);
    assert!(reservation.try_grow(32).is_err());
    assert_eq!(host.lock().unwrap().attempts, 1);

    // A failed growth preserves the existing charge. Raising the host limit
    // allows the same reservation to reach the full local limit.
    host.lock().unwrap().limit = 24;
    reservation.try_grow(24).unwrap();
    assert!(reservation.try_grow(8).is_err());
    assert_eq!(reservation.size(), 24);
    assert_eq!(host.lock().unwrap().used, 24);
    host.lock().unwrap().limit = 32;
    reservation.try_grow(8).unwrap();
    assert_eq!(host.lock().unwrap().used, 32);
    reservation.try_resize(20).unwrap();
    assert_eq!(host.lock().unwrap().used, 20);
    std::thread::spawn(move || drop(reservation))
        .join()
        .unwrap();
    assert_eq!(host.lock().unwrap().used, 0);
    assert_eq!(host.lock().unwrap().released, 32);
    assert_eq!(Arc::strong_count(&host), 1);
}

#[test]
fn invalid_callbacks_leave_ownership_with_the_caller() {
    let host = Arc::new(Mutex::new(Host::default()));
    let user_data = Arc::into_raw(host.clone()).cast_mut().cast();
    let mut missing_reserve = callbacks();
    missing_reserve.try_reserve = None;
    let mut missing_release = callbacks();
    missing_release.release = None;
    let mut missing_destroy = callbacks();
    missing_destroy.destroy = None;
    unsafe {
        for table in [
            ptr::null(),
            &missing_reserve,
            &missing_release,
            &missing_destroy,
        ] {
            let result = paimon_resource_context_create_with_pool(0, table, user_data);
            assert!(result.context.is_null());
            assert!(!result.error.is_null());
            assert_eq!((*result.error).code, PaimonErrorCode::InvalidInput as i32);
            paimon_error_free(result.error);
            assert_eq!(Arc::strong_count(&host), 2);
        }
        destroy(user_data);
    }
    assert_eq!(host.lock().unwrap().attempts, 0);
    assert_eq!(host.lock().unwrap().released, 0);
}
