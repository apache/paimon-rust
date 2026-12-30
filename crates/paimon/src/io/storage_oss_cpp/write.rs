// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::*;

#[repr(C)]
struct Part {
    number: u32,
    etag: *const c_char,
}

type Str = *const c_char;
type Handle = *mut c_void;
type Output = *mut *mut c_char;
type Failure = *mut NativeError;

pub(super) struct WriteApi {
    put: unsafe extern "C" fn(Handle, Str, Str, *const u8, usize, u8, Failure) -> i32,
    initiate: unsafe extern "C" fn(Handle, Str, Str, u8, Output, Failure) -> i32,
    upload:
        unsafe extern "C" fn(Handle, Str, Str, Str, u32, *const u8, usize, Output, Failure) -> i32,
    complete: unsafe extern "C" fn(Handle, Str, Str, Str, *const Part, usize, u8, Failure) -> i32,
    abort: unsafe extern "C" fn(Handle, Str, Str, Str, Failure) -> i32,
    delete: unsafe extern "C" fn(Handle, Str, Str, Failure) -> i32,
    copy: unsafe extern "C" fn(Handle, Str, Str, Str, u8, Failure) -> i32,
}

impl WriteApi {
    pub(super) unsafe fn load(library: &Library) -> std::result::Result<Self, libloading::Error> {
        // SAFETY: The v3 bridge exports these signatures from bridge.h. Api
        // retains the library until all synchronous requests have returned.
        Ok(unsafe {
            Self {
                put: *library.get(b"oss_cpp_bridge_put\0")?,
                initiate: *library.get(b"oss_cpp_bridge_initiate\0")?,
                upload: *library.get(b"oss_cpp_bridge_upload\0")?,
                complete: *library.get(b"oss_cpp_bridge_complete\0")?,
                abort: *library.get(b"oss_cpp_bridge_abort\0")?,
                delete: *library.get(b"oss_cpp_bridge_delete\0")?,
                copy: *library.get(b"oss_cpp_bridge_copy\0")?,
            }
        })
    }
}

impl Client {
    fn writes(&self) -> Result<&WriteApi> {
        self.api.write.as_ref().ok_or_else(|| {
            Error::new(
                ErrorKind::Unsupported,
                "OSS writes require a rebuilt OSS C++ bridge (ABI v3)",
            )
        })
    }

    fn take_string(&self, value: *mut c_char) -> Result<String> {
        if value.is_null() {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "Missing OSS C++ response string",
            ));
        }
        let s = native_string(value);
        // SAFETY: The bridge transfers ownership of each successful output.
        unsafe { (self.api.free_string)(value) };
        Ok(s)
    }
}

impl oss_native::ObjectClient for Client {
    type Parts = ();

    fn put(&self, key: &str, body: &[u8], exclusive: bool) -> Result<()> {
        let mut error = NativeError::default();
        // The SDK borrows body only for the duration of this blocking call.
        let status = unsafe {
            (self.writes()?.put)(
                self.pointer,
                self.bucket.as_ptr(),
                cstring(key)?.as_ptr(),
                body.as_ptr(),
                body.len(),
                exclusive.into(),
                &mut error,
            )
        };
        error.check_write(status, exclusive)
    }

    fn initiate(&self, key: &str, exclusive: bool) -> Result<String> {
        let mut id = std::ptr::null_mut();
        let mut error = NativeError::default();
        let status = unsafe {
            (self.writes()?.initiate)(
                self.pointer,
                self.bucket.as_ptr(),
                cstring(key)?.as_ptr(),
                exclusive.into(),
                &mut id,
                &mut error,
            )
        };
        error.check_write(status, exclusive)?;
        self.take_string(id)
    }

    fn upload(&self, key: &str, id: &str, number: usize, body: &[u8], _: &()) -> Result<String> {
        let mut etag = std::ptr::null_mut();
        let mut error = NativeError::default();
        let status = unsafe {
            (self.writes()?.upload)(
                self.pointer,
                self.bucket.as_ptr(),
                cstring(key)?.as_ptr(),
                cstring(id)?.as_ptr(),
                number as u32,
                body.as_ptr(),
                body.len(),
                &mut etag,
                &mut error,
            )
        };
        error.check(status)?;
        self.take_string(etag)
    }

    fn complete(
        &self,
        key: &str,
        id: &str,
        parts: &[oio::MultipartPart],
        _: &(),
        exclusive: bool,
    ) -> Result<()> {
        let etags = parts
            .iter()
            .map(|part| cstring(&part.etag))
            .collect::<Result<Vec<_>>>()?;
        let native = parts
            .iter()
            .zip(&etags)
            .map(|(part, etag)| Part {
                number: part.part_number as u32,
                etag: etag.as_ptr(),
            })
            .collect::<Vec<_>>();
        let mut error = NativeError::default();
        // SAFETY: Both the part array and its backing ETags outlive the call.
        let status = unsafe {
            (self.writes()?.complete)(
                self.pointer,
                self.bucket.as_ptr(),
                cstring(key)?.as_ptr(),
                cstring(id)?.as_ptr(),
                native.as_ptr(),
                native.len(),
                exclusive.into(),
                &mut error,
            )
        };
        error.check_write(status, exclusive)
    }

    fn abort(&self, key: &str, id: &str) -> Result<()> {
        let mut error = NativeError::default();
        let status = unsafe {
            (self.writes()?.abort)(
                self.pointer,
                self.bucket.as_ptr(),
                cstring(key)?.as_ptr(),
                cstring(id)?.as_ptr(),
                &mut error,
            )
        };
        error.check(status)
    }

    fn delete(&self, key: &str) -> Result<()> {
        let mut error = NativeError::default();
        let status = unsafe {
            (self.writes()?.delete)(
                self.pointer,
                self.bucket.as_ptr(),
                cstring(key)?.as_ptr(),
                &mut error,
            )
        };
        error.check(status)
    }
}

impl Client {
    pub(super) fn copy(&self, from: &str, to: &str, exclusive: bool) -> Result<()> {
        let mut error = NativeError::default();
        let status = unsafe {
            (self.writes()?.copy)(
                self.pointer,
                self.bucket.as_ptr(),
                cstring(from)?.as_ptr(),
                cstring(to)?.as_ptr(),
                exclusive.into(),
                &mut error,
            )
        };
        error.check_write(status, exclusive)
    }
}
