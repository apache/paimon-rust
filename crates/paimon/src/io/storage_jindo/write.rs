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
use opendal::{Error, Result};

type Str = *const c_char;
type Put = unsafe extern "C" fn(JdoPtr, Str, Str, i64, JdoPtr) -> i64;
type Object = unsafe extern "C" fn(JdoPtr, Str, JdoPtr) -> JdoPtr;
type Upload = unsafe extern "C" fn(JdoPtr, Str, Str, i64, Str, i64, JdoPtr) -> JdoPtr;
type Complete = unsafe extern "C" fn(JdoPtr, Str, Str, JdoPtr, JdoPtr) -> JdoPtr;
type Abort = unsafe extern "C" fn(JdoPtr, Str, *mut c_char, JdoPtr) -> bool;
type Free = unsafe extern "C" fn(JdoPtr);
type CreateParts = unsafe extern "C" fn() -> JdoPtr;
type AppendPart = unsafe extern "C" fn(JdoPtr, JdoPtr);

unsafe extern "C" {
    fn paimon_jindo_put(
        put: Put,
        handle: JdoPtr,
        key: Str,
        body: Str,
        size: i64,
        options: JdoPtr,
    ) -> bool;
    fn paimon_jindo_object(op: Object, handle: JdoPtr, key: Str, options: JdoPtr) -> JdoPtr;
    fn paimon_jindo_upload(
        upload: Upload,
        handle: JdoPtr,
        key: Str,
        id: Str,
        number: i64,
        body: Str,
        size: i64,
    ) -> JdoPtr;
    fn paimon_jindo_complete(
        complete: Complete,
        create: CreateParts,
        append: AppendPart,
        free: Free,
        handle: JdoPtr,
        key: Str,
        id: Str,
        parts: *const JdoPtr,
        count: usize,
        options: JdoPtr,
    ) -> JdoPtr;
    fn paimon_jindo_abort(abort: Abort, handle: JdoPtr, key: Str, id: *mut c_char) -> bool;
}

pub(super) struct WriteApi {
    put: Put,
    initiate: Object,
    upload_id: unsafe extern "C" fn(JdoPtr) -> Str,
    free_initiate: Free,
    upload: Upload,
    etag: unsafe extern "C" fn(JdoPtr) -> Str,
    free_part: Free,
    create_parts: CreateParts,
    append_part: AppendPart,
    free_parts: Free,
    complete: Complete,
    complete_etag: unsafe extern "C" fn(JdoPtr) -> Str,
    free_complete: Free,
    abort: Abort,
    delete: Object,
    free_delete: Free,
}

impl WriteApi {
    pub(super) unsafe fn load(library: &Library) -> Option<Self> {
        // SAFETY: Signatures follow jdo_api.h and the corresponding result
        // headers. JindoApi keeps the library loaded for the process lifetime.
        Some(unsafe {
            Self {
                put: *library.get(b"jdo_putObject\0").ok()?,
                initiate: *library.get(b"jdo_initMultipartUpload\0").ok()?,
                upload_id: *library
                    .get(b"jdo_getInitiateMultipartUploadResultUploadId\0")
                    .ok()?,
                free_initiate: *library
                    .get(b"jdo_freeInitiateMultipartUploadResult\0")
                    .ok()?,
                upload: *library.get(b"jdo_uploadPart\0").ok()?,
                etag: *library.get(b"jdo_getObjectPartInfoETag\0").ok()?,
                free_part: *library.get(b"jdo_freeObjectPartInfo\0").ok()?,
                create_parts: *library.get(b"jdo_createObjectPartInfos\0").ok()?,
                append_part: *library.get(b"jdo_appendObjectPartInfo\0").ok()?,
                free_parts: *library.get(b"jdo_freeObjectPartInfos\0").ok()?,
                complete: *library.get(b"jdo_completeMultipartUpload\0").ok()?,
                complete_etag: *library
                    .get(b"jdo_getCompleteMultipartUploadResultETag\0")
                    .ok()?,
                free_complete: *library
                    .get(b"jdo_freeCompleteMultipartUploadResult\0")
                    .ok()?,
                abort: *library.get(b"jdo_abortMultipartUpload\0").ok()?,
                delete: *library.get(b"jdo_deleteObject\0").ok()?,
                free_delete: *library.get(b"jdo_freeDeleteObjectResult\0").ok()?,
            }
        })
    }
}

// Jindo has no API for reconstructing a part from its ETag. Keep each
// response alive until completion, abort or writer drop.
pub(super) struct Response {
    ptr: JdoPtr,
    free: Free,
    pid: u32,
}

// SAFETY: Each response is owned exclusively. The writer serializes access
// to retained part responses and never passes an inherited handle to Jindo.
unsafe impl Send for Response {}

impl Response {
    fn new(ptr: JdoPtr, free: Free) -> Result<Self> {
        if ptr.is_null() {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "Missing Jindo write response",
            ));
        }
        Ok(Self {
            ptr,
            free,
            pid: std::process::id(),
        })
    }
}

impl Drop for Response {
    fn drop(&mut self) {
        if self.pid == std::process::id() {
            unsafe { (self.free)(self.ptr) };
        }
    }
}

impl JindoClient {
    fn writes(&self) -> Result<&WriteApi> {
        self.api
            .write
            .as_ref()
            .ok_or_else(|| Error::new(ErrorKind::Unsupported, "JindoSDK lacks the OSS write API"))
    }

    fn request<T>(
        &self,
        key: &str,
        condition: Option<&CStr>,
        call: impl FnOnce(&WriteApi, JdoPtr, Str, JdoPtr) -> Result<T>,
    ) -> Result<T> {
        let api = self.writes()?;
        let key = to_cstring(&self.full_path(key), "Jindo path")?;
        let options = if let Some(name) = condition {
            let options = unsafe { (self.api.create_options)() };
            if options.is_null() {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    "Cannot create Jindo write options",
                ));
            }
            unsafe { (self.api.set_option)(options, name.as_ptr(), c"true".as_ptr()) };
            Some(OptionsGuard {
                api: self.api.clone(),
                options,
            })
        } else {
            None
        };
        let opts = options.as_ref().map_or(std::ptr::null_mut(), |o| o.options);
        self.with_condition(condition.is_some(), |handle| {
            call(api, handle, key.as_ptr(), opts)
        })
    }
}

impl oss_native::ObjectClient for JindoClient {
    type Parts = Arc<Mutex<HashMap<usize, Response>>>;

    fn put(&self, key: &str, body: &[u8], exclusive: bool) -> Result<()> {
        self.request(
            key,
            exclusive.then_some(c"JDO_PUT_OBJECT_OPTS_FORBID_OVERWRITE"),
            |api, handle, path, opts| {
                if unsafe {
                    paimon_jindo_put(
                        api.put,
                        handle,
                        path,
                        body.as_ptr().cast(),
                        body.len() as i64,
                        opts,
                    )
                } {
                    Ok(())
                } else {
                    Err(Error::new(ErrorKind::Unexpected, "Incomplete Jindo PUT"))
                }
            },
        )
    }

    fn initiate(&self, key: &str, exclusive: bool) -> Result<String> {
        self.request(
            key,
            exclusive.then_some(c"JDO_INIT_MPU_OPTS_FORBID_OVERWRITE"),
            |api, handle, path, opts| unsafe {
                let result = Response::new(
                    paimon_jindo_object(api.initiate, handle, path, opts),
                    api.free_initiate,
                )?;
                c_string((api.upload_id)(result.ptr), "upload ID")
            },
        )
    }

    fn upload(
        &self,
        key: &str,
        id: &str,
        number: usize,
        body: &[u8],
        state: &Self::Parts,
    ) -> Result<String> {
        let id = to_cstring(id, "upload ID")?;
        let (part, etag) = self.request(key, None, |api, handle, path, _| unsafe {
            let part = Response::new(
                paimon_jindo_upload(
                    api.upload,
                    handle,
                    path,
                    id.as_ptr(),
                    number as i64,
                    body.as_ptr().cast(),
                    body.len() as i64,
                ),
                api.free_part,
            )?;
            let etag = c_string((api.etag)(part.ptr), "part ETag")?;
            Ok((part, etag))
        })?;
        state
            .lock()
            .map_err(|_| parts_error())?
            .insert(number, part);
        Ok(etag)
    }

    fn complete(
        &self,
        key: &str,
        id: &str,
        parts: &[oio::MultipartPart],
        state: &Self::Parts,
        exclusive: bool,
    ) -> Result<()> {
        let id = to_cstring(id, "upload ID")?;
        let stored = state.lock().map_err(|_| parts_error())?;
        // Use OpenDAL's order, independent of the order that uploads finished.
        let handles = parts
            .iter()
            .map(|p| {
                stored
                    .get(&p.part_number)
                    .map(|part| part.ptr)
                    .ok_or_else(parts_error)
            })
            .collect::<Result<Vec<_>>>()?;
        self.request(
            key,
            exclusive.then_some(c"JDO_COMPLETE_MPU_OPTS_FORBID_OVERWRITE"),
            |api, handle, path, opts| unsafe {
                let result = Response::new(
                    paimon_jindo_complete(
                        api.complete,
                        api.create_parts,
                        api.append_part,
                        api.free_parts,
                        handle,
                        path,
                        id.as_ptr(),
                        handles.as_ptr(),
                        handles.len(),
                        opts,
                    ),
                    api.free_complete,
                )?;
                // A 200 response with an XML error also produces a non-null
                // result and a successful handle in JindoSDK 6.10.4.
                if c_string((api.complete_etag)(result.ptr), "object ETag")?.is_empty() {
                    return Err(Error::new(
                        ErrorKind::Unexpected,
                        "Missing OSS completion ETag",
                    ));
                }
                Ok(())
            },
        )
    }

    fn abort(&self, key: &str, id: &str) -> Result<()> {
        let mut id = to_cstring(id, "upload ID")?.into_bytes_with_nul();
        self.request(key, None, |api, handle, path, _| {
            if unsafe { paimon_jindo_abort(api.abort, handle, path, id.as_mut_ptr().cast()) } {
                Ok(())
            } else {
                Err(Error::new(
                    ErrorKind::Unexpected,
                    "Jindo multipart abort failed",
                ))
            }
        })
    }

    fn delete(&self, key: &str) -> Result<()> {
        self.request(key, None, |api, handle, path, opts| unsafe {
            Response::new(
                paimon_jindo_object(api.delete, handle, path, opts),
                api.free_delete,
            )
            .map(drop)
        })
    }
}

fn parts_error() -> Error {
    Error::new(ErrorKind::Unexpected, "Missing Jindo upload parts")
}
