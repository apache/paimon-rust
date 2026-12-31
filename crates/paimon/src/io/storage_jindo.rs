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

use std::collections::HashMap;
use std::ffi::{CStr, CString, OsStr};
use std::fmt::{Debug, Formatter};
use std::os::raw::{c_char, c_void};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering as AtomicOrdering};
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex, OnceLock};

use libloading::Library;
use opendal::raw::*;
use opendal::{Buffer, Builder, BytesRange, Capability, ErrorKind, Metadata, MetadataBuilder};
use opendal::{Error as OpendalError, OperationContext, Operator, Result as OpendalResult};
use tokio::sync::{OnceCell, Semaphore};

use super::oss_native::{self, Provider};
use crate::error::{Error, JINDO_FORK_ERROR};
use crate::io::user_agent::{
    DLF_ACCESS_TRACKING_EXTENDED_INFO, OSS_USER_AGENT_EXTENDED, OSS_USER_AGENT_FEATURES,
    OSS_USER_AGENT_MODULE, USER_AGENT_EXTENDED, USER_AGENT_FEATURES, USER_AGENT_MODULE,
};
use crate::Result;

mod write;

const OSS_IMPL: &str = "fs.oss.impl";
const JINDO_IMPL: &str = "jindo";
const JINDO_LIBRARY_PATH: &str = "fs.jindo.library.path";
const JINDO_USER: &str = "fs.jindo.user";
const JINDO_MAX_CONCURRENT_READS: &str = "fs.jindo.max.concurrent.reads";
const REQUESTS_PER_CPU: usize = 8;
const DEFAULT_JINDO_USER: &str = "root";
const OSS_ENDPOINT: &str = "fs.oss.endpoint";
const OSS_HTTPS_ENABLE: &str = "fs.oss.https.enable";
const JDO_LIST_ITERATIVE: &str = "JDO_LIST_OPTS_IS_ITERATIVE";
const JDO_LIST_MARKER: &str = "JDO_LIST_OPTS_MARKER";

const JDO_FILE_NOT_FOUND_ERROR: i32 = 3001;
const JDO_FILE_ALREADY_EXISTS_ERROR: i32 = 4111;
const JDO_REST_HTTP_403_ERROR: i32 = 6403;
const JDO_REST_HTTP_404_ERROR: i32 = 6404;
const JDO_REST_HTTP_409_ERROR: i32 = 6409;
const JDO_REST_HTTP_503_ERROR: i32 = 6503;
const JINDO_EXCEPTION_BUFFER_SIZE: usize = 1024;
type JdoPtr = *mut c_void;
type JindoTeardown = Box<dyn FnOnce() + Send + 'static>;

type CreateOptions = unsafe extern "C" fn() -> JdoPtr;
type FreeOptions = unsafe extern "C" fn(JdoPtr);
type SetOption = unsafe extern "C" fn(JdoPtr, *const c_char, *const c_char);
type CreateStore = unsafe extern "C" fn(JdoPtr, *const c_char) -> JdoPtr;
type DestroyStore = unsafe extern "C" fn(JdoPtr);
type FreeStore = unsafe extern "C" fn(JdoPtr);
type CreateHandle = unsafe extern "C" fn(JdoPtr) -> JdoPtr;
type FreeHandle = unsafe extern "C" fn(JdoPtr);
type HandleErrorCode = unsafe extern "C" fn(JdoPtr) -> i32;
type HandleErrorMessage = unsafe extern "C" fn(JdoPtr) -> *const c_char;
type Init = unsafe extern "C" fn(JdoPtr, *const c_char);
type GetFileStatus = unsafe extern "C" fn(JdoPtr, *const c_char, JdoPtr) -> JdoPtr;
type FreeFileStatus = unsafe extern "C" fn(JdoPtr);
type GetObjectMeta = unsafe extern "C" fn(JdoPtr, *const c_char, JdoPtr) -> JdoPtr;
type FreeObjectMeta = unsafe extern "C" fn(JdoPtr);
type ObjectMetaSize = unsafe extern "C" fn(JdoPtr) -> i64;
type FileStatusPath = unsafe extern "C" fn(JdoPtr) -> *const c_char;
type FileStatusType = unsafe extern "C" fn(JdoPtr) -> i8;
type FileStatusSize = unsafe extern "C" fn(JdoPtr) -> i64;
type FileStatusMtime = unsafe extern "C" fn(JdoPtr) -> i64;
type ListDir = unsafe extern "C" fn(JdoPtr, *const c_char, bool, JdoPtr) -> JdoPtr;
type FreeListDirResult = unsafe extern "C" fn(JdoPtr);
type ListDirResultSize = unsafe extern "C" fn(JdoPtr) -> i64;
type IsListDirResultTruncated = unsafe extern "C" fn(JdoPtr) -> bool;
type ListDirResultNextMarker = unsafe extern "C" fn(JdoPtr) -> *const c_char;
type ListDirFileStatus = unsafe extern "C" fn(JdoPtr, usize) -> JdoPtr;
type ListObjects = unsafe extern "C" fn(
    JdoPtr,
    *const c_char,
    *const c_char,
    *const c_char,
    i32,
    JdoPtr,
) -> JdoPtr;
type FreeListObjectsResult = unsafe extern "C" fn(JdoPtr);
type GetObject = unsafe extern "C" fn(JdoPtr, *const c_char, *mut c_char, i64, i64, JdoPtr) -> i64;

unsafe extern "C" {
    fn paimon_jindo_list_dir(
        list_dir: ListDir,
        handle: JdoPtr,
        path: *const c_char,
        recursive: bool,
        options: JdoPtr,
        result: *mut JdoPtr,
        error: *mut c_char,
        error_capacity: usize,
    ) -> i32;
    fn paimon_jindo_list_objects(
        list_objects: ListObjects,
        handle: JdoPtr,
        path: *const c_char,
        delimiter: *const c_char,
        marker: *const c_char,
        max_keys: i32,
        options: JdoPtr,
        result: *mut JdoPtr,
        error: *mut c_char,
        error_capacity: usize,
    ) -> i32;
}

#[derive(Clone)]
pub struct JindoStorageConfig {
    library_path: Option<PathBuf>,
    user: String,
    max_concurrent_reads: usize,
    properties: HashMap<String, String>,
}

impl Debug for JindoStorageConfig {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JindoStorageConfig")
            .field("library_path", &self.library_path)
            .field("user", &self.user)
            .field("max_concurrent_reads", &self.max_concurrent_reads)
            .finish_non_exhaustive()
    }
}

pub(crate) fn use_jindo(props: &HashMap<String, String>) -> Result<bool> {
    match props.get(OSS_IMPL).map(|value| value.to_ascii_lowercase()) {
        Some(value) if value == JINDO_IMPL => Ok(true),
        Some(value) if value == "legacy" => Ok(false),
        Some(value) => Err(Error::ConfigInvalid {
            message: format!("Unsupported {OSS_IMPL}: {value}"),
        }),
        None => Ok(false),
    }
}

// All files share this gate. Bound the number of blocking SDK calls per operator.
fn default_request_limit(available_cpus: usize) -> usize {
    available_cpus.clamp(1, 8) * REQUESTS_PER_CPU
}

pub(crate) fn jindo_config_parse(mut props: HashMap<String, String>) -> Result<JindoStorageConfig> {
    let library_path = props.remove(JINDO_LIBRARY_PATH).map(PathBuf::from);
    let user = props
        .remove(JINDO_USER)
        .unwrap_or_else(|| DEFAULT_JINDO_USER.to_string());
    let max_concurrent_reads = match props.remove(JINDO_MAX_CONCURRENT_READS) {
        Some(value) => value
            .parse::<usize>()
            .ok()
            .filter(|&limit| (1..=Semaphore::MAX_PERMITS).contains(&limit))
            .ok_or_else(|| Error::ConfigInvalid {
                message: format!(
                    "{JINDO_MAX_CONCURRENT_READS} must be between 1 and {}",
                    Semaphore::MAX_PERMITS
                ),
            })?,
        None => default_request_limit(std::thread::available_parallelism().map_or(1, usize::from)),
    };
    props.remove(OSS_IMPL);
    configure_jindo_user_agent(&mut props);
    props
        .entry("logger.appender".to_string())
        .or_insert_with(|| "file".to_string());
    if let Some(endpoint) = props.get(OSS_ENDPOINT).cloned() {
        if let Some((scheme, endpoint)) = endpoint.split_once("://") {
            if scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https") {
                props.insert(OSS_ENDPOINT.to_string(), endpoint.to_string());
                props
                    .entry(OSS_HTTPS_ENABLE.to_string())
                    .or_insert_with(|| scheme.eq_ignore_ascii_case("https").to_string());
            }
        }
    }
    Ok(JindoStorageConfig {
        library_path,
        user,
        max_concurrent_reads,
        properties: props,
    })
}

fn configure_jindo_user_agent(props: &mut HashMap<String, String>) {
    let effective = |oss_key: &str, common_key: &str| {
        props
            .get(oss_key)
            .filter(|value| !value.trim().is_empty())
            .or_else(|| {
                props
                    .get(common_key)
                    .filter(|value| !value.trim().is_empty())
            })
            .map(|value| value.trim().to_string())
    };
    let module = effective(OSS_USER_AGENT_MODULE, USER_AGENT_MODULE);
    let features = effective(OSS_USER_AGENT_FEATURES, USER_AGENT_FEATURES);
    let extended = effective(OSS_USER_AGENT_EXTENDED, USER_AGENT_EXTENDED);
    let access_tracking = props
        .get(DLF_ACCESS_TRACKING_EXTENDED_INFO)
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());

    if let Some(module) = module {
        props.insert(OSS_USER_AGENT_MODULE.to_string(), module);
    }
    let mut features: Vec<&str> = features
        .as_deref()
        .map(str::split_whitespace)
        .into_iter()
        .flatten()
        .collect();
    if !features.contains(&"paimon-rust") {
        features.insert(0, "paimon-rust");
    }
    props.insert(OSS_USER_AGENT_FEATURES.to_string(), features.join(" "));

    let extended = [extended, access_tracking]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join(" ");
    if !extended.is_empty() {
        props.insert(OSS_USER_AGENT_EXTENDED.to_string(), extended);
    }
}

pub(crate) fn jindo_config_build(config: &JindoStorageConfig, bucket: &str) -> Result<Operator> {
    build_jindo_operator(config, bucket, false)
}

pub(crate) fn jindo_file_config_build(
    config: &JindoStorageConfig,
    bucket: &str,
) -> Result<Operator> {
    build_jindo_operator(config, bucket, true)
}

fn build_jindo_operator(
    config: &JindoStorageConfig,
    bucket: &str,
    file_only_stat: bool,
) -> Result<Operator> {
    let builder = JindoBuilder {
        config: Some(config.clone()),
        bucket: bucket.to_string(),
        file_only_stat,
    };
    Operator::new(builder)
        .map(super::with_executor)
        .map_err(|source| Error::IoUnexpected {
            message: format!("Failed to initialize Jindo for OSS bucket '{bucket}'"),
            source: Box::new(source),
        })
}

#[derive(Default)]
struct JindoBuilder {
    config: Option<JindoStorageConfig>,
    bucket: String,
    file_only_stat: bool,
}

impl Builder for JindoBuilder {
    type Config = ();

    fn build(self) -> OpendalResult<impl Service> {
        let config = self.config.ok_or_else(|| {
            OpendalError::new(ErrorKind::ConfigInvalid, "missing Jindo configuration")
        })?;
        Ok(JindoService {
            info: ServiceInfo::new("jindo", "/", &self.bucket),
            client: Arc::new(LazyJindoClient::new(config, self.bucket)),
            file_only_stat: self.file_only_stat,
        })
    }
}

#[derive(Clone)]
struct JindoService {
    info: ServiceInfo,
    client: Arc<LazyJindoClient>,
    file_only_stat: bool,
}

impl Debug for JindoService {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JindoService")
            .field("info", &self.info)
            .finish()
    }
}

impl Service for JindoService {
    type Reader = JindoReader;
    type Writer = oss_native::Writer<LazyJindoClient>;
    type Lister = JindoLister;
    type Deleter = oio::OneShotDeleter<JindoDeleter>;
    type Copier = oio::OneShotCopier;
    type Composer = ();

    fn info(&self) -> ServiceInfo {
        self.info.clone()
    }

    fn hints(&self) -> opendal::Hints {
        // Jindo lists children only, so a simulated stat misses empty directories.
        opendal::Hints::new()
            .with_shared(true)
            .with_dir_stat(!self.file_only_stat)
    }

    fn capability(&self) -> Capability {
        oss_native::capability().with_delete_with_recursive(true)
    }

    async fn create_dir(
        &self,
        _ctx: &OperationContext,
        path: &str,
        _args: OpCreateDir,
    ) -> OpendalResult<RpCreateDir> {
        oss_native::create_dir(self.client.as_ref(), path).await
    }

    async fn stat(
        &self,
        _ctx: &OperationContext,
        path: &str,
        _args: OpStat,
    ) -> OpendalResult<RpStat> {
        oss_native::check_key(path)?;
        let client = self.client.get().await?;
        let path = path.to_string();
        let file_only = self.file_only_stat;
        let metadata = run_blocking(move || {
            if file_only {
                client.stat_file(&path)
            } else {
                client.stat(&path)
            }
        })
        .await?;
        Ok(RpStat::new(metadata))
    }

    fn read(
        &self,
        _ctx: &OperationContext,
        path: &str,
        _args: OpRead,
    ) -> OpendalResult<Self::Reader> {
        oss_native::check_key(path)?;
        Ok(JindoReader {
            client: Arc::clone(&self.client),
            path: path.to_string(),
        })
    }

    fn write(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpWrite,
    ) -> OpendalResult<Self::Writer> {
        oss_native::writer(
            &self.client,
            ctx,
            path,
            args.if_not_exists(),
            args.concurrent(),
        )
    }

    fn delete(&self, _ctx: &OperationContext) -> OpendalResult<Self::Deleter> {
        Ok(oio::OneShotDeleter::new(JindoDeleter(self.client.clone())))
    }

    fn list(
        &self,
        _ctx: &OperationContext,
        path: &str,
        args: OpList,
    ) -> OpendalResult<Self::Lister> {
        oss_native::check_key(path)?;
        Ok(JindoLister::new(&self.client, path, args.recursive()))
    }

    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> OpendalResult<Self::Copier> {
        // Jindo's C CopyObject result exposes no ETag, even for a 200
        // containing an XML error. Follow Java FileIO.copyFile and stream
        // through the same checked writer as regular uploads.
        use oio::Write;
        oss_native::check_key(from)?;
        let mut writer = oss_native::writer(&self.client, ctx, to, args.if_not_exists(), 1)?;
        let client = self.client.clone();
        let from = from.to_owned();
        Ok(oio::OneShotCopier::new(async move {
            let size = match args.source_content_length_hint() {
                Some(size) => size,
                None => {
                    let key = from.clone();
                    client
                        .call(move |c| c.stat_file(&key))
                        .await?
                        .content_length()
                }
            };
            let mut offset = 0;
            while offset < size {
                let len = (size - offset).min(8 * 1024 * 1024);
                let key = from.clone();
                let bytes = client
                    .call(move |c| c.read(&key, (offset..offset + len).into()))
                    .await?;
                if bytes.len() as u64 != len {
                    return Err(OpendalError::new(
                        ErrorKind::Unexpected,
                        "Short Jindo copy read",
                    ));
                }
                writer.write(bytes.into()).await?;
                offset += len;
            }
            writer.close().await
        }))
    }

    async fn rename(
        &self,
        _ctx: &OperationContext,
        _from: &str,
        _to: &str,
        _args: OpRename,
    ) -> OpendalResult<RpRename> {
        unsupported("rename")
    }

    async fn presign(
        &self,
        _ctx: &OperationContext,
        _path: &str,
        _args: OpPresign,
    ) -> OpendalResult<RpPresign> {
        unsupported("presign")
    }
}

struct JindoReader {
    client: Arc<LazyJindoClient>,
    path: String,
}

impl oio::Read for JindoReader {
    async fn open(
        &self,
        range: BytesRange,
    ) -> OpendalResult<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
        let (_, buffer) = self.read(range).await?;
        Ok((RpRead::default(), Box::new(buffer)))
    }

    async fn read(&self, range: BytesRange) -> OpendalResult<(RpRead, Buffer)> {
        let path = self.path.clone();
        let buffer = self
            .client
            .call(move |client| client.read(&path, range))
            .await?;
        Ok((RpRead::default(), Buffer::from(buffer)))
    }
}

struct JindoLister {
    client: Arc<LazyJindoClient>,
    path: String,
    recursive: bool,
    entries: std::vec::IntoIter<oio::Entry>,
    marker: Option<String>,
    finished: bool,
}

impl JindoLister {
    fn new(client: &Arc<LazyJindoClient>, path: &str, recursive: bool) -> Self {
        Self {
            client: client.clone(),
            path: path.to_string(),
            recursive,
            entries: Vec::new().into_iter(),
            marker: None,
            finished: false,
        }
    }
}

struct JindoDeleter(Arc<LazyJindoClient>);

impl oio::OneShotDelete for JindoDeleter {
    async fn delete_once(&self, path: String, args: OpDelete) -> OpendalResult<()> {
        use oio::List;
        oss_native::check_key(&path)?;
        let deleter = oss_native::Deleter(self.0.clone());
        if args.recursive() && path.ends_with('/') && path != "/" {
            // listDir omits the directory itself, even when it has a marker.
            // Delete that marker last, after all pages have succeeded.
            let mut list = JindoLister::new(&self.0, &path, true);
            while let Some(entry) = list.next().await? {
                if !entry.path().starts_with(&path) {
                    return Err(OpendalError::new(
                        ErrorKind::Unexpected,
                        "Jindo listed an object outside the requested directory",
                    ));
                }
                deleter
                    .delete_once(entry.path().to_owned(), OpDelete::default())
                    .await?;
            }
        }
        deleter.delete_once(path, OpDelete::default()).await
    }
}

impl oio::List for JindoLister {
    async fn next(&mut self) -> OpendalResult<Option<oio::Entry>> {
        loop {
            if let Some(entry) = self.entries.next() {
                return Ok(Some(entry));
            }
            if self.finished {
                return Ok(None);
            }
            let client = self.client.get().await?;
            let path = self.path.clone();
            let recursive = self.recursive;
            let marker = self.marker.clone();
            let page = run_blocking(move || client.list_page(&path, recursive, marker)).await?;
            self.finished = page.next_marker.is_none();
            self.marker = page.next_marker;
            self.entries = page.entries.into_iter();
        }
    }
}

struct JindoListPage {
    entries: Vec<oio::Entry>,
    next_marker: Option<String>,
}

struct LazyJindoClient {
    config: JindoStorageConfig,
    bucket: String,
    client: OnceCell<Arc<JindoClient>>,
    request_gate: Arc<Semaphore>,
}

impl LazyJindoClient {
    fn new(config: JindoStorageConfig, bucket: String) -> Self {
        let request_gate = Arc::new(Semaphore::new(config.max_concurrent_reads));
        Self {
            config,
            bucket,
            client: OnceCell::new(),
            request_gate,
        }
    }

    async fn get(&self) -> OpendalResult<Arc<JindoClient>> {
        ensure_jindo_process()?;
        let client = self
            .client
            .get_or_try_init(|| {
                let config = self.config.clone();
                let bucket = self.bucket.clone();
                async move {
                    run_blocking(move || JindoClient::new(&config, &bucket))
                        .await
                        .map(Arc::new)
                }
            })
            .await?;
        Ok(Arc::clone(client))
    }
}

impl Provider for LazyJindoClient {
    type Client = JindoClient;

    async fn call<T: Send + 'static>(
        &self,
        f: impl FnOnce(&JindoClient) -> OpendalResult<T> + Send + 'static,
    ) -> OpendalResult<T> {
        let client = self.get().await?;
        run_blocking_with_gate(self.request_gate.clone(), move || f(&client)).await
    }
}

async fn run_blocking<T: Send + 'static>(
    call: impl FnOnce() -> OpendalResult<T> + Send + 'static,
) -> OpendalResult<T> {
    tokio::task::spawn_blocking(call).await.map_err(|source| {
        OpendalError::new(ErrorKind::Unexpected, "Jindo task failed").set_source(source)
    })?
}

async fn run_blocking_with_gate<T: Send + 'static>(
    gate: Arc<Semaphore>,
    call: impl FnOnce() -> OpendalResult<T> + Send + 'static,
) -> OpendalResult<T> {
    let permit = gate.acquire_owned().await.map_err(|source| {
        OpendalError::new(ErrorKind::Unexpected, "Jindo request gate closed").set_source(source)
    })?;
    run_blocking(move || {
        // Keep the permit inside the blocking closure. Dropping an async
        // caller cannot cancel an in-flight Jindo C SDK request.
        let _permit = permit;
        call()
    })
    .await
}

fn unsupported<T>(operation: &str) -> OpendalResult<T> {
    Err(OpendalError::new(
        ErrorKind::Unsupported,
        format!("Jindo {operation} is not supported"),
    ))
}

fn ensure_jindo_process() -> OpendalResult<()> {
    static SDK_PID: AtomicU32 = AtomicU32::new(0);

    let pid = std::process::id();
    match SDK_PID.compare_exchange(0, pid, AtomicOrdering::AcqRel, AtomicOrdering::Acquire) {
        Ok(_) => Ok(()),
        Err(owner) if owner == pid => Ok(()),
        Err(_) => Err(OpendalError::new(ErrorKind::Unsupported, JINDO_FORK_ERROR)),
    }
}

fn jindo_teardown_sender() -> OpendalResult<&'static Sender<JindoTeardown>> {
    static SENDER: OnceLock<std::result::Result<(u32, Sender<JindoTeardown>), String>> =
        OnceLock::new();

    match SENDER.get_or_init(|| {
        let (sender, receiver) = mpsc::channel::<JindoTeardown>();
        std::thread::Builder::new()
            .name("paimon-jindo-teardown".to_string())
            .spawn(move || {
                while let Ok(teardown) = receiver.recv() {
                    teardown();
                }
            })
            .map(|_| (std::process::id(), sender))
            .map_err(|error| error.to_string())
    }) {
        Ok((pid, sender)) if *pid == std::process::id() => Ok(sender),
        Ok(_) => Err(OpendalError::new(
            ErrorKind::Unsupported,
            "Jindo teardown worker is not available after process fork",
        )),
        Err(message) => Err(OpendalError::new(
            ErrorKind::Unexpected,
            "failed to start Jindo teardown worker",
        )
        .with_context("message", message)),
    }
}

fn enqueue_jindo_teardown(teardown: JindoTeardown) {
    let Ok(sender) = jindo_teardown_sender() else {
        // JindoClient::new starts the worker before allocating native resources.
        // If it later becomes unavailable, leaking is safer than blocking an
        // async executor or calling the SDK from an arbitrary drop thread.
        std::mem::forget(teardown);
        return;
    };
    if let Err(error) = sender.send(teardown) {
        std::mem::forget(error.0);
    }
}

#[derive(Clone, Copy)]
struct ObjectMetaApi {
    get: GetObjectMeta,
    free: FreeObjectMeta,
    size: ObjectMetaSize,
}

impl ObjectMetaApi {
    unsafe fn load(library: &Library) -> Option<Self> {
        // SAFETY: Signatures match jdo_api.h and jdo_get_object_meta_result.h.
        // Require the entire capability; older SDKs keep filesystem stat.
        Some(unsafe {
            Self {
                get: *library.get::<GetObjectMeta>(b"jdo_getObjectMeta\0").ok()?,
                free: *library
                    .get::<FreeObjectMeta>(b"jdo_freeGetObjectMetaResult\0")
                    .ok()?,
                size: *library
                    .get::<ObjectMetaSize>(b"jdo_getObjectMetaSize\0")
                    .ok()?,
            }
        })
    }
}

struct JindoApi {
    create_options: CreateOptions,
    free_options: FreeOptions,
    set_option: SetOption,
    create_store: CreateStore,
    destroy_store: DestroyStore,
    free_store: FreeStore,
    create_handle: CreateHandle,
    free_handle: FreeHandle,
    handle_error_code: HandleErrorCode,
    handle_error_message: HandleErrorMessage,
    init: Init,
    get_file_status: GetFileStatus,
    free_file_status: FreeFileStatus,
    object_meta: Option<ObjectMetaApi>,
    file_status_path: FileStatusPath,
    file_status_type: FileStatusType,
    file_status_size: FileStatusSize,
    file_status_mtime: FileStatusMtime,
    list_dir: ListDir,
    free_list_dir_result: FreeListDirResult,
    list_dir_result_size: ListDirResultSize,
    is_list_dir_result_truncated: IsListDirResultTruncated,
    list_dir_result_next_marker: ListDirResultNextMarker,
    list_dir_file_status: ListDirFileStatus,
    list_objects: ListObjects,
    free_list_objects_result: FreeListObjectsResult,
    get_object: GetObject,
    write: Option<write::WriteApi>,
    _library: Library,
}

impl Debug for JindoApi {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str("JindoApi")
    }
}

impl JindoApi {
    fn load(explicit_path: Option<&Path>) -> OpendalResult<Arc<Self>> {
        // Jindo owns process-wide services, so keep loaded libraries for the process lifetime.
        static APIS: OnceLock<Mutex<HashMap<PathBuf, Arc<JindoApi>>>> = OnceLock::new();

        let mut apis = APIS
            .get_or_init(|| Mutex::new(HashMap::new()))
            .lock()
            .map_err(|_| OpendalError::new(ErrorKind::Unexpected, "Jindo API lock poisoned"))?;
        let candidates = library_candidates(explicit_path);
        let mut errors = Vec::new();
        for path in candidates {
            if let Some(api) = apis.get(&path) {
                return Ok(Arc::clone(api));
            }
            match unsafe { Self::load_path(&path) } {
                Ok(api) => {
                    let api = Arc::new(api);
                    apis.insert(path, Arc::clone(&api));
                    return Ok(api);
                }
                Err(error) => errors.push(format!("{}: {error}", path.display())),
            }
        }
        Err(OpendalError::new(
            ErrorKind::ConfigInvalid,
            "unable to load Jindo C SDK; set fs.jindo.library.path",
        )
        .with_context("attempts", errors.join("; ")))
    }

    unsafe fn load_path(path: &Path) -> OpendalResult<Self> {
        let library = unsafe { Library::new(path) }.map_err(|source| {
            OpendalError::new(ErrorKind::ConfigInvalid, "failed to load Jindo library")
                .set_source(source)
        })?;
        macro_rules! load {
            ($name:literal, $ty:ty) => {{
                let symbol = unsafe { library.get::<$ty>(concat!($name, "\0").as_bytes()) }
                    .map_err(|source| {
                        OpendalError::new(
                            ErrorKind::ConfigInvalid,
                            concat!("missing Jindo symbol ", $name),
                        )
                        .set_source(source)
                    })?;
                *symbol
            }};
        }
        let api = Self {
            create_options: load!("jdo_createOptions", CreateOptions),
            free_options: load!("jdo_freeOptions", FreeOptions),
            set_option: load!("jdo_setOption", SetOption),
            create_store: load!("jdo_createStore", CreateStore),
            destroy_store: load!("jdo_destroyStore", DestroyStore),
            free_store: load!("jdo_freeStore", FreeStore),
            create_handle: load!("jdo_createHandleCtx1", CreateHandle),
            free_handle: load!("jdo_freeHandleCtx", FreeHandle),
            handle_error_code: load!("jdo_getHandleCtxErrorCode", HandleErrorCode),
            handle_error_message: load!("jdo_getHandleCtxErrorMsg", HandleErrorMessage),
            init: load!("jdo_init", Init),
            get_file_status: load!("jdo_getFileStatus", GetFileStatus),
            free_file_status: load!("jdo_freeFileStatus", FreeFileStatus),
            // SAFETY: The library is retained in this API for every loaded symbol.
            object_meta: unsafe { ObjectMetaApi::load(&library) },
            file_status_path: load!("jdo_getFileStatusPath", FileStatusPath),
            file_status_type: load!("jdo_getFileStatusType", FileStatusType),
            file_status_size: load!("jdo_getFileStatusSize", FileStatusSize),
            file_status_mtime: load!("jdo_getFileStatusMtime", FileStatusMtime),
            list_dir: load!("jdo_listDir", ListDir),
            free_list_dir_result: load!("jdo_freeListDirResult", FreeListDirResult),
            list_dir_result_size: load!("jdo_getListDirResultSize", ListDirResultSize),
            is_list_dir_result_truncated: load!(
                "jdo_isListDirResultTruncated",
                IsListDirResultTruncated
            ),
            list_dir_result_next_marker: load!(
                "jdo_getListDirResultNextMarker",
                ListDirResultNextMarker
            ),
            list_dir_file_status: load!("jdo_getListDirFileStatus", ListDirFileStatus),
            list_objects: load!("jdo_listObjects", ListObjects),
            free_list_objects_result: load!("jdo_freeListObjectsResult", FreeListObjectsResult),
            get_object: load!("jdo_getObject", GetObject),
            // Keep older installations usable for reads.
            write: unsafe { write::WriteApi::load(&library) },
            _library: library,
        };
        Ok(api)
    }
}

fn library_candidates(explicit_path: Option<&Path>) -> Vec<PathBuf> {
    if let Some(path) = explicit_path {
        return vec![path.to_path_buf()];
    }
    if let Some(path) = std::env::var_os("JINDOSDK_LIBRARY_PATH") {
        return vec![PathBuf::from(path)];
    }
    if let Some(home) = std::env::var_os("JINDOSDK_HOME") {
        let mut path = PathBuf::from(home);
        path.push("lib");
        path.push("native");
        path.push(jindo_c_library_name());
        return vec![path];
    }
    vec![PathBuf::from(jindo_c_library_name())]
}

fn jindo_c_library_name() -> &'static OsStr {
    #[cfg(target_os = "macos")]
    {
        OsStr::new("libjindosdk_c.dylib")
    }
    #[cfg(not(target_os = "macos"))]
    {
        OsStr::new("libjindosdk_c.so")
    }
}

struct JindoClient {
    api: Arc<JindoApi>,
    options: JdoPtr,
    store: JdoPtr,
    root: String,
    pid: u32,
    initialized: bool,
}

// SAFETY: Jindo stores support concurrent operations through independent handles.
unsafe impl Send for JindoClient {}
unsafe impl Sync for JindoClient {}

impl Debug for JindoClient {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JindoClient")
            .field("root", &self.root)
            .finish()
    }
}

impl JindoClient {
    fn new(config: &JindoStorageConfig, bucket: &str) -> OpendalResult<Self> {
        ensure_jindo_process()?;
        jindo_teardown_sender()?;
        let api = JindoApi::load(config.library_path.as_deref())?;
        let root = format!("oss://{bucket}/");
        let root_c = to_cstring(&root, "OSS root")?;
        let user_c = to_cstring(&config.user, "Jindo user")?;
        let properties = config
            .properties
            .iter()
            .map(|(key, value)| {
                Ok((
                    to_cstring(key, "Jindo option key")?,
                    to_cstring(value, "Jindo option value")?,
                ))
            })
            .collect::<OpendalResult<Vec<_>>>()?;

        let options = unsafe { (api.create_options)() };
        if options.is_null() {
            return Err(OpendalError::new(
                ErrorKind::Unexpected,
                "Jindo failed to create options",
            ));
        }
        for (key, value) in properties {
            unsafe { (api.set_option)(options, key.as_ptr(), value.as_ptr()) };
        }

        let store = unsafe { (api.create_store)(options, root_c.as_ptr()) };
        if store.is_null() {
            unsafe { (api.free_options)(options) };
            return Err(OpendalError::new(
                ErrorKind::Unexpected,
                "Jindo failed to create an OSS store",
            ));
        }
        let mut client = Self {
            api,
            options,
            store,
            root,
            pid: std::process::id(),
            initialized: false,
        };
        client.with_handle(|handle| {
            unsafe { (client.api.init)(handle, user_c.as_ptr()) };
            Ok(())
        })?;
        client.initialized = true;
        Ok(client)
    }

    fn stat(&self, path: &str) -> OpendalResult<Metadata> {
        let path = to_cstring(&self.full_path(path), "Jindo path")?;
        self.with_handle(|handle| {
            let status =
                unsafe { (self.api.get_file_status)(handle, path.as_ptr(), std::ptr::null_mut()) };
            if status.is_null() {
                return Err(OpendalError::new(
                    ErrorKind::Unexpected,
                    "Jindo returned an empty file status",
                ));
            }
            let _guard = FileStatusGuard {
                api: Arc::clone(&self.api),
                status,
            };
            self.file_status_metadata(status)
        })
    }

    fn stat_file(&self, path: &str) -> OpendalResult<Metadata> {
        let Some(api) = self.api.object_meta else {
            return self.stat(path);
        };
        let directory = path.ends_with('/');
        let path = to_cstring(&self.full_path(path), "Jindo path")?;
        self.with_handle(|handle| {
            // SAFETY: The C string and operation handle remain valid for this call.
            let result = unsafe { (api.get)(handle, path.as_ptr(), std::ptr::null_mut()) };
            if result.is_null() {
                return Err(OpendalError::new(
                    ErrorKind::Unexpected,
                    "Jindo returned empty object metadata",
                ));
            }
            let _guard = ObjectMetaGuard {
                _api: Arc::clone(&self.api),
                free: api.free,
                result,
            };
            // SAFETY: result is non-null and owned by the guard until this closure exits.
            let size = unsafe { (api.size)(result) };
            let size = u64::try_from(size).map_err(|_| {
                OpendalError::new(
                    ErrorKind::Unexpected,
                    "Jindo returned a negative object size",
                )
            })?;
            Ok(if directory {
                MetadataBuilder::dir()
            } else {
                MetadataBuilder::file(size)
            }
            .build())
        })
    }

    fn list_page(
        &self,
        path: &str,
        recursive: bool,
        marker: Option<String>,
    ) -> OpendalResult<JindoListPage> {
        let path = to_cstring(&self.full_path(path), "Jindo path")?;
        let first_page = marker.is_none();
        let handle = unsafe { (self.api.create_handle)(self.store) };
        if handle.is_null() {
            return Err(OpendalError::new(
                ErrorKind::Unexpected,
                "Jindo failed to create an operation context",
            ));
        }
        let value = (|| {
            let options = unsafe { (self.api.create_options)() };
            if options.is_null() {
                return Err(OpendalError::new(
                    ErrorKind::Unexpected,
                    "Jindo failed to create list options",
                ));
            }
            let _options_guard = OptionsGuard {
                api: Arc::clone(&self.api),
                options,
            };
            self.set_list_option(options, JDO_LIST_ITERATIVE, "true")?;
            if let Some(marker) = marker.as_deref() {
                self.set_list_option(options, JDO_LIST_MARKER, marker)?;
            }

            let result = self.list_dir(handle, path.as_ptr(), recursive, options)?;
            if result.is_null() {
                return Err(OpendalError::new(
                    ErrorKind::Unexpected,
                    "Jindo returned an empty list result",
                ));
            }
            let _result_guard = ListDirResultGuard {
                api: Arc::clone(&self.api),
                result,
            };
            let size = unsafe { (self.api.list_dir_result_size)(result) };
            let mut entries = Vec::with_capacity(size.max(0) as usize);
            for index in 0..size.max(0) as usize {
                let status = unsafe { (self.api.list_dir_file_status)(result, index) };
                if status.is_null() {
                    continue;
                }
                let entry_path = self.file_status_path(status)?;
                let metadata = self.file_status_metadata(status)?;
                entries.push(oio::Entry::new(&entry_path, metadata));
            }

            let next_marker = if unsafe { (self.api.is_list_dir_result_truncated)(result) } {
                let next_marker = unsafe {
                    c_string(
                        (self.api.list_dir_result_next_marker)(result),
                        "Jindo list marker",
                    )?
                };
                if next_marker.is_empty() || marker.as_deref() == Some(next_marker.as_str()) {
                    return Err(OpendalError::new(
                        ErrorKind::Unexpected,
                        "Jindo list returned an invalid continuation marker",
                    ));
                }
                Some(next_marker)
            } else {
                None
            };
            Ok(JindoListPage {
                entries,
                next_marker,
            })
        })();
        let code = unsafe { (self.api.handle_error_code)(handle) };
        let error = self.handle_error(handle, false);
        unsafe { (self.api.free_handle)(handle) };
        if first_page && code == JDO_FILE_NOT_FOUND_ERROR {
            self.verify_list_prefix(&path)?;
            return Ok(JindoListPage {
                entries: Vec::new(),
                next_marker: None,
            });
        }
        error?;
        value
    }

    fn verify_list_prefix(&self, path: &CStr) -> OpendalResult<()> {
        self.with_handle(|handle| {
            let mut result = std::ptr::null_mut();
            let mut error = [0 as c_char; JINDO_EXCEPTION_BUFFER_SIZE];
            let status = unsafe {
                paimon_jindo_list_objects(
                    self.api.list_objects,
                    handle,
                    path.as_ptr(),
                    std::ptr::null(),
                    std::ptr::null(),
                    1,
                    std::ptr::null_mut(),
                    &mut result,
                    error.as_mut_ptr(),
                    error.len(),
                )
            };
            if status != 0 {
                let message = unsafe { CStr::from_ptr(error.as_ptr()) }
                    .to_string_lossy()
                    .into_owned();
                return Err(OpendalError::new(
                    ErrorKind::Unexpected,
                    "Jindo list failed with a C++ exception",
                )
                .with_context("message", message));
            }
            if result.is_null() {
                return Err(OpendalError::new(
                    ErrorKind::Unexpected,
                    "Jindo returned an empty list result",
                ));
            }
            unsafe { (self.api.free_list_objects_result)(result) };
            Ok(())
        })
    }

    fn set_list_option(&self, options: JdoPtr, key: &str, value: &str) -> OpendalResult<()> {
        let key = to_cstring(key, "Jindo list option")?;
        let value = to_cstring(value, "Jindo list option")?;
        unsafe { (self.api.set_option)(options, key.as_ptr(), value.as_ptr()) };
        Ok(())
    }

    fn list_dir(
        &self,
        handle: JdoPtr,
        path: *const c_char,
        recursive: bool,
        options: JdoPtr,
    ) -> OpendalResult<JdoPtr> {
        let mut result = std::ptr::null_mut();
        let mut error = [0 as c_char; JINDO_EXCEPTION_BUFFER_SIZE];
        let status = unsafe {
            paimon_jindo_list_dir(
                self.api.list_dir,
                handle,
                path,
                recursive,
                options,
                &mut result,
                error.as_mut_ptr(),
                error.len(),
            )
        };
        if status != 0 {
            let message = unsafe { CStr::from_ptr(error.as_ptr()) }
                .to_string_lossy()
                .into_owned();
            return Err(OpendalError::new(
                ErrorKind::Unexpected,
                "Jindo list failed with a C++ exception",
            )
            .with_context("message", message));
        }
        Ok(result)
    }

    fn file_status_path(&self, status: JdoPtr) -> OpendalResult<String> {
        let full_path = unsafe { c_string((self.api.file_status_path)(status), "Jindo path")? };
        Ok(relative_list_path(
            &self.root,
            &full_path,
            unsafe { (self.api.file_status_type)(status) } == 1,
        ))
    }

    fn file_status_metadata(&self, status: JdoPtr) -> OpendalResult<Metadata> {
        let size = unsafe { (self.api.file_status_size)(status) };
        let mtime = unsafe { (self.api.file_status_mtime)(status) };
        let mut metadata = match unsafe { (self.api.file_status_type)(status) } {
            1 => MetadataBuilder::dir(),
            2 => MetadataBuilder::file(size.max(0) as u64),
            _ => MetadataBuilder::unknown(),
        };
        if mtime > 0 {
            metadata.last_modified(Timestamp::from_millisecond(mtime)?);
        }
        Ok(metadata.build())
    }

    fn read(&self, path: &str, range: BytesRange) -> OpendalResult<Vec<u8>> {
        let object_size = match range {
            BytesRange::Range { size: Some(_), .. } => None,
            _ => Some(self.stat(path)?.content_length()),
        };
        let (offset, size) = match range {
            BytesRange::Range { offset, size } => {
                let size = size.unwrap_or_else(|| object_size.unwrap_or(0).saturating_sub(offset));
                (offset, size)
            }
            BytesRange::Suffix { size } => {
                let object_size = object_size.unwrap_or(0);
                (object_size.saturating_sub(size), size.min(object_size))
            }
        };
        if size == 0 {
            return Ok(Vec::new());
        }
        let offset = i64::try_from(offset).map_err(|source| {
            OpendalError::new(
                ErrorKind::RangeNotSatisfied,
                "Jindo read offset is too large",
            )
            .set_source(source)
        })?;
        let size_i64 = i64::try_from(size).map_err(|source| {
            OpendalError::new(ErrorKind::RangeNotSatisfied, "Jindo read size is too large")
                .set_source(source)
        })?;
        let size_usize = usize::try_from(size).map_err(|source| {
            OpendalError::new(ErrorKind::RangeNotSatisfied, "Jindo read size is too large")
                .set_source(source)
        })?;
        let path = to_cstring(&self.full_path(path), "Jindo path")?;
        let mut buffer = vec![0_u8; size_usize];
        let read = self.with_handle(|handle| {
            Ok(unsafe {
                (self.api.get_object)(
                    handle,
                    path.as_ptr(),
                    buffer.as_mut_ptr().cast(),
                    size_i64,
                    offset,
                    std::ptr::null_mut(),
                )
            })
        })?;
        if read <= 0 {
            return Ok(Vec::new());
        }
        buffer.truncate(read as usize);
        Ok(buffer)
    }

    fn with_handle<T>(&self, call: impl FnOnce(JdoPtr) -> OpendalResult<T>) -> OpendalResult<T> {
        self.with_condition(false, call)
    }

    fn with_condition<T>(
        &self,
        exclusive: bool,
        call: impl FnOnce(JdoPtr) -> OpendalResult<T>,
    ) -> OpendalResult<T> {
        if self.pid != std::process::id() {
            return Err(OpendalError::new(ErrorKind::Unsupported, JINDO_FORK_ERROR));
        }
        let handle = unsafe { (self.api.create_handle)(self.store) };
        if handle.is_null() {
            return Err(OpendalError::new(
                ErrorKind::Unexpected,
                "Jindo failed to create an operation context",
            ));
        }
        let value = call(handle);
        let error = self.handle_error(handle, exclusive);
        unsafe { (self.api.free_handle)(handle) };
        error?;
        value
    }

    fn handle_error(&self, handle: JdoPtr, exclusive: bool) -> OpendalResult<()> {
        let code = unsafe { (self.api.handle_error_code)(handle) };
        if code == 0 {
            return Ok(());
        }
        let message = unsafe {
            let ptr = (self.api.handle_error_message)(handle);
            if ptr.is_null() {
                String::new()
            } else {
                CStr::from_ptr(ptr).to_string_lossy().into_owned()
            }
        };
        let kind = match code {
            // Jindo wraps REST errors in text. Other 409s (e.g. a bucket
            // conflict) must never be reported as losing a snapshot race.
            JDO_REST_HTTP_409_ERROR
                if exclusive && message.contains("<Code>FileAlreadyExists</Code>") =>
            {
                ErrorKind::AlreadyExists
            }
            JDO_FILE_ALREADY_EXISTS_ERROR if exclusive => ErrorKind::AlreadyExists,
            JDO_FILE_NOT_FOUND_ERROR | JDO_REST_HTTP_404_ERROR => ErrorKind::NotFound,
            JDO_REST_HTTP_403_ERROR => ErrorKind::PermissionDenied,
            JDO_REST_HTTP_503_ERROR => ErrorKind::RateLimited,
            _ => ErrorKind::Unexpected,
        };
        let error = OpendalError::new(kind, "Jindo operation failed")
            .with_context("code", code.to_string())
            .with_context("message", message);
        if matches!(code, 2000..=2003 | 6500 | 6502 | 6503) {
            Err(error.set_temporary())
        } else {
            Err(error)
        }
    }

    fn full_path(&self, path: &str) -> String {
        format!("{}{}", self.root, path.trim_start_matches('/'))
    }
}

impl Drop for JindoClient {
    fn drop(&mut self) {
        if self.pid != std::process::id() {
            // These handles belong to the parent process. The child must not
            // call SDK teardown for them.
            self.options = std::ptr::null_mut();
            self.store = std::ptr::null_mut();
            self.initialized = false;
            return;
        }
        let api = Arc::clone(&self.api);
        let options = std::mem::replace(&mut self.options, std::ptr::null_mut()) as usize;
        let store = std::mem::replace(&mut self.store, std::ptr::null_mut()) as usize;
        let initialized = std::mem::replace(&mut self.initialized, false);

        enqueue_jindo_teardown(Box::new(move || {
            let options = options as JdoPtr;
            let store = store as JdoPtr;
            if initialized {
                let handle = unsafe { (api.create_handle)(store) };
                if !handle.is_null() {
                    unsafe {
                        (api.destroy_store)(store);
                        (api.free_handle)(handle);
                    }
                }
            }
            unsafe {
                (api.free_store)(store);
                (api.free_options)(options);
            }
        }));
    }
}

struct FileStatusGuard {
    api: Arc<JindoApi>,
    status: JdoPtr,
}

impl Drop for FileStatusGuard {
    fn drop(&mut self) {
        unsafe { (self.api.free_file_status)(self.status) };
    }
}

struct ObjectMetaGuard {
    _api: Arc<JindoApi>,
    free: FreeObjectMeta,
    result: JdoPtr,
}

impl Drop for ObjectMetaGuard {
    fn drop(&mut self) {
        // SAFETY: This guard exclusively owns the non-null result from get_object_meta.
        unsafe { (self.free)(self.result) };
    }
}

struct OptionsGuard {
    api: Arc<JindoApi>,
    options: JdoPtr,
}

impl Drop for OptionsGuard {
    fn drop(&mut self) {
        unsafe { (self.api.free_options)(self.options) };
    }
}

struct ListDirResultGuard {
    api: Arc<JindoApi>,
    result: JdoPtr,
}

impl Drop for ListDirResultGuard {
    fn drop(&mut self) {
        unsafe { (self.api.free_list_dir_result)(self.result) };
    }
}

unsafe fn c_string(value: *const c_char, name: &str) -> OpendalResult<String> {
    if value.is_null() {
        return Err(OpendalError::new(
            ErrorKind::Unexpected,
            format!("Jindo returned an empty {name}"),
        ));
    }
    Ok(unsafe { CStr::from_ptr(value) }
        .to_string_lossy()
        .into_owned())
}

fn relative_list_path(root: &str, full_path: &str, directory: bool) -> String {
    let mut path = full_path
        .strip_prefix(root)
        .unwrap_or(full_path)
        .trim_start_matches('/')
        .to_string();
    if directory && !path.ends_with('/') {
        path.push('/');
    }
    path
}

fn to_cstring(value: &str, name: &str) -> OpendalResult<CString> {
    CString::new(value).map_err(|source| {
        OpendalError::new(
            ErrorKind::ConfigInvalid,
            format!("{name} contains a NUL byte"),
        )
        .set_source(source)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use axum::body::Body;
    use axum::extract::State;
    #[cfg(target_os = "linux")]
    use axum::http::HeaderMap;
    use axum::http::{Method, Response, StatusCode, Uri};
    use axum::Router;

    fn wait_for_jindo_teardown() -> bool {
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        enqueue_jindo_teardown(Box::new(move || {
            let _ = done_tx.send(());
        }));
        done_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .is_ok()
    }

    #[test]
    fn test_use_jindo() {
        assert!(!use_jindo(&HashMap::new()).unwrap());
        assert!(use_jindo(&HashMap::from([(
            OSS_IMPL.to_string(),
            "JINDO".to_string()
        )]))
        .unwrap());
        assert!(!use_jindo(&HashMap::from([(
            OSS_IMPL.to_string(),
            "legacy".to_string()
        )]))
        .unwrap());
        assert!(use_jindo(&HashMap::from([(
            OSS_IMPL.to_string(),
            "unknown".to_string()
        )]))
        .is_err());
    }

    #[test]
    fn test_parse_config() {
        let config = jindo_config_parse(HashMap::from([
            (OSS_IMPL.to_string(), JINDO_IMPL.to_string()),
            (
                JINDO_LIBRARY_PATH.to_string(),
                "/path/to/libjindosdk_c.so".to_string(),
            ),
            (
                "fs.oss.endpoint".to_string(),
                "https://oss-cn-hangzhou.aliyuncs.com".to_string(),
            ),
        ]))
        .unwrap();
        assert_eq!(
            config.library_path.as_deref(),
            Some(Path::new("/path/to/libjindosdk_c.so"))
        );
        assert_eq!(config.user, DEFAULT_JINDO_USER);
        let cpus = std::thread::available_parallelism().map_or(1, usize::from);
        assert_eq!(config.max_concurrent_reads, cpus.min(8) * 8);
        assert_eq!(
            config.properties.get("fs.oss.endpoint").map(String::as_str),
            Some("oss-cn-hangzhou.aliyuncs.com")
        );
        assert_eq!(
            config.properties.get(OSS_HTTPS_ENABLE).map(String::as_str),
            Some("true")
        );
        assert_eq!(
            config.properties.get("logger.appender").map(String::as_str),
            Some("file")
        );
        assert!(!config.properties.contains_key(OSS_IMPL));
        assert!(!config.properties.contains_key(JINDO_MAX_CONCURRENT_READS));
        assert_eq!(
            config
                .properties
                .get(OSS_USER_AGENT_FEATURES)
                .map(String::as_str),
            Some("paimon-rust")
        );
    }

    #[test]
    fn test_jindo_user_agent_from_catalog_options() {
        let config = jindo_config_parse(HashMap::from([
            (
                USER_AGENT_MODULE.to_string(),
                "training-app/1.0".to_string(),
            ),
            (
                USER_AGENT_FEATURES.to_string(),
                "sdk-v2 training".to_string(),
            ),
            (USER_AGENT_EXTENDED.to_string(), "env=prod".to_string()),
            (
                DLF_ACCESS_TRACKING_EXTENDED_INFO.to_string(),
                "username=test@example.com".to_string(),
            ),
        ]))
        .unwrap();
        assert_eq!(
            config
                .properties
                .get(OSS_USER_AGENT_MODULE)
                .map(String::as_str),
            Some("training-app/1.0")
        );
        assert_eq!(
            config
                .properties
                .get(OSS_USER_AGENT_FEATURES)
                .map(String::as_str),
            Some("paimon-rust sdk-v2 training")
        );
        assert_eq!(
            config
                .properties
                .get(OSS_USER_AGENT_EXTENDED)
                .map(String::as_str),
            Some("env=prod username=test@example.com")
        );
    }

    #[test]
    fn test_jindo_oss_user_agent_options_take_precedence() {
        let config = jindo_config_parse(HashMap::from([
            (USER_AGENT_MODULE.to_string(), "common/1.0".to_string()),
            (OSS_USER_AGENT_MODULE.to_string(), "oss/1.0".to_string()),
            (USER_AGENT_FEATURES.to_string(), "common".to_string()),
            (
                OSS_USER_AGENT_FEATURES.to_string(),
                "oss paimon-rust".to_string(),
            ),
            (USER_AGENT_EXTENDED.to_string(), "common-info".to_string()),
            (OSS_USER_AGENT_EXTENDED.to_string(), "oss-info".to_string()),
        ]))
        .unwrap();
        assert_eq!(
            config
                .properties
                .get(OSS_USER_AGENT_MODULE)
                .map(String::as_str),
            Some("oss/1.0")
        );
        assert_eq!(
            config
                .properties
                .get(OSS_USER_AGENT_FEATURES)
                .map(String::as_str),
            Some("oss paimon-rust")
        );
        assert_eq!(
            config
                .properties
                .get(OSS_USER_AGENT_EXTENDED)
                .map(String::as_str),
            Some("oss-info")
        );
    }

    #[test]
    fn test_default_request_limit_is_bounded() {
        assert_eq!(default_request_limit(1), 8);
        assert_eq!(default_request_limit(2), 16);
        assert_eq!(default_request_limit(8), 64);
        assert_eq!(default_request_limit(usize::MAX), 64);
    }

    #[test]
    fn test_parse_max_concurrent_reads() {
        for limit in [6, 128] {
            let config = jindo_config_parse(HashMap::from([(
                JINDO_MAX_CONCURRENT_READS.to_string(),
                limit.to_string(),
            )]))
            .unwrap();
            assert_eq!(config.max_concurrent_reads, limit);
            assert!(!config.properties.contains_key(JINDO_MAX_CONCURRENT_READS));

            let client = LazyJindoClient::new(config, "bucket".to_string());
            assert_eq!(client.request_gate.available_permits(), limit);
        }

        for invalid in ["0", "-1", "invalid", "18446744073709551615"] {
            assert!(jindo_config_parse(HashMap::from([(
                JINDO_MAX_CONCURRENT_READS.to_string(),
                invalid.to_string(),
            )]))
            .is_err());
        }
    }

    #[tokio::test]
    async fn test_read_gate_limits_blocking_calls() {
        let gate = Arc::new(Semaphore::new(2));
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::new();
        for _ in 0..6 {
            let gate = Arc::clone(&gate);
            let active = Arc::clone(&active);
            let peak = Arc::clone(&peak);
            tasks.push(tokio::spawn(run_blocking_with_gate(gate, move || {
                let current = active.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(current, Ordering::SeqCst);
                std::thread::sleep(std::time::Duration::from_millis(20));
                active.fetch_sub(1, Ordering::SeqCst);
                Ok(())
            })));
        }
        for task in tasks {
            task.await.unwrap().unwrap();
        }
        assert_eq!(peak.load(Ordering::SeqCst), 2);
        assert_eq!(gate.available_permits(), 2);
    }

    #[tokio::test]
    async fn test_cancelled_waiter_does_not_release_in_flight_permit() {
        let gate = Arc::new(Semaphore::new(1));
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let task = tokio::spawn(run_blocking_with_gate(Arc::clone(&gate), move || {
            started_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            Ok(())
        }));
        started_rx.await.unwrap();
        assert_eq!(gate.available_permits(), 0);

        task.abort();
        tokio::task::yield_now().await;
        assert_eq!(gate.available_permits(), 0);

        release_tx.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while gate.available_permits() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(gate.available_permits(), 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn test_teardown_does_not_block_async_runtime() {
        let (returned_tx, returned_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel();
        let returned_before_timeout = Arc::new(AtomicBool::new(false));
        let observed = Arc::clone(&returned_before_timeout);
        let watchdog = std::thread::spawn(move || {
            observed.store(
                returned_rx
                    .recv_timeout(std::time::Duration::from_millis(500))
                    .is_ok(),
                Ordering::SeqCst,
            );
            release_tx.send(()).unwrap();
        });

        enqueue_jindo_teardown(Box::new(move || {
            release_rx.recv().unwrap();
            done_tx.send(()).unwrap();
        }));
        let _ = returned_tx.send(());

        tokio::time::timeout(std::time::Duration::from_secs(2), done_rx)
            .await
            .unwrap()
            .unwrap();
        watchdog.join().unwrap();
        assert!(returned_before_timeout.load(Ordering::SeqCst));
    }

    #[cfg(target_os = "linux")]
    async fn assert_operator_rejects_reuse_after_fork(operator: Operator) {
        operator.stat("objects/data.bin").await.unwrap();

        let child_pid = unsafe { libc::fork() };
        assert!(child_pid >= 0, "fork failed");
        if child_pid == 0 {
            let success = std::thread::spawn(move || {
                let runtime = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(runtime) => runtime,
                    Err(_) => return false,
                };
                let rejected = runtime.block_on(async {
                    match operator.stat("objects/data.bin").await {
                        Ok(_) => false,
                        Err(error) => {
                            error.kind() == ErrorKind::Unsupported
                                && error.to_string().contains("after process fork")
                        }
                    }
                });
                drop(operator);
                rejected
            })
            .join()
            .unwrap_or(false);
            unsafe { libc::_exit(i32::from(!success)) };
        }

        let (status, timed_out) = tokio::task::spawn_blocking(move || {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            loop {
                let mut status = 0;
                let waited = unsafe { libc::waitpid(child_pid, &mut status, libc::WNOHANG) };
                if waited == child_pid {
                    return std::io::Result::Ok((status, false));
                }
                if waited < 0 {
                    let error = std::io::Error::last_os_error();
                    if error.kind() != std::io::ErrorKind::Interrupted {
                        return Err(error);
                    }
                }
                if std::time::Instant::now() >= deadline {
                    unsafe { libc::kill(child_pid, libc::SIGKILL) };
                    loop {
                        let waited = unsafe { libc::waitpid(child_pid, &mut status, 0) };
                        if waited == child_pid {
                            return Ok((status, true));
                        }
                        let error = std::io::Error::last_os_error();
                        if error.kind() != std::io::ErrorKind::Interrupted {
                            return Err(error);
                        }
                    }
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
        })
        .await
        .unwrap()
        .unwrap();
        assert!(!timed_out, "Jindo child process hung after fork");
        assert!(libc::WIFEXITED(status));
        assert_eq!(libc::WEXITSTATUS(status), 0);

        // The parent-side client and teardown worker remain usable.
        assert!(operator.stat("objects/data.bin").await.unwrap().is_file());
        drop(operator);
        assert!(wait_for_jindo_teardown());
    }

    #[test]
    fn test_parse_config_preserves_endpoint_protocol() {
        for (endpoint, configured, expected) in [
            ("http://localhost:9000", None, Some("false")),
            ("HTTPS://localhost:9000", None, Some("true")),
            ("https://localhost:9000", Some("false"), Some("false")),
            ("localhost:9000", Some("true"), Some("true")),
            ("localhost:9000", None, None),
        ] {
            let mut props = HashMap::from([(OSS_ENDPOINT.to_string(), endpoint.to_string())]);
            if let Some(configured) = configured {
                props.insert(OSS_HTTPS_ENABLE.to_string(), configured.to_string());
            }
            let config = jindo_config_parse(props).unwrap();
            assert_eq!(
                config.properties.get(OSS_ENDPOINT).map(String::as_str),
                Some(
                    endpoint
                        .split_once("://")
                        .map_or(endpoint, |(_, host)| host)
                )
            );
            assert_eq!(
                config.properties.get(OSS_HTTPS_ENABLE).map(String::as_str),
                expected
            );
        }
    }

    #[test]
    fn test_explicit_library_path_is_exclusive() {
        let path = Path::new("/custom/libjindosdk_c.so");
        assert_eq!(library_candidates(Some(path)), vec![path]);
    }

    #[tokio::test]
    async fn test_build_does_not_load_sdk() {
        let config = JindoStorageConfig {
            library_path: Some(PathBuf::from("/missing/libjindosdk_c.so")),
            user: DEFAULT_JINDO_USER.to_string(),
            max_concurrent_reads: 1,
            properties: HashMap::new(),
        };
        let operator = jindo_config_build(&config, "bucket").unwrap();
        assert!(operator.info().capability().list());
        assert!(operator.info().capability().write_with_if_not_exists());
        // Never send a write through another service when Jindo is missing.
        assert_eq!(
            operator.write("key", "data").await.unwrap_err().kind(),
            ErrorKind::ConfigInvalid
        );
    }

    #[tokio::test]
    #[ignore = "requires pyjindosdk"]
    async fn test_real_sdk_writes() {
        oss_native::tests::check_writes(
            "jindo",
            HashMap::from([
                (
                    JINDO_LIBRARY_PATH.to_owned(),
                    std::env::var("PAIMON_JINDO_SDK_LIBRARY").unwrap(),
                ),
                ("fs.oss.second.level.domain.enable".into(), "true".into()),
            ]),
        )
        .await;
        // Drain both the metadata and data clients before the test process
        // starts tearing down the SDK's global C++ state.
        assert!(wait_for_jindo_teardown());
    }

    #[test]
    fn test_relative_list_path() {
        assert_eq!(
            relative_list_path(
                "oss://bucket/",
                "oss://bucket/table/snapshot/snapshot-1",
                false
            ),
            "table/snapshot/snapshot-1"
        );
        assert_eq!(
            relative_list_path("oss://bucket/", "table/snapshot", true),
            "table/snapshot/"
        );
    }

    #[cfg(target_os = "linux")]
    #[derive(Clone, Default)]
    struct OssMockState {
        stat_requests: Arc<AtomicUsize>,
        list_page_requests: Arc<AtomicUsize>,
        range_requests: Arc<AtomicUsize>,
        unavailable_requests: Arc<AtomicUsize>,
        user_agents: Arc<Mutex<Vec<String>>>,
    }

    #[cfg(target_os = "linux")]
    async fn oss_mock(
        State(state): State<OssMockState>,
        method: Method,
        uri: Uri,
        headers: HeaderMap,
    ) -> Response<Body> {
        const DATA: &[u8] = b"0123456789";
        state.user_agents.lock().unwrap().push(
            headers
                .get("user-agent")
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default()
                .to_string(),
        );
        if method == Method::HEAD {
            if uri.path().ends_with("/collision") {
                return Response::builder()
                    .status(StatusCode::OK)
                    .header("content-length", DATA.len())
                    .header("etag", "\"jindo-test-collision\"")
                    .header("last-modified", "Mon, 01 Jan 2024 00:00:00 GMT")
                    .header("x-oss-object-type", "Normal")
                    .header("x-oss-storage-class", "Standard")
                    .header("x-oss-request-id", "jindo-test-collision")
                    .body(Body::empty())
                    .unwrap();
            }
            if !uri.path().contains("data.bin") {
                return Response::builder()
                    .status(StatusCode::NOT_FOUND)
                    .header("x-oss-request-id", "jindo-test-not-found")
                    .body(Body::empty())
                    .unwrap();
            }
            state.stat_requests.fetch_add(1, Ordering::SeqCst);
            return Response::builder()
                .status(StatusCode::OK)
                .header("content-length", DATA.len())
                .header("etag", "\"jindo-test-etag\"")
                .header("last-modified", "Mon, 01 Jan 2024 00:00:00 GMT")
                .header("x-oss-object-type", "Normal")
                .header("x-oss-storage-class", "Standard")
                .header("x-oss-request-id", "jindo-test-stat")
                .body(Body::empty())
                .unwrap();
        }

        if method == Method::GET {
            if uri.path().starts_with("/missing-bucket/") {
                return Response::builder()
                    .status(StatusCode::NOT_FOUND)
                    .header("content-type", "application/xml")
                    .header("x-oss-request-id", "jindo-test-bucket-not-found")
                    .body(Body::from(
                        r#"<?xml version="1.0" encoding="UTF-8"?>
<Error><Code>NoSuchBucket</Code><Message>missing bucket</Message>
<RequestId>jindo-test-bucket-not-found</RequestId></Error>"#,
                    ))
                    .unwrap();
            }
            if let Some(range) = headers.get("range") {
                if uri.path().contains("unavailable.bin") {
                    state.unavailable_requests.fetch_add(1, Ordering::SeqCst);
                    return Response::builder()
                        .status(StatusCode::SERVICE_UNAVAILABLE)
                        .header("content-type", "application/xml")
                        .header("x-oss-request-id", "jindo-test-unavailable")
                        .body(Body::from(
                            r#"<?xml version="1.0" encoding="UTF-8"?>
<Error><Code>ServiceUnavailable</Code><Message>try later</Message>
<RequestId>jindo-test-unavailable</RequestId></Error>"#,
                        ))
                        .unwrap();
                }
                state.range_requests.fetch_add(1, Ordering::SeqCst);
                assert_eq!(range, "bytes=2-5");
                return Response::builder()
                    .status(StatusCode::PARTIAL_CONTENT)
                    .header("content-length", 4)
                    .header("content-range", "bytes 2-5/10")
                    .header("etag", "\"jindo-test-etag\"")
                    .header("x-oss-request-id", "jindo-test-range")
                    .body(Body::from(&DATA[2..6]))
                    .unwrap();
            }

            let query = uri.query().unwrap_or_default();
            let parameters = url::form_urlencoded::parse(query.as_bytes())
                .into_owned()
                .collect::<HashMap<_, _>>();
            let prefix = parameters.get("prefix").cloned().unwrap_or_default();
            let marker = parameters.get("marker").cloned();
            if prefix.starts_with("forbidden/") {
                return Response::builder()
                    .status(StatusCode::FORBIDDEN)
                    .header("content-type", "application/xml")
                    .header("x-oss-request-id", "jindo-test-forbidden")
                    .body(Body::from(
                        r#"<?xml version="1.0" encoding="UTF-8"?>
<Error><Code>AccessDenied</Code><Message>denied</Message>
<RequestId>jindo-test-forbidden</RequestId></Error>"#,
                    ))
                    .unwrap();
            }
            if prefix.starts_with("broken-page/") && marker.is_some() {
                return Response::builder()
                    .status(StatusCode::NOT_FOUND)
                    .header("content-type", "application/xml")
                    .header("x-oss-request-id", "jindo-test-page-not-found")
                    .body(Body::from(
                        r#"<?xml version="1.0" encoding="UTF-8"?>
<Error><Code>NoSuchKey</Code><Message>missing page</Message>
<RequestId>jindo-test-page-not-found</RequestId></Error>"#,
                    ))
                    .unwrap();
            }
            if prefix.contains("missing.bin")
                || prefix.starts_with("empty/")
                || prefix.starts_with("empty-table/")
            {
                let body = format!(
                    r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://doc.oss-cn-hangzhou.aliyuncs.com">
  <Name>jindo-test-bucket</Name>
  <Prefix>{prefix}</Prefix>
  <MaxKeys>1</MaxKeys>
  <IsTruncated>false</IsTruncated>
</ListBucketResult>"#
                );
                return Response::builder()
                    .status(StatusCode::OK)
                    .header("content-type", "application/xml")
                    .header("content-length", body.len())
                    .header("x-oss-request-id", "jindo-test-empty-list")
                    .body(Body::from(body))
                    .unwrap();
            }
            let probe = parameters.get("max-keys").map(String::as_str) == Some("1");
            let (key, truncated, next_marker) = if probe {
                let key = if prefix.starts_with("broken-page/") {
                    "broken-page/a.bin"
                } else {
                    "objects/a.bin"
                };
                (key, "false", "")
            } else if prefix.starts_with("broken-page/") {
                ("broken-page/a.bin", "true", "broken-page/a.bin")
            } else if marker.as_deref() == Some("objects/a.bin") {
                ("objects/b.bin", "false", "")
            } else {
                ("objects/a.bin", "true", "objects/a.bin")
            };
            if !probe {
                state.list_page_requests.fetch_add(1, Ordering::SeqCst);
            }
            let body = format!(
                r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://doc.oss-cn-hangzhou.aliyuncs.com">
  <Name>jindo-test-bucket</Name>
  <Prefix>{prefix}</Prefix>
  <Marker>{}</Marker>
  <MaxKeys>1</MaxKeys>
  <IsTruncated>{truncated}</IsTruncated>
  <NextMarker>{next_marker}</NextMarker>
  <Contents>
    <Key>{key}</Key>
    <LastModified>2024-01-01T00:00:00.000Z</LastModified>
    <ETag>&quot;jindo-test-etag&quot;</ETag>
    <Type>Normal</Type>
    <Size>10</Size>
    <StorageClass>Standard</StorageClass>
  </Contents>
</ListBucketResult>"#,
                marker.unwrap_or_default()
            );
            return Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "application/xml")
                .header("content-length", body.len())
                .header("x-oss-request-id", "jindo-test-list")
                .body(Body::from(body))
                .unwrap();
        }

        Response::builder()
            .status(StatusCode::METHOD_NOT_ALLOWED)
            .body(Body::empty())
            .unwrap()
    }

    #[derive(Clone, Default)]
    struct FileOnlyMockState(Arc<Mutex<Vec<(String, String)>>>);

    async fn file_only_mock(
        State(state): State<FileOnlyMockState>,
        method: Method,
        uri: Uri,
    ) -> Response<Body> {
        state
            .0
            .lock()
            .unwrap()
            .push((method.to_string(), uri.path().to_string()));
        if method == Method::HEAD {
            let name = uri.path().rsplit('/').next().unwrap_or_default();
            let status = match name {
                "data.bin" | "empty.bin" => StatusCode::OK,
                "denied.bin" => StatusCode::FORBIDDEN,
                "unavailable.bin" => StatusCode::SERVICE_UNAVAILABLE,
                _ => StatusCode::NOT_FOUND,
            };
            return Response::builder()
                .status(status)
                .header("content-length", if name == "data.bin" { 10 } else { 0 })
                .header("etag", "\"file-only-test\"")
                .header("last-modified", "Mon, 01 Jan 2024 00:00:00 GMT")
                .header("x-oss-object-type", "Normal")
                .header("x-oss-request-id", "file-only-test")
                .body(Body::empty())
                .unwrap();
        }
        let parameters = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            .into_owned()
            .collect::<HashMap<_, _>>();
        let prefix = parameters.get("prefix").cloned().unwrap_or_default();
        let contents = if prefix.starts_with("directory") {
            "<Contents><Key>directory/child</Key><Size>1</Size><LastModified>2024-01-01T00:00:00.000Z</LastModified><ETag>test</ETag><Type>Normal</Type><StorageClass>Standard</StorageClass></Contents>"
        } else {
            ""
        };
        let body = format!("<ListBucketResult><Name>file-only-test</Name><Prefix>{prefix}</Prefix><MaxKeys>1</MaxKeys><IsTruncated>false</IsTruncated>{contents}</ListBucketResult>");
        Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "application/xml")
            .header("content-length", body.len())
            .body(Body::from(body))
            .unwrap()
    }

    #[tokio::test]
    #[ignore = "requires pyjindosdk"]
    async fn test_real_sdk_file_only_stat_uses_single_head() {
        let library = std::env::var("PAIMON_JINDO_SDK_LIBRARY").unwrap();
        let state = FileOnlyMockState::default();
        let app = Router::new()
            .fallback(file_only_mock)
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let properties = HashMap::from([
            (OSS_IMPL.to_string(), JINDO_IMPL.to_string()),
            (JINDO_LIBRARY_PATH.to_string(), library),
            (OSS_ENDPOINT.to_string(), format!("http://{endpoint}")),
            ("fs.oss.accessKeyId".to_string(), "test-key".to_string()),
            (
                "fs.oss.accessKeySecret".to_string(),
                "test-secret".to_string(),
            ),
            (
                "fs.oss.second.level.domain.enable".to_string(),
                "true".to_string(),
            ),
            ("fs.oss.retry.count".to_string(), "0".to_string()),
        ]);
        let io = crate::io::FileIOBuilder::new("oss")
            .with_props(properties.clone())
            .build()
            .unwrap();
        for (name, expected) in [
            ("data.bin", true),
            ("empty.bin", true),
            ("missing.bin", false),
            ("directory", false),
        ] {
            state.0.lock().unwrap().clear();
            assert_eq!(
                io.exists_file(&format!("oss://file-only-test/{name}"))
                    .await
                    .unwrap(),
                expected
            );
            assert_eq!(
                *state.0.lock().unwrap(),
                [("HEAD".to_string(), format!("/file-only-test/{name}"))]
            );
        }
        for (name, expected) in [
            ("denied.bin", ErrorKind::PermissionDenied),
            ("unavailable.bin", ErrorKind::RateLimited),
        ] {
            let error = io
                .exists_file(&format!("oss://file-only-test/{name}"))
                .await
                .unwrap_err();
            match error {
                crate::Error::IoUnexpected { source, .. } => assert_eq!(source.kind(), expected),
                other => panic!("unexpected error: {other:?}"),
            }
        }
        state.0.lock().unwrap().clear();
        assert!(io
            .exists_dir("oss://file-only-test/directory")
            .await
            .unwrap());
        assert!(state
            .0
            .lock()
            .unwrap()
            .iter()
            .any(|(method, _)| method == "GET"));
        state.0.lock().unwrap().clear();
        assert!(!io.exists("oss://file-only-test/missing.bin").await.unwrap());
        assert_eq!(
            state.0.lock().unwrap().len(),
            3,
            "generic filesystem probe keeps directory fallback"
        );
        let config = jindo_config_parse(properties).unwrap();
        state.0.lock().unwrap().clear();
        let error = run_blocking(move || {
            let mut client = JindoClient::new(&config, "file-only-test")?;
            let mut api = unsafe { JindoApi::load_path(config.library_path.as_deref().unwrap()) }?;
            api.object_meta = None;
            client.api = Arc::new(api);
            client.stat_file("missing.bin")
        })
        .await
        .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::NotFound);
        assert_eq!(
            state.0.lock().unwrap().len(),
            3,
            "SDKs without optional metadata symbols retain filesystem stat"
        );
        drop(io);
        assert!(wait_for_jindo_teardown());
        server.abort();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    #[ignore = "requires pyjindosdk"]
    async fn test_real_sdk_io_and_failure_mapping() {
        let library_path = std::env::var("PAIMON_JINDO_SDK_LIBRARY")
            .expect("PAIMON_JINDO_SDK_LIBRARY must point to the real Jindo SDK");
        let state = OssMockState::default();
        let app = Router::new().fallback(oss_mock).with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let properties = HashMap::from([
            (OSS_IMPL.to_string(), JINDO_IMPL.to_string()),
            (JINDO_LIBRARY_PATH.to_string(), library_path),
            (OSS_ENDPOINT.to_string(), format!("http://{address}")),
            (
                "fs.oss.accessKeyId".to_string(),
                "test-access-key".to_string(),
            ),
            (
                "fs.oss.accessKeySecret".to_string(),
                "test-access-secret".to_string(),
            ),
            (
                "fs.oss.second.level.domain.enable".to_string(),
                "true".to_string(),
            ),
            ("fs.oss.retry.count".to_string(), "0".to_string()),
            (
                USER_AGENT_MODULE.to_string(),
                "training-app/1.0".to_string(),
            ),
            (
                USER_AGENT_FEATURES.to_string(),
                "sdk-v2 training".to_string(),
            ),
            (USER_AGENT_EXTENDED.to_string(), "env=test".to_string()),
        ]);
        let config = jindo_config_parse(properties.clone()).unwrap();
        let operator = jindo_config_build(&config, "jindo-test-bucket").unwrap();

        let metadata = operator.stat("objects/data.bin").await.unwrap();
        assert!(metadata.is_file());

        let entries = operator.list("objects/").await.unwrap();
        assert_eq!(
            entries.iter().map(|entry| entry.path()).collect::<Vec<_>>(),
            ["objects/a.bin", "objects/b.bin"]
        );
        assert!(operator.list("empty/").await.unwrap().is_empty());

        let missing_bucket_operator = jindo_config_build(&config, "missing-bucket").unwrap();
        let missing_bucket = missing_bucket_operator.list("empty/").await.unwrap_err();
        assert_eq!(missing_bucket.kind(), ErrorKind::NotFound);

        let later_not_found = operator.list("broken-page/").await.unwrap_err();
        assert_eq!(later_not_found.kind(), ErrorKind::NotFound);

        let forbidden = operator.list("forbidden/").await.unwrap_err();
        assert_eq!(forbidden.kind(), ErrorKind::PermissionDenied);

        let file_io = crate::io::FileIOBuilder::new("oss")
            .with_props(properties)
            .build()
            .unwrap();
        let snapshots = crate::table::SnapshotManager::new(
            file_io,
            "oss://jindo-test-bucket/empty-table".to_string(),
        );
        assert_eq!(snapshots.get_latest_snapshot_id().await.unwrap(), None);
        assert_eq!(snapshots.earliest_snapshot_id().await.unwrap(), None);
        let branch_snapshots = snapshots.with_branch("dev");
        assert_eq!(
            branch_snapshots.get_latest_snapshot_id().await.unwrap(),
            None
        );
        assert_eq!(branch_snapshots.earliest_snapshot_id().await.unwrap(), None);

        let reader = operator.reader("objects/data.bin").await.unwrap();
        assert_eq!(reader.read(2..6).await.unwrap().to_bytes(), &b"2345"[..]);

        let not_found = operator.stat("objects/missing.bin").await.unwrap_err();
        assert_eq!(not_found.kind(), ErrorKind::NotFound);

        let reader = operator.reader("objects/unavailable.bin").await.unwrap();
        let unavailable = reader.read(0..4).await.unwrap_err();
        assert_eq!(unavailable.kind(), ErrorKind::RateLimited);
        assert!(unavailable.is_temporary());

        let collision = operator.list("collision/").await.unwrap_err();
        assert_eq!(collision.kind(), ErrorKind::Unexpected);
        assert!(collision
            .to_string()
            .contains("Jindo list failed with a C++ exception"));

        assert_eq!(state.stat_requests.load(Ordering::SeqCst), 1);
        assert_eq!(state.list_page_requests.load(Ordering::SeqCst), 3);
        assert_eq!(state.range_requests.load(Ordering::SeqCst), 1);
        assert_eq!(state.unavailable_requests.load(Ordering::SeqCst), 1);
        {
            let user_agents = state.user_agents.lock().unwrap();
            assert!(!user_agents.is_empty());
            assert!(
                user_agents.iter().all(|value| {
                    value.contains("training-app/1.0")
                        && value.contains("paimon-rust")
                        && value.contains("sdk-v2")
                        && value.contains("training")
                        && value.contains("env=test")
                }),
                "unexpected Jindo User-Agent: {user_agents:?}"
            );
        }

        let fork_operator = jindo_config_build(&config, "jindo-test-bucket").unwrap();
        assert_operator_rejects_reuse_after_fork(fork_operator).await;
        server.abort();
    }
}
