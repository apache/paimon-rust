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

use snafu::prelude::*;

pub(crate) const JINDO_FORK_ERROR: &str =
    "Jindo SDK cannot be reused after process fork; use spawn or avoid initializing Jindo in the parent process";
pub(crate) const OSS_CPP_FORK_ERROR: &str =
    "OSS C++ SDK cannot be used after fork; use spawn workers";

/// Result type used in paimon.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Error type for paimon.
#[derive(Debug, Snafu)]
pub enum Error {
    /// A configured resource budget could not admit the requested reservation.
    #[snafu(display("Paimon resource exhausted: {}", message))]
    ResourceExhausted { message: String },
    /// A staged row-ID range no longer matches the current data-file layout.
    ///
    /// `current_row_count` is present only for a DELETE whose physical file
    /// still exists with different row-ID metadata. Logical DML conflicts and
    /// uncertain publication outcomes must not be classified as this error.
    #[snafu(display(
        "{}",
        row_id_existence_conflict_message(
            file_name,
            first_row_id,
            row_count,
            bucket,
            current_first_row_id,
            current_row_count
        )
    ))]
    RowIdExistenceConflict {
        file_name: String,
        first_row_id: Option<i64>,
        row_count: i64,
        bucket: i32,
        current_first_row_id: Option<i64>,
        current_row_count: Option<i64>,
    },
    /// A row was absent from the selected snapshot or removed by a deletion vector.
    #[snafu(display("{message}. Row IDs not found or deleted: {row_ids:?}"))]
    RowIdNotFound { row_ids: Vec<i64>, message: String },
    /// Invalid input independent of the target snapshot (negative or duplicate IDs).
    #[snafu(display("{}", message))]
    InvalidRowId { message: String },
    /// A proposed publication conflicts with current table or index metadata.
    #[snafu(display("{}", message))]
    CommitConflict { message: String },
    /// Configuration that can only be changed before the first effective write.
    #[snafu(display("{} must be called before any write operation", method))]
    WriterAlreadyStarted { method: &'static str },
    /// A batch cannot be normalized to the selected write schema.
    #[snafu(display("{message}: {source}"))]
    WriteSchemaMismatch {
        message: String,
        source: Box<dyn std::error::Error + Send + Sync + 'static>,
    },
    #[snafu(whatever, display("Paimon data invalid for {}: {:?}", message, source))]
    DataInvalid {
        message: String,
        /// see https://github.com/shepmaster/snafu/issues/446
        #[snafu(source(from(Box<dyn std::error::Error + Send + Sync + 'static>, Some)))]
        source: Option<Box<dyn std::error::Error + Send + Sync + 'static>>,
    },
    #[snafu(
        visibility(pub(crate)),
        display("Paimon hitting unsupported error {}", message)
    )]
    Unsupported { message: String },
    #[snafu(
        visibility(pub(crate)),
        display("Paimon hitting unexpected error {}: {:?}", message, source)
    )]
    UnexpectedError {
        message: String,
        #[snafu(source(false))]
        source: Option<Box<dyn std::error::Error + Send + Sync + 'static>>,
    },
    #[snafu(
        visibility(pub(crate)),
        display("Paimon data type invalid for {}", message)
    )]
    DataTypeInvalid { message: String },
    #[snafu(
        visibility(pub(crate)),
        display("Paimon hitting unexpected error {}: {:?}", message, source)
    )]
    IoUnexpected {
        message: String,
        #[snafu(source(from(opendal::Error, Box::new)))]
        source: Box<opendal::Error>,
    },
    #[snafu(
        visibility(pub(crate)),
        display("Paimon hitting unsupported io error {}", message)
    )]
    IoUnsupported { message: String },
    #[snafu(display("{}", message))]
    ProcessForkUnsupported { message: String },
    #[snafu(
        visibility(pub(crate)),
        display("Paimon hitting invalid config: {}", message)
    )]
    ConfigInvalid { message: String },
    #[snafu(
        visibility(pub(crate)),
        display("Paimon hitting unexpected avro error {}: {:?}", message, source)
    )]
    DataUnexpected {
        message: String,
        source: Box<apache_avro::Error>,
    },
    #[snafu(
        visibility(pub(crate)),
        display("Paimon hitting invalid file index format: {}", message)
    )]
    FileIndexFormatInvalid { message: String },

    #[snafu(
        visibility(pub(crate)),
        display("Paimon hitting unexpected parquet error: {}", message)
    )]
    ParquetDataUnexpected {
        message: String,
        source: Box<parquet::errors::ParquetError>,
    },

    // ======================= catalog errors ===============================
    #[snafu(display("Database {} already exists.", database))]
    DatabaseAlreadyExist { database: String },
    #[snafu(display("Database {} does not exist.", database))]
    DatabaseNotExist { database: String },
    #[snafu(display("Database {} is not empty.", database))]
    DatabaseNotEmpty { database: String },
    #[snafu(display("Table {} already exists.", full_name))]
    TableAlreadyExist { full_name: String },
    #[snafu(display("Table {} does not exist.", full_name))]
    TableNotExist { full_name: String },
    #[snafu(display("Snapshot {} does not exist.", snapshot_id))]
    SnapshotNotExist { snapshot_id: i64 },
    #[snafu(display("Tag {} already exists.", tag_name))]
    TagAlreadyExist { tag_name: String },
    #[snafu(display("Tag {} does not exist.", tag_name))]
    TagNotExist { tag_name: String },
    #[snafu(display("Branch {} of table {} already exists.", branch_name, full_name))]
    BranchAlreadyExist {
        full_name: String,
        branch_name: String,
    },
    #[snafu(display("Branch {} of table {} does not exist.", branch_name, full_name))]
    BranchNotExist {
        full_name: String,
        branch_name: String,
    },
    #[snafu(display("View {} already exists.", full_name))]
    ViewAlreadyExist { full_name: String },
    #[snafu(display("View {} does not exist.", full_name))]
    ViewNotExist { full_name: String },
    #[snafu(display("Dialect {} already exists in view {}.", dialect, full_name))]
    DialectAlreadyExist { full_name: String, dialect: String },
    #[snafu(display("Dialect {} does not exist in view {}.", dialect, full_name))]
    DialectNotExist { full_name: String, dialect: String },
    #[snafu(display("Function {} does not exist.", full_name))]
    FunctionNotExist { full_name: String },
    #[snafu(display("Function {} already exists.", full_name))]
    FunctionAlreadyExist { full_name: String },
    #[snafu(display("Column {} already exists in table {}.", column, full_name))]
    ColumnAlreadyExist { full_name: String, column: String },
    #[snafu(display("Column {} does not exist in table {}.", column, full_name))]
    ColumnNotExist { full_name: String, column: String },
    #[snafu(display("Invalid identifier: {}", message))]
    IdentifierInvalid { message: String },

    // ======================= REST API errors ===============================
    #[snafu(display("{}", source))]
    RestApi {
        #[snafu(source)]
        source: crate::api::rest_error::RestError,
    },
}

fn row_id_existence_conflict_message(
    file_name: &str,
    first_row_id: &Option<i64>,
    row_count: &i64,
    bucket: &i32,
    current_first_row_id: &Option<i64>,
    current_row_count: &Option<i64>,
) -> String {
    let first_row_id = first_row_id.map_or_else(|| "null".into(), |value| value.to_string());
    if let Some(current_row_count) = current_row_count {
        let current_first_row_id =
            current_first_row_id.map_or_else(|| "null".into(), |value| value.to_string());
        format!(
            "Row ID existence conflict: DELETE for file '{file_name}' references \
             firstRowId={first_row_id}, rowCount={row_count} in bucket {bucket}, but the current \
             file has firstRowId={current_first_row_id}, rowCount={current_row_count}. The file \
             may have been reassigned by a concurrent commit."
        )
    } else {
        format!(
            "Row ID existence conflict: file '{file_name}' references firstRowId={first_row_id}, \
             rowCount={row_count} in bucket {bucket}, but no matching file exists in the current \
             snapshot. The referenced file may have been rewritten by a concurrent compaction \
             or removed by an overwrite."
        )
    }
}

impl From<opendal::Error> for Error {
    fn from(source: opendal::Error) -> Self {
        Error::from_opendal_with_context(source, "IO operation failed on underlying storage")
    }
}

#[derive(Debug, Snafu)]
#[snafu(display("No snapshot matches the time-travel selector"))]
struct SnapshotSelectionNotFound;

impl Error {
    pub(crate) fn snapshot_selection_not_found(message: String) -> Self {
        Self::DataInvalid {
            message,
            source: Some(Box::new(SnapshotSelectionNotFound)),
        }
    }

    /// Machine-readable category for failures a query client can diagnose.
    pub fn diagnostic_code(&self) -> Option<&'static str> {
        let mut error: &(dyn std::error::Error + 'static) = self;
        loop {
            if let Some(paimon_error) = error.downcast_ref::<Self>() {
                match paimon_error {
                    Error::RowIdNotFound { .. } => return Some("PAIMON_ROW_ID_NOT_FOUND"),
                    Error::InvalidRowId { .. } => return Some("PAIMON_INVALID_ROW_ID"),
                    Error::ConfigInvalid { .. } => return Some("PAIMON_INVALID_CONFIGURATION"),
                    Error::SnapshotNotExist { .. } => return Some("PAIMON_SNAPSHOT_NOT_FOUND"),
                    Error::IoUnexpected { source, .. } => {
                        error = source.as_ref();
                        continue;
                    }
                    Error::UnexpectedError { source, .. } => {
                        error = source.as_deref()?;
                        continue;
                    }
                    _ => {}
                }
            }
            if error.is::<SnapshotSelectionNotFound>() {
                return Some("PAIMON_SNAPSHOT_NOT_FOUND");
            }
            if let Some(storage_error) = error.downcast_ref::<opendal::Error>() {
                match storage_error.kind() {
                    opendal::ErrorKind::PermissionDenied => {
                        return Some("PAIMON_STORAGE_PERMISSION_DENIED");
                    }
                    opendal::ErrorKind::ConfigInvalid => {
                        return Some("PAIMON_INVALID_CONFIGURATION");
                    }
                    _ => {}
                }
            }
            // `std::io::Error::other` keeps its custom error in `get_ref()`.
            error = match error.downcast_ref::<std::io::Error>() {
                Some(io_error) => io_error.get_ref()?,
                None => error.source()?,
            };
        }
    }

    pub(crate) fn from_opendal_with_context(
        source: opendal::Error,
        message: impl Into<String>,
    ) -> Self {
        if is_native_fork_error(&source) {
            return Error::ProcessForkUnsupported {
                message: source.message().to_string(),
            };
        }
        Error::IoUnexpected {
            message: message.into(),
            source: Box::new(source),
        }
    }

    /// Whether this error or one of its wrapped causes rejects inherited native state.
    #[doc(hidden)]
    pub fn is_process_fork_unsupported(&self) -> bool {
        match self {
            Error::ProcessForkUnsupported { .. } => true,
            Error::DataInvalid { source, .. } | Error::UnexpectedError { source, .. } => source
                .as_deref()
                .is_some_and(|source| error_chain_contains_process_fork(source)),
            Error::IoUnexpected { source, .. } => is_native_fork_error(source),
            Error::DataUnexpected { source, .. } => error_chain_contains_process_fork(source),
            Error::ParquetDataUnexpected { source, .. } => {
                error_chain_contains_process_fork(source)
            }
            Error::RestApi { source } => error_chain_contains_process_fork(source),
            _ => false,
        }
    }

    /// Distinguish a missing path from other storage failures without a second request.
    pub fn is_file_not_found(&self) -> bool {
        matches!(self, Self::IoUnexpected {source, ..}
            if source.kind() == opendal::ErrorKind::NotFound)
    }

    /// Whether a shared BLOB index failure wraps an I/O error.
    #[doc(hidden)]
    pub fn is_io_unexpected(&self) -> bool {
        match self {
            Error::IoUnexpected { .. } => true,
            Error::UnexpectedError {
                source: Some(source),
                ..
            } => error_chain_contains_io_unexpected(source.as_ref()),
            _ => false,
        }
    }
}

fn error_chain_contains_io_unexpected(error: &(dyn std::error::Error + 'static)) -> bool {
    if let Some(error) = error.downcast_ref::<Error>() {
        return error.is_io_unexpected();
    }
    if let Some(error) = error.downcast_ref::<std::io::Error>() {
        if error
            .get_ref()
            .is_some_and(|source| error_chain_contains_io_unexpected(source))
        {
            return true;
        }
    }
    error
        .source()
        .is_some_and(error_chain_contains_io_unexpected)
}

fn is_native_fork_error(error: &opendal::Error) -> bool {
    error.kind() == opendal::ErrorKind::Unsupported
        && matches!(error.message(), JINDO_FORK_ERROR | OSS_CPP_FORK_ERROR)
}

fn error_chain_contains_process_fork(error: &(dyn std::error::Error + 'static)) -> bool {
    if let Some(error) = error.downcast_ref::<Error>() {
        return error.is_process_fork_unsupported();
    }
    if let Some(error) = error.downcast_ref::<opendal::Error>() {
        return is_native_fork_error(error);
    }
    if let Some(error) = error.downcast_ref::<std::io::Error>() {
        if error
            .get_ref()
            .is_some_and(|source| error_chain_contains_process_fork(source))
        {
            return true;
        }
    }
    error
        .source()
        .is_some_and(error_chain_contains_process_fork)
}

impl From<apache_avro::Error> for Error {
    fn from(source: apache_avro::Error) -> Self {
        Error::DataUnexpected {
            message: "Failed to process Avro data".to_string(),
            source: Box::new(source),
        }
    }
}

impl Error {
    pub(crate) fn from_parquet_with_context(
        source: parquet::errors::ParquetError,
        context: &str,
    ) -> Self {
        let source = match source {
            parquet::errors::ParquetError::External(source) => match source.downcast::<Error>() {
                Ok(source) => return *source,
                Err(source) => parquet::errors::ParquetError::External(source),
            },
            source => source,
        };
        Error::ParquetDataUnexpected {
            message: format!("{context}: {source}"),
            source: Box::new(source),
        }
    }
}

impl From<parquet::errors::ParquetError> for Error {
    fn from(source: parquet::errors::ParquetError) -> Self {
        Error::from_parquet_with_context(source, "Failed to read a Parquet file")
    }
}

impl From<crate::api::rest_error::RestError> for Error {
    fn from(source: crate::api::rest_error::RestError) -> Self {
        Error::RestApi { source }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_native_fork_error_kind() {
        for message in [JINDO_FORK_ERROR, OSS_CPP_FORK_ERROR] {
            let error: Error = opendal::Error::new(opendal::ErrorKind::Unsupported, message).into();
            assert!(matches!(error, Error::ProcessForkUnsupported { .. }));
        }
        let error: Error =
            opendal::Error::new(opendal::ErrorKind::Unexpected, OSS_CPP_FORK_ERROR).into();
        assert!(!error.is_process_fork_unsupported());
    }

    #[test]
    fn preserves_paimon_error_through_parquet_external_error() {
        let parquet_error =
            parquet::errors::ParquetError::External(Box::new(Error::ProcessForkUnsupported {
                message: JINDO_FORK_ERROR.to_string(),
            }));

        let error: Error = parquet_error.into();
        assert!(matches!(error, Error::ProcessForkUnsupported { .. }));
    }

    #[test]
    fn keeps_non_paimon_parquet_external_error_wrapped() {
        let parquet_error = parquet::errors::ParquetError::External(Box::new(
            std::io::Error::other("external parquet failure"),
        ));

        let error: Error = parquet_error.into();
        assert!(matches!(error, Error::ParquetDataUnexpected { .. }));
    }

    #[test]
    fn detects_wrapped_process_fork_error() {
        for message in [JINDO_FORK_ERROR, OSS_CPP_FORK_ERROR] {
            let error = Error::UnexpectedError {
                message: "outer context".to_string(),
                source: Some(Box::new(Error::IoUnexpected {
                    message: "storage context".to_string(),
                    source: Box::new(opendal::Error::new(
                        opendal::ErrorKind::Unsupported,
                        message,
                    )),
                })),
            };

            assert!(error.is_process_fork_unsupported());
        }
    }
}
