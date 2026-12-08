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

use std::fmt;

use datafusion::common::error::GenericError;
use datafusion::error::DataFusionError;
use paimon::catalog::Identifier;

/// The registered schema of a persistent view differs from its query output.
#[derive(Debug)]
pub struct ViewSchemaMismatch {
    pub(crate) message: String,
    pub(crate) source: Option<DataFusionError>,
}

impl ViewSchemaMismatch {
    /// Diagnostic code exposed to SQL clients.
    pub const CODE: &'static str = "PAIMON_VIEW_SCHEMA_MISMATCH";
}

impl fmt::Display for ViewSchemaMismatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ViewSchemaMismatch {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.source.as_ref().map(|source| source as _)
    }
}

/// Converts a Paimon error into a DataFusion error.
pub fn to_datafusion_error(error: paimon::Error) -> datafusion::error::DataFusionError {
    match error {
        paimon::Error::ResourceExhausted { message } => {
            datafusion::error::DataFusionError::ResourcesExhausted(message)
        }
        other => datafusion::error::DataFusionError::External(GenericError::from(other)),
    }
}

pub(crate) fn to_datafusion_table_error(
    error: paimon::Error,
    identifier: &Identifier,
) -> DataFusionError {
    let missing_snapshot = error.diagnostic_code() == Some("PAIMON_SNAPSHOT_NOT_FOUND");
    let error = to_datafusion_error(error);
    if missing_snapshot {
        error.context(format!(
            "Resolving time travel for {}",
            identifier.full_name()
        ))
    } else {
        error
    }
}
