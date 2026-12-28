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

use crate::spec::IndexFileMeta;
use crate::vindex::pkvector::metric::VectorSearchMetric;
use crate::Result;

#[derive(serde::Deserialize)]
pub(crate) struct RangeMeta {
    metric: String,
}

impl RangeMeta {
    pub(crate) fn scoring_metric(&self) -> Result<VectorSearchMetric> {
        if self.metric.eq_ignore_ascii_case("ip") {
            return Ok(VectorSearchMetric::InnerProduct);
        }
        VectorSearchMetric::parse(&self.metric)
    }

    pub(crate) fn read(file: &IndexFileMeta) -> Option<Self> {
        let bytes = file.global_index_meta.as_ref()?.index_meta.as_deref()?;
        serde_json::from_slice(bytes).ok()
    }
}
