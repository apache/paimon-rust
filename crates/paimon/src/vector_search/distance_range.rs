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

use paimon_vindex_core::distance::{fvec_distance, fvec_normalize, MetricType};
use paimon_vindex_core::range::{Bound, DistanceBand};

/// Inclusive bounds on squared L2, cosine distance (1 - cosine similarity),
/// or negative inner product. Bounds apply before conversion to a search score.
#[derive(Debug, Clone, Copy, PartialEq)]
#[cfg_attr(feature = "internal-api", derive(serde::Serialize, serde::Deserialize))]
pub struct VectorDistanceRange {
    min: Option<f64>,
    max: Option<f64>,
}

impl VectorDistanceRange {
    /// Match distances less than or equal to `max`.
    pub fn at_most(max: f64) -> crate::Result<Self> {
        Self::new(None, Some(max))
    }

    /// Match distances greater than or equal to `min`.
    pub fn at_least(min: f64) -> crate::Result<Self> {
        Self::new(Some(min), None)
    }

    /// Match both endpoints and all distances between them.
    pub fn closed(min: f64, max: f64) -> crate::Result<Self> {
        Self::new(Some(min), Some(max))
    }

    pub(crate) fn new(min: Option<f64>, max: Option<f64>) -> crate::Result<Self> {
        if (min.is_none() && max.is_none())
            || min.is_some_and(|x| !x.is_finite())
            || max.is_some_and(|x| !x.is_finite())
            || min.zip(max).is_some_and(|(lo, hi)| lo > hi)
        {
            return Err(crate::Error::ConfigInvalid {
                message: "Vector distance bounds must be finite and ordered".into(),
            });
        }
        Ok(Self { min, max })
    }

    pub fn min_distance(self) -> Option<f64> {
        self.min
    }

    pub fn max_distance(self) -> Option<f64> {
        self.max
    }

    pub fn contains(self, distance: f32) -> bool {
        distance.is_finite()
            && self.min.is_none_or(|x| f64::from(distance) >= x)
            && self.max.is_none_or(|x| f64::from(distance) <= x)
    }

    pub(crate) fn matches_exact(self, distance: f32, squared_l2: bool) -> crate::Result<bool> {
        if !distance.is_finite() {
            // A finite upper cut lets the native L2 scanner abandon the row early.
            if squared_l2
                && distance == f32::INFINITY
                && self.max.is_some_and(|m| m < f64::from(f32::MAX))
            {
                return Ok(false);
            }
            return Err(crate::Error::DataInvalid {
                message: format!("Non-finite vector distance {distance}"),
                source: None,
            });
        }
        Ok(self.contains(distance))
    }

    // vindex takes [lower, upper) in f32. Round cuts outwards only when
    // required, preserving the caller's f64 predicate even between adjacent
    // floats. Leave a clamped endpoint open to retain estimates outside it.
    pub(crate) fn native_band(self, metric: MetricType) -> crate::Result<Option<DistanceBand>> {
        let min = f64::from(canonical_distance(-f32::MAX, metric));
        let max = f64::from(canonical_distance(f32::MAX, metric));
        if self.min.is_some_and(|x| x > max) || self.max.is_some_and(|x| x < min) {
            return Ok(None);
        }
        let cut = |value: f64, inclusive: bool| {
            let rounded = value as f32;
            let up = if inclusive {
                f64::from(rounded) < value
            } else {
                f64::from(rounded) <= value
            };
            Bound::Finite(if up { rounded.next_up() } else { rounded })
        };
        let lower = self
            .min
            .filter(|&x| x > min)
            .map_or(Bound::Unbounded, |x| cut(x, true));
        let upper = self
            .max
            .filter(|&x| x < max)
            .map_or(Bound::Unbounded, |x| cut(x, false));
        let band = DistanceBand::from_raw(lower, upper, metric).map_err(|error| {
            crate::Error::ConfigInvalid {
                message: format!("Invalid vector distance range: {error}"),
            }
        })?;
        Ok((!band.is_empty()).then_some(band))
    }
}

pub(crate) fn canonical_distance(raw: f32, metric: MetricType) -> f32 {
    match metric {
        MetricType::L2 => raw.max(0.0),
        MetricType::Cosine => raw.clamp(0.0, 2.0),
        MetricType::InnerProduct => raw,
    }
}

/// Match IVF-Flat's f32 cosine preprocessing and distance kernel on raw rows.
/// Normalizing only after a higher precision dot product can change membership
/// at an inclusive endpoint. Reuse one stored-vector buffer across rows.
pub(crate) struct RangeCosine {
    queries: Vec<Vec<f32>>,
    stored: Vec<f32>,
}

impl RangeCosine {
    pub(crate) fn new<'a>(queries: impl Iterator<Item = &'a [f32]>) -> crate::Result<Self> {
        let queries = queries
            .map(|query| {
                let mut query = query.to_vec();
                Self::normalize(&mut query)?;
                Ok(query)
            })
            .collect::<crate::Result<_>>()?;
        Ok(Self {
            queries,
            stored: Vec::new(),
        })
    }

    pub(crate) fn normalize(vector: &mut [f32]) -> crate::Result<()> {
        if !fvec_normalize(vector).is_finite() || vector.iter().any(|v| !v.is_finite()) {
            return Err(crate::Error::DataInvalid {
                message: "Non-finite cosine vector or norm in range search".into(),
                source: None,
            });
        }
        Ok(())
    }

    pub(crate) fn set_row(&mut self, stored: &[f32]) -> crate::Result<()> {
        self.stored.clear();
        self.stored.extend_from_slice(stored);
        Self::normalize(&mut self.stored)
    }

    pub(crate) fn distance(&self, query: usize) -> f32 {
        let raw = fvec_distance(&self.queries[query], &self.stored, MetricType::Cosine);
        canonical_distance(raw, MetricType::Cosine)
    }
}

/// A range query can omit K. Only the final ranking and merge operations
/// use the unbounded limit. Index lookup uses a native distance band.
#[derive(Clone, Copy)]
pub(crate) struct VectorSearchTarget {
    pub limit: usize,
    pub range: Option<VectorDistanceRange>,
}

impl VectorSearchTarget {
    pub fn new(limit: Option<usize>, range: Option<VectorDistanceRange>) -> crate::Result<Self> {
        let limit = match (limit, range) {
            (None, None) => {
                return Err(crate::Error::ConfigInvalid {
                    message: "Limit must be set via with_limit()".into(),
                })
            }
            (Some(0), Some(_)) => {
                return Err(crate::Error::ConfigInvalid {
                    message: "Vector range search limit must be positive".into(),
                })
            }
            (None, Some(_)) => usize::MAX,
            (Some(k), _) => k,
        };
        Ok(Self { limit, range })
    }
}

impl From<usize> for VectorSearchTarget {
    fn from(limit: usize) -> Self {
        Self { limit, range: None }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distance_range_rejects_invalid_endpoints() {
        for x in [f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
            assert!(VectorDistanceRange::at_least(x).is_err());
            assert!(VectorDistanceRange::at_most(x).is_err());
        }
        assert!(VectorDistanceRange::closed(1.0, 0.0).is_err());
        assert!(VectorDistanceRange::new(None, None).is_err());
    }

    #[test]
    fn distance_range_native_cuts_match_inclusive_double_predicate() {
        for metric in [MetricType::L2, MetricType::Cosine, MetricType::InnerProduct] {
            for x in [-f32::MAX, -1.0, -0.0, 0.0, 1.0, 2.0, f32::MAX] {
                let bound = f64::from(x);
                for endpoint in [bound.next_down(), bound, bound.next_up()] {
                    for range in [
                        VectorDistanceRange::at_least(endpoint).unwrap(),
                        VectorDistanceRange::at_most(endpoint).unwrap(),
                        VectorDistanceRange::closed(endpoint, endpoint).unwrap(),
                    ] {
                        let band = range.native_band(metric).unwrap();
                        for raw in [x.next_down(), x, x.next_up()]
                            .into_iter()
                            .filter(|x| x.is_finite())
                        {
                            assert_eq!(
                                band.is_some_and(|b| b.admit_raw(raw)),
                                range.contains(canonical_distance(raw, metric)),
                                "{metric:?} {range:?} {raw}"
                            );
                        }
                    }
                }
            }
        }
    }
}
