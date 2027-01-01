# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

from typing import Any, BinaryIO, Dict, Iterable, Iterator, List, Mapping, Optional, Protocol, Sequence, TypeAlias, TypeVar, Union, overload

import pyarrow

from .uri_reader import UriReaderFactory

_T = TypeVar("_T")

class WindowIndex:
    """Sorted IDs, group metadata (key, order, start, length) and anchors (group, start)."""
    @property
    def row_ids(self) -> pyarrow.Int64Array: ...
    @property
    def groups(self) -> Optional[pyarrow.RecordBatch]: ...
    @property
    def anchors(self) -> Optional[pyarrow.RecordBatch]: ...
    @staticmethod
    def plan(index: pyarrow.RecordBatch, bounds: tuple[int, int], *, stride: int = 1,
             boundary: str = "pad", anchor_row_ids: Optional[pyarrow.Int64Array] = None) -> "WindowIndex":
        """Sort (group, order, row ID), validate continuity and schedule inclusive offset bounds."""
        ...
    def __init__(self, row_ids: pyarrow.Int64Array, group_starts: pyarrow.Int64Array) -> None: ...
    def select(
        self, anchors: Sequence[int], offsets: Sequence[int], *, padding: str = "edge"
    ) -> "WindowSelection":
        """Apply offsets to absolute anchor positions without crossing group boundaries.

        Out-of-bounds offsets repeat the endpoint for "edge" or yield null indices for "constant".
        """
        ...

class WindowSelection:
    """One fixed-size list per anchor, preserving offset order and duplicates."""
    @property
    def row_ids(self) -> pyarrow.Int64Array:
        """Distinct IDs to read in first-seen order."""
        ...
    @property
    def indices(self) -> pyarrow.FixedSizeListArray:
        """Positions in row_ids, with nulls for constant padding."""
        ...
    @property
    def is_pad(self) -> pyarrow.FixedSizeListArray:
        """True for each out-of-bounds offset, including repeated endpoints."""
        ...

def rebatch(batches: Iterable[pyarrow.RecordBatch], batch_size: int) -> Iterator[pyarrow.RecordBatch]:
    """Preserve row order and emit up to batch_size rows, respecting Arrow offset limits."""
    ...

def shuffle_batches(
    batches: Iterable[pyarrow.RecordBatch], buffer_size: int, seed: Union[int, str], *,
    batch_size: Optional[int] = None,
) -> Iterator[pyarrow.RecordBatch]:
    """Shuffle a bounded Arrow stream with a row order independent of output batch size.

    With batch_size set, only the tail or an Arrow offset limit shortens a batch.
    Otherwise the shuffle emits up to buffer_size rows per batch.
    """
    ...

def shuffle_rows(rows: Iterable[_T], buffer_size: int, seed: Union[int, str]) -> Iterator[_T]:
    """Stream objects in the same seeded order as shuffle_batches."""
    ...

def contains_blob_descriptor(column: Union[bytes, pyarrow.Array]) -> bool:
    """Check a byte string or any element of a binary array for a BLOB or video-frame header."""
    ...

def deserialize_blob_descriptors(column: pyarrow.Array) -> pyarrow.StructArray:
    """Decode every non-null descriptor into a file, offset and length, including legacy v0/v1."""
    ...

def blob_locations(column: pyarrow.Array) -> pyarrow.StructArray:
    """Extract tagged BLOB and video-frame locations. Inline data and nulls have no location."""
    ...

class LeRobotVideoSpan:
    @property
    def episode_index(self) -> int: ...
    @property
    def frame_index(self) -> int: ...
    @property
    def frame_count(self) -> int: ...
    @property
    def first_frames(self) -> list[bytes]: ...

def lerobot_video_spans(batch: pyarrow.RecordBatch, columns: Sequence[str]) -> list[LeRobotVideoSpan]: ...

class VideoFrameDescriptor:
    """Java/PyPaimon-compatible reference to one frame of a complete encoded video."""
    def __init__(self, uri: str, offset: int, length: int, frame_index: int,
                 moov_offset: int = 0, moov_length: int = 0) -> None: ...
    @property
    def uri(self) -> str: ...
    @property
    def offset(self) -> int: ...
    @property
    def length(self) -> int: ...
    @property
    def frame_index(self) -> int: ...
    @property
    def moov_offset(self) -> int: ...
    @property
    def moov_length(self) -> int: ...
    def serialize(self) -> bytes: ...
    @staticmethod
    def deserialize(value: bytes) -> "VideoFrameDescriptor": ...

def video_frame_descriptors(uri: str, offset: int, length: int,
                            frame_indices: pyarrow.Int64Array) -> pyarrow.LargeBinaryArray:
    """Encode one video payload's frame ordinals in input order, including repeats."""
    ...

class VideoFormatWriter:
    """Own an output stream and pack encoded videos without decoding them.

    Sources default to local files/HTTP. Supply a URI factory for PyPaimon FileIO.
    A failed write closes the stream; callers remove the incomplete destination.
    """
    def __init__(self, output_stream: BinaryIO, *,
                 uri_reader_factory: Optional[UriReaderFactory] = None,
                 copy_buffer_size: int = 262144) -> None: ...
    def write_frames(self, frames: Sequence[Optional[bytes]]) -> None:
        """Accept serialized VideoFrameDescriptors from Rust or PyPaimon, and NULLs."""
        ...
    def write_arrow(self, batch: pyarrow.RecordBatch) -> None:
        """Accept one large_binary column of frame descriptors."""
        ...
    def num_bytes(self) -> int: ...
    def close(self) -> int:
        """Finalize and close; return the total file size. Repeated close is safe."""
        ...
    def abort(self) -> None:
        """Close without finalizing. The caller removes the incomplete output."""
        ...

def iter_rows(batch: pyarrow.RecordBatch) -> Iterator[tuple[Any, ...]]: ...

class _Field(Protocol):
    def to_dict(self) -> Dict[str, Any]: ...

_FieldInput: TypeAlias = Union[str, Sequence[Union[_Field, Dict[str, Any]]]]

def to_arrow_schema(fields: _FieldInput) -> pyarrow.Schema:
    """Convert Paimon fields or field JSON to an Arrow schema with nested column comments."""
    ...

def read_arrow_schema(fields: _FieldInput) -> pyarrow.Schema:
    """Build the reader's Arrow schema with storage field IDs and generation expressions."""
    ...

def normalize_array_for_write(column: pyarrow.Array, target_type: pyarrow.DataType) -> pyarrow.Array:
    """Normalize a write layout and validate visible NOT NULL children in core."""
    ...

def cast_array_for_schema_evolution(
    column: pyarrow.Array, source_type: str, target_type: str
) -> pyarrow.Array:
    """Cast historical Paimon types (JSON) using the core table-reader rules."""
    ...

def variant_to_pylist(column: pyarrow.Array, fields: Sequence[str]) -> List[Optional[Dict[str, Any]]]:
    """Project literal top-level field names, preserving absent fields and SQL nulls."""
    ...

def variant_get_numeric_fields(
    column: pyarrow.Array, fields: Sequence[str]
) -> pyarrow.FixedSizeListArray:
    """Extract literal top-level numeric fields as float32 in the requested order."""
    ...

@overload
def variant_get(column: pyarrow.Array, path: Mapping[str, pyarrow.DataType]) -> Dict[str, pyarrow.Array]: ...
@overload
def variant_get(
    column: pyarrow.Array, path: str, data_type: pyarrow.DataType
) -> pyarrow.Array:
    """Extract one VARIANT path without implicit casts.

    Supports bool, signed integers, float32/64, string/large_string,
    binary/large_binary, date32, timestamp('us'), decimal128 with nonnegative
    scale, and nested struct/list/large_list/fixed_size_list/string-keyed map.
    VARIANT value/metadata children accept binary or large_binary storage.
    Missing paths, VARIANT nulls and SQL nulls return nulls. Type mismatches
    raise TypeError; malformed input and numeric overflow raise ValueError.
    """
    ...

def variant_set(column: pyarrow.StructArray, updates: dict[str, pyarrow.Array]) -> pyarrow.StructArray:
    """Replace paths or insert final object keys. A length-one array broadcasts."""
    ...

def variant_replace(column: pyarrow.StructArray, updates: dict[str, pyarrow.Array], *,
                    strict: bool = False) -> pyarrow.StructArray:
    """Replace exact existing paths. A length-one array broadcasts."""
    ...
