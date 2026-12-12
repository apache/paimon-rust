/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package paimon

import (
	"context"
	"encoding/json"
	"fmt"
	"runtime"
	"time"
	"unsafe"

	"github.com/jupiterrider/ffi"
)

// PresignedBlob contains a GET request for a blob-relative byte range.
// Send Headers unchanged. The URL is a secret and may grant access to the entire
// backing object: Range and Offset are not authorization boundaries.
// It is not a standalone <video src> URL for embedded blobs.
type PresignedBlob struct {
	URL     string            `json:"url"`
	Method  string            `json:"method"`
	Headers map[string]string `json:"headers"`
	Offset  uint64            `json:"offset"`
	Length  uint64            `json:"length"`
}

// PresignBlob signs [start,end) relative to the video/blob, not the OSS object.
// Expiry must be between one second and seven days, inclusive. Fractional
// seconds are truncated after validation.
// It does not read the payload. Credentials are resolved through the reader's
// FileIO, including the table's credential provider when created from a Table.
// Actual validity is also bounded by the underlying credential lifetime.
func (r *BlobReader) PresignBlob(descriptor []byte, start, end uint64, expires time.Duration) (PresignedBlob, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.inner == nil {
		return PresignedBlob{}, ErrClosed
	}
	if len(descriptor) == 0 || start >= end || expires < time.Second || expires > 7*24*time.Hour {
		return PresignedBlob{}, fmt.Errorf("paimon: require a descriptor, nonempty range and expiry between one second and seven days")
	}
	return ffiBlobReaderPresign.symbol(r.ctx)(r.inner, descriptor, start, end, uint64(expires/time.Second))
}

type resultPresignedBlob struct {
	request paimonBytes
	error   *paimonError
}

var typeResultPresignedBlob = ffi.Type{
	Type:     ffi.Struct,
	Elements: &[]*ffi.Type{&ffi.TypePointer, &ffi.TypePointer, &ffi.TypePointer, nil}[0],
}
var ffiBlobReaderPresign = newFFI(ffiOpts{
	sym:    "paimon_blob_reader_presign",
	rType:  &typeResultPresignedBlob,
	aTypes: []*ffi.Type{&ffi.TypePointer, &ffi.TypePointer, &ffi.TypePointer, &ffi.TypeUint64, &ffi.TypeUint64, &ffi.TypeUint64},
}, func(ctx context.Context, call ffiCall) func(*paimonBlobReader, []byte, uint64, uint64, uint64) (PresignedBlob, error) {
	return func(reader *paimonBlobReader, descriptor []byte, start, end, expires uint64) (PresignedBlob, error) {
		ptr := &descriptor[0]
		size := uintptr(len(descriptor))
		var result resultPresignedBlob
		call(unsafe.Pointer(&result), unsafe.Pointer(&reader), unsafe.Pointer(&ptr), unsafe.Pointer(&size), unsafe.Pointer(&start), unsafe.Pointer(&end), unsafe.Pointer(&expires))
		runtime.KeepAlive(descriptor)
		if result.error != nil {
			return PresignedBlob{}, parseError(ctx, result.error)
		}
		defer ffiBytesFree.symbol(ctx)(result.request)
		var request PresignedBlob
		err := json.Unmarshal(parseBytes(result.request), &request)
		return request, err
	}
})
