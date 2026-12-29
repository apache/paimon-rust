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
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include <cstddef>
#include <cstdint>
#include <exception>
#include <memory>

using ListDir = void* (*)(void*, const char*, bool, void*);
using ListObjects = void* (*)(
        void*, const char*, const char*, const char*, int, void*);

namespace {

void copy_error(char* output, std::size_t capacity, const char* message) noexcept {
    if (output == nullptr || capacity == 0) {
        return;
    }
    std::size_t index = 0;
    if (message != nullptr) {
        while (index + 1 < capacity && message[index] != '\0') {
            output[index] = message[index];
            ++index;
        }
    }
    output[index] = '\0';
}

}  // namespace

// Jindo's C entry points may throw C++ exceptions. Return failure to Rust
// without exposing exception text. Rust also checks the operation context,
// even on a non-null result (e.g. a conditional PUT can report a full write).
using Put = int64_t (*)(void*, const char*, const char*, int64_t, void*);
using Object = void* (*)(void*, const char*, void*);
using Upload = void* (*)(void*, const char*, const char*, int64_t,
                         const char*, int64_t, void*);
using Complete = void* (*)(void*, const char*, const char*, void*, void*);
using Abort = bool (*)(void*, const char*, char*, void*);
using Free = void (*)(void*);

extern "C" bool paimon_jindo_put(Put put, void* handle, const char* key,
                                  const char* body, int64_t size, void* options) noexcept {
    try {
        return put(handle, key, body, size, options) == size;
    } catch (...) {
        return false;
    }
}

extern "C" void* paimon_jindo_object(Object op, void* handle, const char* key,
                                      void* options) noexcept {
    try {
        return op(handle, key, options);
    } catch (...) {
        return nullptr;
    }
}

extern "C" void* paimon_jindo_upload(Upload upload, void* handle, const char* key,
                                      const char* id, int64_t number, const char* body,
                                      int64_t size) noexcept {
    try {
        return upload(handle, key, id, number, body, size, nullptr);
    } catch (...) {
        return nullptr;
    }
}

extern "C" void* paimon_jindo_complete(
        Complete complete, void* (*create)(), void (*append)(void*, void*), Free release,
        void* handle, const char* key, const char* id, void* const* parts,
        std::size_t count, void* options) noexcept {
    try {
        std::unique_ptr<void, Free> list(create(), release);
        if (!list) {
            return nullptr;
        }
        for (std::size_t i = 0; i < count; ++i) {
            append(list.get(), parts[i]);
        }
        return complete(handle, key, id, list.get(), options);
    } catch (...) {
        return nullptr;
    }
}

extern "C" bool paimon_jindo_abort(Abort abort_upload, void* handle,
                                    const char* key, char* id) noexcept {
    try {
        return abort_upload(handle, key, id, nullptr);
    } catch (...) {
        return false;
    }
}

extern "C" int paimon_jindo_list_dir(
        ListDir list_dir,
        void* handle,
        const char* path,
        bool recursive,
        void* options,
        void** result,
        char* error,
        std::size_t error_capacity) noexcept {
    if (list_dir == nullptr || result == nullptr) {
        copy_error(error, error_capacity, "invalid Jindo list call");
        return 1;
    }
    *result = nullptr;
    try {
        *result = list_dir(handle, path, recursive, options);
        return 0;
    } catch (const std::exception& exception) {
        copy_error(error, error_capacity, exception.what());
    } catch (...) {
        copy_error(error, error_capacity, "unknown C++ exception");
    }
    return 1;
}

extern "C" int paimon_jindo_list_objects(
        ListObjects list_objects,
        void* handle,
        const char* path,
        const char* delimiter,
        const char* marker,
        int max_keys,
        void* options,
        void** result,
        char* error,
        std::size_t error_capacity) noexcept {
    if (list_objects == nullptr || result == nullptr) {
        copy_error(error, error_capacity, "invalid Jindo list call");
        return 1;
    }
    *result = nullptr;
    try {
        *result = list_objects(handle, path, delimiter, marker, max_keys, options);
        return 0;
    } catch (const std::exception& exception) {
        copy_error(error, error_capacity, exception.what());
    } catch (...) {
        copy_error(error, error_capacity, "unknown C++ exception");
    }
    return 1;
}
