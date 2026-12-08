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
	"runtime"
	"sync"
	"unsafe"

	"github.com/jupiterrider/ffi"
)

// Catalog wraps a paimon Catalog.
type Catalog struct {
	ctx       context.Context
	lib       *libRef
	inner     *paimonCatalog
	closeOnce sync.Once
}

// NewCatalog creates a new Catalog using the CatalogFactory with the given options.
// The catalog type is determined by the "metastore" option (default: "filesystem").
//
// Common options:
//   - "warehouse": The warehouse path (required)
//   - "metastore": Catalog type - "filesystem" (default) or "rest"
//   - "uri": REST catalog server URI (required for REST catalog)
//   - "s3.access-key-id", "s3.secret-access-key", "s3.region": S3 credentials
//   - "fs.oss.accessKeyId", "fs.oss.accessKeySecret", "fs.oss.endpoint": OSS credentials
func NewCatalog(options map[string]string) (*Catalog, error) {
	ctx, lib, err := ensureLoaded()
	if err != nil {
		return nil, err
	}
	createFn := ffiCatalogCreate.symbol(ctx)
	inner, err := createFn(options)
	if err != nil {
		return nil, err
	}
	lib.acquire()
	return &Catalog{ctx: ctx, lib: lib, inner: inner}, nil
}

// Close releases the catalog resources. Safe to call multiple times.
func (c *Catalog) Close() {
	c.closeOnce.Do(func() {
		ffiCatalogFree.symbol(c.ctx)(c.inner)
		c.inner = nil
		c.lib.release()
	})
}

// CreateDatabase creates a database with optional properties. When ignoreIfExists
// is true, an existing database is accepted.
func (c *Catalog) CreateDatabase(name string, properties map[string]string, ignoreIfExists bool) error {
	if c.inner == nil {
		return ErrClosed
	}
	return ffiCatalogCreateDatabase.symbol(c.ctx)(c.inner, name, properties, ignoreIfExists)
}

// CreateTable creates a table from the Paimon schema JSON used by the REST
// catalog's CreateTableRequest.schema. The database must already exist.
// When ignoreIfExists is true, an existing table is accepted.
func (c *Catalog) CreateTable(id Identifier, schemaJSON []byte, ignoreIfExists bool) error {
	if c.inner == nil {
		return ErrClosed
	}
	cID, err := c.newIdentifier(id)
	if err != nil {
		return err
	}
	defer ffiIdentifierFree.symbol(c.ctx)(cID)
	return ffiCatalogCreateTable.symbol(c.ctx)(c.inner, cID, schemaJSON, ignoreIfExists)
}

// AlterTable applies an ordered JSON array of Paimon schema changes in one call.
// Pass the changes field of a REST AlterTableRequest. When ignoreIfNotExists
// is true, a missing table is accepted.
func (c *Catalog) AlterTable(id Identifier, changesJSON []byte, ignoreIfNotExists bool) error {
	if c.inner == nil {
		return ErrClosed
	}
	cID, err := c.newIdentifier(id)
	if err != nil {
		return err
	}
	defer ffiIdentifierFree.symbol(c.ctx)(cID)
	return ffiCatalogAlterTable.symbol(c.ctx)(c.inner, cID, changesJSON, ignoreIfNotExists)
}

// GetTable retrieves a table from the catalog using the given identifier.
func (c *Catalog) GetTable(id Identifier) (*Table, error) {
	if c.inner == nil {
		return nil, ErrClosed
	}
	cID, err := c.newIdentifier(id)
	if err != nil {
		return nil, err
	}
	defer ffiIdentifierFree.symbol(c.ctx)(cID)

	getFn := ffiCatalogGetTable.symbol(c.ctx)
	inner, err := getFn(c.inner, cID)
	if err != nil {
		return nil, err
	}
	c.lib.acquire()
	return &Table{ctx: c.ctx, lib: c.lib, inner: inner}, nil
}

// DropTable drops a table. When ignoreIfNotExists is true, a missing table is accepted.
func (c *Catalog) DropTable(id Identifier, ignoreIfNotExists bool) error {
	if c.inner == nil {
		return ErrClosed
	}
	cID, err := c.newIdentifier(id)
	if err != nil {
		return err
	}
	defer ffiIdentifierFree.symbol(c.ctx)(cID)
	return ffiCatalogDropTable.symbol(c.ctx)(c.inner, cID, ignoreIfNotExists)
}

func (c *Catalog) newIdentifier(id Identifier) (*paimonIdentifier, error) {
	return ffiIdentifierNew.symbol(c.ctx)(id.database, id.object)
}

// ListDatabases returns the names of all databases in the catalog.
func (c *Catalog) ListDatabases() ([]string, error) {
	if c.inner == nil {
		return nil, ErrClosed
	}
	return ffiCatalogListDatabases.symbol(c.ctx)(c.inner)
}

// ListTables returns the names of all tables in the given database.
func (c *Catalog) ListTables(database string) ([]string, error) {
	if c.inner == nil {
		return nil, ErrClosed
	}
	return ffiCatalogListTables.symbol(c.ctx)(c.inner, database)
}

var ffiCatalogCreate = newFFI(ffiOpts{
	sym:    "paimon_catalog_create",
	rType:  &typeResultCatalogNew,
	aTypes: []*ffi.Type{&ffi.TypePointer, &ffi.TypePointer},
}, func(ctx context.Context, ffiCall ffiCall) func(options map[string]string) (*paimonCatalog, error) {
	return func(options map[string]string) (*paimonCatalog, error) {
		// Convert map to array of paimonOption
		type paimonOption struct {
			key   *byte
			value *byte
		}
		opts := make([]paimonOption, 0, len(options))
		for k, v := range options {
			keyBytes, err := bytePtrFromString(k)
			if err != nil {
				return nil, err
			}
			valBytes, err := bytePtrFromString(v)
			if err != nil {
				return nil, err
			}
			opts = append(opts, paimonOption{key: keyBytes, value: valBytes})
		}

		var optsPtr unsafe.Pointer
		if len(opts) > 0 {
			optsPtr = unsafe.Pointer(&opts[0])
		}
		optsLen := uintptr(len(opts))

		var result resultCatalogNew
		ffiCall(
			unsafe.Pointer(&result),
			unsafe.Pointer(&optsPtr),
			unsafe.Pointer(&optsLen),
		)
		if result.error != nil {
			return nil, parseError(ctx, result.error)
		}
		return result.catalog, nil
	}
})

var ffiCatalogFree = newFFI(ffiOpts{
	sym:    "paimon_catalog_free",
	rType:  &ffi.TypeVoid,
	aTypes: []*ffi.Type{&ffi.TypePointer},
}, func(_ context.Context, ffiCall ffiCall) func(catalog *paimonCatalog) {
	return func(catalog *paimonCatalog) {
		ffiCall(
			nil,
			unsafe.Pointer(&catalog),
		)
	}
})

var ffiIdentifierNew = newFFI(ffiOpts{
	sym:    "paimon_identifier_new",
	rType:  &typeResultIdentifierNew,
	aTypes: []*ffi.Type{&ffi.TypePointer, &ffi.TypePointer},
}, func(ctx context.Context, ffiCall ffiCall) func(database, object string) (*paimonIdentifier, error) {
	return func(database, object string) (*paimonIdentifier, error) {
		byteDB, err := bytePtrFromString(database)
		if err != nil {
			return nil, err
		}
		byteObj, err := bytePtrFromString(object)
		if err != nil {
			return nil, err
		}
		var result resultIdentifierNew
		ffiCall(
			unsafe.Pointer(&result),
			unsafe.Pointer(&byteDB),
			unsafe.Pointer(&byteObj),
		)
		if result.error != nil {
			return nil, parseError(ctx, result.error)
		}
		return result.identifier, nil
	}
})

var ffiIdentifierFree = newFFI(ffiOpts{
	sym:    "paimon_identifier_free",
	rType:  &ffi.TypeVoid,
	aTypes: []*ffi.Type{&ffi.TypePointer},
}, func(_ context.Context, ffiCall ffiCall) func(id *paimonIdentifier) {
	return func(id *paimonIdentifier) {
		ffiCall(
			nil,
			unsafe.Pointer(&id),
		)
	}
})

var ffiCatalogCreateDatabase = newFFI(ffiOpts{
	sym:    "paimon_catalog_create_database",
	rType:  &ffi.TypePointer,
	aTypes: []*ffi.Type{&ffi.TypePointer, &ffi.TypePointer, &ffi.TypePointer, &ffi.TypeUint8},
}, func(ctx context.Context, ffiCall ffiCall) func(*paimonCatalog, string, map[string]string, bool) error {
	return func(catalog *paimonCatalog, name string, properties map[string]string, ignoreIfExists bool) error {
		namePtr, err := bytePtrFromString(name)
		if err != nil {
			return err
		}
		propertiesJSON, err := json.Marshal(properties)
		if err != nil {
			return err
		}
		propertiesPtr, err := bytePtrFromString(string(propertiesJSON))
		if err != nil {
			return err
		}
		ignore := uint8(0)
		if ignoreIfExists {
			ignore = 1
		}
		var ffiError *paimonError
		ffiCall(
			unsafe.Pointer(&ffiError),
			unsafe.Pointer(&catalog),
			unsafe.Pointer(&namePtr),
			unsafe.Pointer(&propertiesPtr),
			unsafe.Pointer(&ignore),
		)
		runtime.KeepAlive(namePtr)
		runtime.KeepAlive(propertiesPtr)
		return parseError(ctx, ffiError)
	}
})

var ffiCatalogCreateTable = catalogJSONChangeFFI("paimon_catalog_create_table")
var ffiCatalogAlterTable = catalogJSONChangeFFI("paimon_catalog_alter_table")

func catalogJSONChangeFFI(symbol contextKey) *FFI[func(*paimonCatalog, *paimonIdentifier, []byte, bool) error] {
	return newFFI(ffiOpts{
		sym:    symbol,
		rType:  &ffi.TypePointer,
		aTypes: []*ffi.Type{&ffi.TypePointer, &ffi.TypePointer, &ffi.TypePointer, &ffi.TypeUint8},
	}, func(ctx context.Context, ffiCall ffiCall) func(*paimonCatalog, *paimonIdentifier, []byte, bool) error {
		return func(catalog *paimonCatalog, id *paimonIdentifier, payload []byte, ignore bool) error {
			jsonPtr, err := bytePtrFromString(string(payload))
			if err != nil {
				return err
			}
			flag := uint8(0)
			if ignore {
				flag = 1
			}
			var ffiError *paimonError
			ffiCall(
				unsafe.Pointer(&ffiError),
				unsafe.Pointer(&catalog),
				unsafe.Pointer(&id),
				unsafe.Pointer(&jsonPtr),
				unsafe.Pointer(&flag),
			)
			runtime.KeepAlive(jsonPtr)
			return parseError(ctx, ffiError)
		}
	})
}

var ffiCatalogGetTable = newFFI(ffiOpts{
	sym:    "paimon_catalog_get_table",
	rType:  &typeResultGetTable,
	aTypes: []*ffi.Type{&ffi.TypePointer, &ffi.TypePointer},
}, func(ctx context.Context, ffiCall ffiCall) func(catalog *paimonCatalog, id *paimonIdentifier) (*paimonTable, error) {
	return func(catalog *paimonCatalog, id *paimonIdentifier) (*paimonTable, error) {
		var result resultGetTable
		ffiCall(
			unsafe.Pointer(&result),
			unsafe.Pointer(&catalog),
			unsafe.Pointer(&id),
		)
		if result.error != nil {
			return nil, parseError(ctx, result.error)
		}
		return result.table, nil
	}
})

var ffiCatalogDropTable = newFFI(ffiOpts{
	sym:    "paimon_catalog_drop_table",
	rType:  &ffi.TypePointer,
	aTypes: []*ffi.Type{&ffi.TypePointer, &ffi.TypePointer, &ffi.TypeUint8},
}, func(ctx context.Context, ffiCall ffiCall) func(*paimonCatalog, *paimonIdentifier, bool) error {
	return func(catalog *paimonCatalog, id *paimonIdentifier, ignoreIfNotExists bool) error {
		var ignore uint8
		if ignoreIfNotExists {
			ignore = 1
		}
		var ffiError *paimonError
		ffiCall(unsafe.Pointer(&ffiError), unsafe.Pointer(&catalog), unsafe.Pointer(&id), unsafe.Pointer(&ignore))
		return parseError(ctx, ffiError)
	}
})

var ffiCatalogListDatabases = newFFI(ffiOpts{
	sym:    "paimon_catalog_list_databases",
	rType:  &typeResultStringList,
	aTypes: []*ffi.Type{&ffi.TypePointer},
}, func(ctx context.Context, ffiCall ffiCall) func(*paimonCatalog) ([]string, error) {
	return func(catalog *paimonCatalog) ([]string, error) {
		var result resultStringList
		ffiCall(
			unsafe.Pointer(&result),
			unsafe.Pointer(&catalog),
		)
		if result.error != nil {
			return nil, parseError(ctx, result.error)
		}
		defer ffiStringListFree.symbol(ctx)(result.stringList)
		return parseStringList(result.stringList), nil
	}
})

var ffiCatalogListTables = newFFI(ffiOpts{
	sym:    "paimon_catalog_list_tables",
	rType:  &typeResultStringList,
	aTypes: []*ffi.Type{&ffi.TypePointer, &ffi.TypePointer},
}, func(ctx context.Context, ffiCall ffiCall) func(*paimonCatalog, string) ([]string, error) {
	return func(catalog *paimonCatalog, database string) ([]string, error) {
		dbPtr, err := bytePtrFromString(database)
		if err != nil {
			return nil, err
		}
		var result resultStringList
		ffiCall(
			unsafe.Pointer(&result),
			unsafe.Pointer(&catalog),
			unsafe.Pointer(&dbPtr),
		)
		runtime.KeepAlive(dbPtr)
		if result.error != nil {
			return nil, parseError(ctx, result.error)
		}
		defer ffiStringListFree.symbol(ctx)(result.stringList)
		return parseStringList(result.stringList), nil
	}
})

var ffiStringListFree = newFFI(ffiOpts{
	sym:    "paimon_string_list_free",
	rType:  &ffi.TypeVoid,
	aTypes: []*ffi.Type{&typePaimonStringList},
}, func(_ context.Context, ffiCall ffiCall) func(paimonStringList) {
	return func(list paimonStringList) {
		ffiCall(nil, unsafe.Pointer(&list))
	}
})
