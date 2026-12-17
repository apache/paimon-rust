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

use std::collections::HashMap;
use std::ffi::{c_char, c_void};
use std::sync::Arc;

use paimon::catalog::Identifier;
use paimon::spec::{Schema, SchemaChange};
use paimon::{Catalog, CatalogFactory, Options};

use crate::error::{check_non_null, paimon_error, validate_cstr, PaimonErrorCode};
use crate::result::{
    paimon_result_catalog_new, paimon_result_get_table, paimon_result_get_tag,
    paimon_result_string_list,
};
use crate::runtime;
use crate::types::{
    paimon_bytes, paimon_catalog, paimon_identifier, paimon_option, paimon_string_list,
    paimon_table,
};

/// Create a catalog using CatalogFactory with the given options.
///
/// # Safety
/// `options` must be a valid pointer to an array of `paimon_option` with `options_len` elements.
/// Each key and value in the options must be valid null-terminated C strings.
#[no_mangle]
pub unsafe extern "C" fn paimon_catalog_create(
    options: *const paimon_option,
    options_len: usize,
) -> paimon_result_catalog_new {
    // Build Options from the array
    let mut opts = Options::new();
    if !options.is_null() && options_len > 0 {
        let options_slice = std::slice::from_raw_parts(options, options_len);
        for opt in options_slice {
            let key = match validate_cstr(opt.key, "option key") {
                Ok(s) => s,
                Err(e) => {
                    return paimon_result_catalog_new {
                        catalog: std::ptr::null_mut(),
                        error: e,
                    }
                }
            };
            let value = match validate_cstr(opt.value, "option value") {
                Ok(s) => s,
                Err(e) => {
                    return paimon_result_catalog_new {
                        catalog: std::ptr::null_mut(),
                        error: e,
                    }
                }
            };
            opts.set(key, value);
        }
    }

    // Create catalog using CatalogFactory
    match runtime().block_on(CatalogFactory::create(opts)) {
        Ok(catalog) => {
            let wrapper = Box::new(paimon_catalog {
                inner: Box::into_raw(Box::new(catalog)) as *mut c_void,
            });
            paimon_result_catalog_new {
                catalog: Box::into_raw(wrapper),
                error: std::ptr::null_mut(),
            }
        }
        Err(e) => paimon_result_catalog_new {
            catalog: std::ptr::null_mut(),
            error: paimon_error::from_paimon(e),
        },
    }
}

/// Free a paimon_catalog.
///
/// # Safety
/// Only call with a catalog returned from `paimon_catalog_create`.
#[no_mangle]
pub unsafe extern "C" fn paimon_catalog_free(catalog: *mut paimon_catalog) {
    if !catalog.is_null() {
        let c = Box::from_raw(catalog);
        if !c.inner.is_null() {
            drop(Box::from_raw(c.inner as *mut Arc<dyn Catalog>));
        }
    }
}

/// Create a database. Returns null on success, or an error to free with
/// `paimon_error_free`. A null `properties_json` or JSON null means no properties.
///
/// # Safety
/// `catalog` must be a valid catalog handle from a previous paimon C call.
/// `name` and any non-null `properties_json` must be valid null-terminated C strings.
#[no_mangle]
pub unsafe extern "C" fn paimon_catalog_create_database(
    catalog: *const paimon_catalog,
    name: *const c_char,
    properties_json: *const c_char,
    ignore_if_exists: bool,
) -> *mut paimon_error {
    if let Err(error) = check_non_null(catalog, "catalog") {
        return error;
    }
    let name = match validate_cstr(name, "name") {
        Ok(name) => name,
        Err(error) => return error,
    };
    let properties = if properties_json.is_null() {
        HashMap::new()
    } else {
        let json = match validate_cstr(properties_json, "properties_json") {
            Ok(json) => json,
            Err(error) => return error,
        };
        match serde_json::from_str::<Option<HashMap<String, String>>>(&json) {
            Ok(properties) => properties.unwrap_or_default(),
            Err(error) => {
                return paimon_error::new(
                    PaimonErrorCode::InvalidInput,
                    format!("Failed to parse database properties JSON: {error}"),
                );
            }
        }
    };

    let catalog = &*((*catalog).inner as *const Arc<dyn Catalog>);
    match runtime().block_on(catalog.create_database(&name, ignore_if_exists, properties)) {
        Ok(()) => std::ptr::null_mut(),
        Err(error) => paimon_error::from_paimon(error),
    }
}

/// Create a table from Paimon's DDL Schema JSON. Returns null on success, or
/// an error to free with `paimon_error_free`.
///
/// # Safety
/// `catalog` and `identifier` must be valid handles from previous paimon C calls.
/// `schema_json` must be a valid null-terminated C string.
#[no_mangle]
pub unsafe extern "C" fn paimon_catalog_create_table(
    catalog: *const paimon_catalog,
    identifier: *const paimon_identifier,
    schema_json: *const c_char,
    ignore_if_exists: bool,
) -> *mut paimon_error {
    if let Err(error) = check_non_null(catalog, "catalog") {
        return error;
    }
    if let Err(error) = check_non_null(identifier, "identifier") {
        return error;
    }
    let json = match validate_cstr(schema_json, "schema_json") {
        Ok(json) => json,
        Err(error) => return error,
    };
    let schema = match serde_json::from_str::<Schema>(&json) {
        Ok(schema) => schema,
        Err(error) => {
            return paimon_error::new(
                PaimonErrorCode::InvalidInput,
                format!("Failed to parse table schema JSON: {error}"),
            );
        }
    };
    // Deserialization does not run Schema's normalization and validation.
    let schema = match schema.copy(schema.row_type()) {
        Ok(schema) => schema,
        Err(error) => return paimon_error::from_paimon(error),
    };

    let catalog = &*((*catalog).inner as *const Arc<dyn Catalog>);
    let identifier = &*((*identifier).inner as *const Identifier);
    match runtime().block_on(catalog.create_table(identifier, schema, ignore_if_exists)) {
        Ok(()) => std::ptr::null_mut(),
        Err(error) => paimon_error::from_paimon(error),
    }
}

/// Apply an ordered JSON array of Paimon schema changes in one catalog call.
/// Returns null on success, or an error to free with `paimon_error_free`.
///
/// # Safety
/// `catalog` and `identifier` must be valid handles from previous paimon C calls.
/// `changes_json` must be a valid null-terminated C string.
#[no_mangle]
pub unsafe extern "C" fn paimon_catalog_alter_table(
    catalog: *const paimon_catalog,
    identifier: *const paimon_identifier,
    changes_json: *const c_char,
    ignore_if_not_exists: bool,
) -> *mut paimon_error {
    if let Err(error) = check_non_null(catalog, "catalog") {
        return error;
    }
    if let Err(error) = check_non_null(identifier, "identifier") {
        return error;
    }
    let json = match validate_cstr(changes_json, "changes_json") {
        Ok(json) => json,
        Err(error) => return error,
    };
    let changes = match serde_json::from_str::<Vec<SchemaChange>>(&json) {
        Ok(changes) => changes,
        Err(error) => {
            return paimon_error::new(
                PaimonErrorCode::InvalidInput,
                format!("Failed to parse table changes JSON: {error}"),
            );
        }
    };
    let catalog = &*((*catalog).inner as *const Arc<dyn Catalog>);
    let identifier = &*((*identifier).inner as *const Identifier);
    match runtime().block_on(catalog.alter_table(identifier, changes, ignore_if_not_exists)) {
        Ok(()) => std::ptr::null_mut(),
        Err(error) => paimon_error::from_paimon(error),
    }
}

/// Get a table from the catalog.
///
/// # Safety
/// `catalog` and `identifier` must be valid pointers from previous paimon C calls, or null (returns error).
#[no_mangle]
pub unsafe extern "C" fn paimon_catalog_get_table(
    catalog: *const paimon_catalog,
    identifier: *const crate::types::paimon_identifier,
) -> paimon_result_get_table {
    if let Err(e) = check_non_null(catalog, "catalog") {
        return paimon_result_get_table {
            table: std::ptr::null_mut(),
            error: e,
        };
    }
    if let Err(e) = check_non_null(identifier, "identifier") {
        return paimon_result_get_table {
            table: std::ptr::null_mut(),
            error: e,
        };
    }

    let catalog_ref = &*((*catalog).inner as *const Arc<dyn Catalog>);
    let identifier_ref = &*((*identifier).inner as *const Identifier);

    match runtime().block_on(catalog_ref.get_table(identifier_ref)) {
        Ok(table) => {
            let wrapper = Box::new(paimon_table {
                inner: Box::into_raw(Box::new(table)) as *mut c_void,
            });
            paimon_result_get_table {
                table: Box::into_raw(wrapper),
                error: std::ptr::null_mut(),
            }
        }
        Err(e) => paimon_result_get_table {
            table: std::ptr::null_mut(),
            error: paimon_error::from_paimon(e),
        },
    }
}

/// Drop a table. Returns null on success, or an error to free with
/// `paimon_error_free`. If `ignore_if_not_exists` is true, a missing table is accepted.
///
/// # Safety
/// `catalog` and `identifier` must be valid handles from previous paimon C calls.
#[no_mangle]
pub unsafe extern "C" fn paimon_catalog_drop_table(
    catalog: *const paimon_catalog,
    identifier: *const paimon_identifier,
    ignore_if_not_exists: bool,
) -> *mut paimon_error {
    if let Err(error) = check_non_null(catalog, "catalog") {
        return error;
    }
    if let Err(error) = check_non_null(identifier, "identifier") {
        return error;
    }

    let catalog = &*((*catalog).inner as *const Arc<dyn Catalog>);
    let identifier = &*((*identifier).inner as *const Identifier);
    match runtime().block_on(catalog.drop_table(identifier, ignore_if_not_exists)) {
        Ok(()) => std::ptr::null_mut(),
        Err(error) => paimon_error::from_paimon(error),
    }
}

/// List the databases in a catalog.
///
/// On success `error` is null and `string_list` owns the database names; free it
/// with `paimon_string_list_free`. On error `string_list` is empty.
///
/// # Safety
/// `catalog` must be a valid pointer from a previous paimon C call, or null (returns error).
#[no_mangle]
pub unsafe extern "C" fn paimon_catalog_list_databases(
    catalog: *const paimon_catalog,
) -> paimon_result_string_list {
    if let Err(error) = check_non_null(catalog, "catalog") {
        return paimon_result_string_list {
            string_list: paimon_string_list::empty(),
            error,
        };
    }
    let catalog = &*((*catalog).inner as *const Arc<dyn Catalog>);
    match runtime().block_on(catalog.list_databases()) {
        Ok(names) => paimon_result_string_list {
            string_list: paimon_string_list::from_strings(names),
            error: std::ptr::null_mut(),
        },
        Err(error) => paimon_result_string_list {
            string_list: paimon_string_list::empty(),
            error: paimon_error::from_paimon(error),
        },
    }
}

/// List the tables in a database.
///
/// On success `error` is null and `string_list` owns the table names; free it
/// with `paimon_string_list_free`. On error `string_list` is empty.
///
/// # Safety
/// `catalog` must be a valid pointer from a previous paimon C call, or null (returns error).
/// `database` must be a valid null-terminated C string.
#[no_mangle]
pub unsafe extern "C" fn paimon_catalog_list_tables(
    catalog: *const paimon_catalog,
    database: *const c_char,
) -> paimon_result_string_list {
    if let Err(error) = check_non_null(catalog, "catalog") {
        return paimon_result_string_list {
            string_list: paimon_string_list::empty(),
            error,
        };
    }
    let database = match validate_cstr(database, "database") {
        Ok(database) => database,
        Err(error) => {
            return paimon_result_string_list {
                string_list: paimon_string_list::empty(),
                error,
            }
        }
    };
    let catalog = &*((*catalog).inner as *const Arc<dyn Catalog>);
    match runtime().block_on(catalog.list_tables(&database)) {
        Ok(names) => paimon_result_string_list {
            string_list: paimon_string_list::from_strings(names),
            error: std::ptr::null_mut(),
        },
        Err(error) => paimon_result_string_list {
            string_list: paimon_string_list::empty(),
            error: paimon_error::from_paimon(error),
        },
    }
}

/// Create a tag for a snapshot, or the latest snapshot when `snapshot_id` is null.
///
/// # Safety
/// `catalog` and `identifier` must be valid pointers from previous paimon C calls.
/// `tag_name` must be a valid null-terminated C string.
/// If non-null, `snapshot_id` must point to a valid `i64`.
#[no_mangle]
pub unsafe extern "C" fn paimon_catalog_create_tag(
    catalog: *const paimon_catalog,
    identifier: *const paimon_identifier,
    tag_name: *const c_char,
    snapshot_id: *const i64,
    ignore_if_exists: bool,
) -> *mut paimon_error {
    paimon_catalog_create_tag_with_retention(
        catalog,
        identifier,
        tag_name,
        snapshot_id,
        std::ptr::null(),
        ignore_if_exists,
    )
}

/// Create a tag with an optional retention duration such as `"1d"` or `"12h"`.
///
/// Pass a null `time_retained` to create a tag without retention metadata.
///
/// # Safety
/// `catalog` and `identifier` must be valid pointers from previous paimon C calls.
/// `tag_name` must be a valid null-terminated C string.
/// If non-null, `snapshot_id` must point to a valid `i64`.
/// If non-null, `time_retained` must be a valid null-terminated C string.
#[no_mangle]
pub unsafe extern "C" fn paimon_catalog_create_tag_with_retention(
    catalog: *const paimon_catalog,
    identifier: *const paimon_identifier,
    tag_name: *const c_char,
    snapshot_id: *const i64,
    time_retained: *const c_char,
    ignore_if_exists: bool,
) -> *mut paimon_error {
    if let Err(error) = check_non_null(catalog, "catalog") {
        return error;
    }
    if let Err(error) = check_non_null(identifier, "identifier") {
        return error;
    }
    let tag_name = match validate_cstr(tag_name, "tag_name") {
        Ok(tag_name) => tag_name,
        Err(error) => return error,
    };
    let time_retained = if time_retained.is_null() {
        None
    } else {
        match validate_cstr(time_retained, "time_retained") {
            Ok(value) => Some(value),
            Err(error) => return error,
        }
    };

    let catalog = &*((*catalog).inner as *const Arc<dyn Catalog>);
    let identifier = &*((*identifier).inner as *const Identifier);
    let snapshot_id = snapshot_id.as_ref().copied();
    match runtime().block_on(catalog.create_tag_with_retention(
        identifier,
        &tag_name,
        snapshot_id,
        time_retained.as_deref(),
        ignore_if_exists,
    )) {
        Ok(()) => std::ptr::null_mut(),
        Err(error) => paimon_error::from_paimon(error),
    }
}

/// Get a tag and its snapshot metadata as JSON.
///
/// # Safety
/// `catalog` and `identifier` must be valid pointers from previous paimon C calls.
/// `tag_name` must be a valid null-terminated C string.
#[no_mangle]
pub unsafe extern "C" fn paimon_catalog_get_tag(
    catalog: *const paimon_catalog,
    identifier: *const paimon_identifier,
    tag_name: *const c_char,
) -> paimon_result_get_tag {
    if let Err(error) = check_non_null(catalog, "catalog") {
        return paimon_result_get_tag {
            tag: paimon_bytes::empty(),
            error,
        };
    }
    if let Err(error) = check_non_null(identifier, "identifier") {
        return paimon_result_get_tag {
            tag: paimon_bytes::empty(),
            error,
        };
    }
    let tag_name = match validate_cstr(tag_name, "tag_name") {
        Ok(tag_name) => tag_name,
        Err(error) => {
            return paimon_result_get_tag {
                tag: paimon_bytes::empty(),
                error,
            }
        }
    };

    let catalog = &*((*catalog).inner as *const Arc<dyn Catalog>);
    let identifier = &*((*identifier).inner as *const Identifier);
    match runtime().block_on(catalog.get_tag(identifier, &tag_name)) {
        Ok(tag) => match serde_json::to_vec(&tag) {
            Ok(tag) => paimon_result_get_tag {
                tag: paimon_bytes::new(tag),
                error: std::ptr::null_mut(),
            },
            Err(error) => paimon_result_get_tag {
                tag: paimon_bytes::empty(),
                error: paimon_error::new(
                    PaimonErrorCode::Unexpected,
                    format!("failed to serialize tag metadata: {error}"),
                ),
            },
        },
        Err(error) => paimon_result_get_tag {
            tag: paimon_bytes::empty(),
            error: paimon_error::from_paimon(error),
        },
    }
}

/// Delete a tag.
///
/// # Safety
/// `catalog` and `identifier` must be valid pointers from previous paimon C calls.
/// `tag_name` must be a valid null-terminated C string.
#[no_mangle]
pub unsafe extern "C" fn paimon_catalog_delete_tag(
    catalog: *const paimon_catalog,
    identifier: *const paimon_identifier,
    tag_name: *const c_char,
) -> *mut paimon_error {
    if let Err(error) = check_non_null(catalog, "catalog") {
        return error;
    }
    if let Err(error) = check_non_null(identifier, "identifier") {
        return error;
    }
    let tag_name = match validate_cstr(tag_name, "tag_name") {
        Ok(tag_name) => tag_name,
        Err(error) => return error,
    };

    let catalog = &*((*catalog).inner as *const Arc<dyn Catalog>);
    let identifier = &*((*identifier).inner as *const Identifier);
    match runtime().block_on(catalog.delete_tag(identifier, &tag_name, false)) {
        Ok(()) => std::ptr::null_mut(),
        Err(error) => paimon_error::from_paimon(error),
    }
}
