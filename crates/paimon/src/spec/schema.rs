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

use crate::spec::core_options::{
    first_row_supports_changelog_producer, java_trim, ChangelogProducer, CoreOptions, MergeEngine,
    BLOB_DESCRIPTOR_FIELD_FALLBACK, BLOB_DESCRIPTOR_FIELD_OPTION, BLOB_FIELD_OPTION,
    BLOB_VIEW_FIELD_OPTION, BUCKET_KEY_OPTION, CHANGELOG_PRODUCER_OPTION,
    INDEX_FILE_IN_DATA_FILE_DIR_OPTION, POSTPONE_BUCKET, PRIMARY_KEY_NULLABLE_OPTION,
    QUERY_AUTH_ENABLED_OPTION, SEQUENCE_FIELD_OPTION, SNAPSHOT_SEQUENCE_ORDERING_OPTION,
    TABLE_READ_SEQUENCE_NUMBER_ENABLED_OPTION, TABLE_TYPE_OPTION, VIDEO_FRAME_FIELD_OPTION,
};
use crate::spec::types::{ArrayType, DataType, MapType, MultisetType, RowType};
use crate::spec::{
    is_java_whitespace_only, remove_field_scoped_options, rename_field_scoped_options,
    validate_no_aggregation_on_sequence_field, AggregationConfig, BlobType, ColumnMove,
    ColumnMoveType, PartialUpdateConfig, TableType,
};
use serde::{Deserialize, Serialize};
use serde_with::serde_as;
use std::collections::{HashMap, HashSet};

const BLOB_FIELD_DIRECTIVE: &str = "__BLOB_FIELD";
const BLOB_DESCRIPTOR_FIELD_DIRECTIVE: &str = "__BLOB_DESCRIPTOR_FIELD";
const BLOB_VIEW_FIELD_DIRECTIVE: &str = "__BLOB_VIEW_FIELD";

/// The table schema for paimon table.
///
/// Impl References: <https://github.com/apache/paimon/blob/release-0.8.2/paimon-core/src/main/java/org/apache/paimon/schema/TableSchema.java#L47>
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TableSchema {
    /// version of schema for paimon
    version: i32,
    id: i64,
    fields: Vec<DataField>,
    highest_field_id: i32,
    partition_keys: Vec<String>,
    primary_keys: Vec<String>,
    options: HashMap<String, String>,
    comment: Option<String>,
    time_millis: i64,
}

impl<'de> Deserialize<'de> for TableSchema {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        // Java SchemaSerializer interprets missing versions as Paimon 0.7,
        // whose bucket and file-format defaults differ from current tables.
        fn legacy_version() -> i32 {
            1
        }

        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct StoredSchema {
            #[serde(default = "legacy_version")]
            version: i32,
            id: i64,
            fields: Vec<DataField>,
            highest_field_id: i32,
            partition_keys: Vec<String>,
            primary_keys: Vec<String>,
            options: HashMap<String, serde_json::Value>,
            comment: Option<String>,
            #[serde(default)]
            time_millis: i64,
        }

        let stored = StoredSchema::deserialize(deserializer)?;
        // PyPaimon also persisted numbers and booleans. Java SchemaSerializer
        // reads these options as text, just like options written as strings.
        let mut options = HashMap::with_capacity(stored.options.len());
        for (key, value) in stored.options {
            use serde_json::Value;
            let text = match value {
                Value::String(text) => text,
                Value::Number(_) | Value::Bool(_) => value.to_string(),
                _ => {
                    return Err(serde::de::Error::custom(format!(
                        "Expected a string, number or boolean for table option '{key}'"
                    )))
                }
            };
            options.insert(key, text);
        }
        if stored.version <= 1 {
            options.entry("bucket".into()).or_insert_with(|| "1".into());
        }
        if stored.version <= 2 {
            options
                .entry("file.format".into())
                .or_insert_with(|| "orc".into());
        }
        Ok(Self {
            version: stored.version,
            id: stored.id,
            fields: stored.fields,
            highest_field_id: stored.highest_field_id,
            partition_keys: stored.partition_keys,
            primary_keys: stored.primary_keys,
            options,
            comment: stored.comment,
            time_millis: stored.time_millis,
        })
    }
}

impl TableSchema {
    pub const CURRENT_VERSION: i32 = 3;

    /// Create a TableSchema from a Schema with the given ID.
    ///
    /// Reference: <https://github.com/apache/paimon/blob/release-0.8.2/paimon-core/src/main/java/org/apache/paimon/schema/TableSchema.java#L373>
    pub fn new(id: i64, schema: &Schema) -> Self {
        let fields = schema.fields().to_vec();
        let highest_field_id = Self::current_highest_field_id(&fields);

        Self {
            version: Self::CURRENT_VERSION,
            id,
            fields,
            highest_field_id,
            partition_keys: schema.partition_keys().to_vec(),
            primary_keys: schema.primary_keys().to_vec(),
            options: schema.options().clone(),
            comment: schema.comment().map(|s| s.to_string()),
            time_millis: chrono::Utc::now().timestamp_millis(),
        }
    }

    /// Convert this `TableSchema` into a [`Schema`], preserving field IDs,
    /// partition keys, primary keys, options, and comment.
    ///
    /// Corresponds to Java `TableSchema.toSchema()`.
    pub fn to_schema(&self) -> Schema {
        Schema {
            fields: self.fields.clone(),
            partition_keys: self.partition_keys.clone(),
            primary_keys: self.primary_keys.clone(),
            options: self.options.clone(),
            comment: self.comment.clone(),
        }
    }

    /// Get the highest field ID from a list of fields, including fields nested
    /// inside row types (mirrors Java `RowType.currentHighestFieldId`).
    pub fn current_highest_field_id(fields: &[DataField]) -> i32 {
        fields
            .iter()
            .map(|f| f.id().max(highest_nested_field_id(f.data_type())))
            .max()
            .unwrap_or(-1)
    }

    pub fn version(&self) -> i32 {
        self.version
    }

    pub fn id(&self) -> i64 {
        self.id
    }

    pub fn fields(&self) -> &[DataField] {
        &self.fields
    }

    pub(crate) fn with_unkeyed_fields(mut self, fields: Vec<DataField>) -> Self {
        self.highest_field_id = Self::current_highest_field_id(&fields);
        self.fields = fields;
        self.partition_keys.clear();
        self.primary_keys.clear();
        self
    }

    /// Fields physically present in a file, following Java TableSchema.dataFileSchema.
    /// Explicit write columns retain their order and omit metadata columns.
    pub fn data_file_fields(&self, write_cols: Option<&[String]>) -> Vec<DataField> {
        if let Some(columns) = write_cols {
            return columns
                .iter()
                .filter_map(|name| self.fields.iter().find(|f| f.name() == name).cloned())
                .collect();
        }
        let options = CoreOptions::new(&self.options);
        if !options.data_evolution_enabled()
            || !options.data_evolution_write_cols_optimization_enabled()
        {
            return self.fields.clone();
        }
        let inline = options.blob_inline_fields();
        self.fields
            .iter()
            .filter(|field| {
                !(field.data_type().is_blob_file_field() && !inline.contains(field.name())
                    || options.vector_file_format().is_some()
                        && matches!(field.data_type(), DataType::Vector(_)))
            })
            .cloned()
            .collect()
    }

    /// Logical fields followed by the metadata available to table reads.
    /// Row tracking provides ROW_ID and SEQUENCE_NUMBER; primary-key files
    /// provide SEQUENCE_NUMBER independently of row tracking. Keeping this
    /// schema shared makes projection and predicate name resolution agree.
    pub fn fields_with_read_metadata(&self) -> Vec<DataField> {
        let mut fields = self.fields.clone();
        let row_tracking = CoreOptions::new(&self.options).row_tracking_enabled();
        if row_tracking && !fields.iter().any(|field| field.name() == ROW_ID_FIELD_NAME) {
            fields.push(row_id_data_field());
        }
        if (row_tracking || !self.primary_keys.is_empty())
            && !fields
                .iter()
                .any(|field| field.name() == SEQUENCE_NUMBER_FIELD_NAME)
        {
            fields.push(sequence_number_data_field());
        }
        fields
    }

    pub fn highest_field_id(&self) -> i32 {
        self.highest_field_id
    }

    pub fn partition_keys(&self) -> &[String] {
        &self.partition_keys
    }

    pub fn partition_fields(&self) -> Vec<DataField> {
        self.partition_keys
            .iter()
            .filter_map(|key| self.fields.iter().find(|f| f.name() == key).cloned())
            .collect()
    }

    pub fn primary_keys(&self) -> &[String] {
        &self.primary_keys
    }

    /// Primary keys with partition columns removed.
    ///
    /// Within a single partition the partition columns are constant, so they
    /// are redundant in the KV key. Java Paimon calls these "trimmed primary keys".
    pub fn trimmed_primary_keys(&self) -> Vec<String> {
        if self.partition_keys.is_empty() {
            return self.primary_keys.clone();
        }
        let partition_set: HashSet<&str> = self.partition_keys.iter().map(String::as_str).collect();
        self.primary_keys
            .iter()
            .filter(|pk| !partition_set.contains(pk.as_str()))
            .cloned()
            .collect()
    }

    pub fn options(&self) -> &HashMap<String, String> {
        &self.options
    }

    /// Validate sequence fields after applying dynamic options to an existing schema.
    pub(crate) fn validate_sequence_field(&self) -> crate::Result<()> {
        validate_no_aggregation_on_sequence_field(self.options())?;
        Schema::validate_sequence_field(
            self.options(),
            self.fields(),
            self.partition_keys(),
            self.primary_keys(),
        )
    }

    /// Typed view over this schema's table options.
    pub fn core_options(&self) -> CoreOptions<'_> {
        CoreOptions::new(&self.options)
    }

    /// Create a copy of this schema with extra options merged in.
    ///
    /// A stored `query-auth.enabled = true` can't be turned off by a dynamic
    /// override, and the declared `type` can't be changed by one: an override
    /// could re-route foreign data through the Paimon reader.
    ///
    /// `index-file-in-data-file-dir` and `data-file.path-directory` also retain
    /// their stored values. They select where data and bucket-local indexes are
    /// written and read, while manifests record file names, so a copy carrying an
    /// overridden value would write files where a
    /// normally loaded table cannot find them. Java rejects such an override
    /// outright in `AbstractFileStoreTable.checkImmutability`; this copy cannot
    /// fail, so the stored value wins instead, and an absent one leaves the
    /// default standing.
    pub fn copy_with_options(&self, mut extra: HashMap<String, String>) -> Self {
        self.retain_immutable_options(&mut extra);
        let mut new_schema = self.clone();
        new_schema.options.extend(extra);
        new_schema
    }

    /// REST returns a Schema without its creation timestamp. Independently
    /// loaded copies can have different local timestamps while describing the
    /// same schema. Options are compared separately when copying a handle.
    pub(crate) fn has_same_definition(&self, other: &Self) -> bool {
        self.version == other.version
            && self.id == other.id
            && self.fields == other.fields
            && self.highest_field_id == other.highest_field_id
            && self.partition_keys == other.partition_keys
            && self.primary_keys == other.primary_keys
            && self.comment == other.comment
    }

    /// Replace dynamic options without allowing an override of stored immutable
    /// options. Unlike merging, absence in this map removes a mutable option.
    pub(crate) fn copy_with_replaced_dynamic_options(
        &self,
        mut options: HashMap<String, String>,
    ) -> Self {
        self.retain_immutable_options(&mut options);
        self.copy_with_replaced_options(options)
    }

    fn retain_immutable_options(&self, extra: &mut HashMap<String, String>) {
        if self.core_options().query_auth_enabled() {
            extra.insert(QUERY_AUTH_ENABLED_OPTION.to_string(), "true".to_string());
        }
        match self.options.get(TABLE_TYPE_OPTION) {
            Some(declared) => extra.insert(TABLE_TYPE_OPTION.to_string(), declared.clone()),
            None => extra.remove(TABLE_TYPE_OPTION),
        };
        // Java FormatTable.copy keeps the physical location and format fixed.
        // Here scans and commits both obtain them from the effective options.
        let format_keys = self
            .core_options()
            .is_format_table()
            .then_some(["path", "file.format"]);
        for key in [
            INDEX_FILE_IN_DATA_FILE_DIR_OPTION,
            "data-file.path-directory",
            PRIMARY_KEY_NULLABLE_OPTION,
            SNAPSHOT_SEQUENCE_ORDERING_OPTION,
        ]
        .into_iter()
        .chain(format_keys.into_iter().flatten())
        {
            match self.options.get(key) {
                Some(stored) => extra.insert(key.to_string(), stored.clone()),
                None => extra.remove(key),
            };
        }
        // The sparse engine changes the physical KV value schema.
        if matches!(
            self.core_options().table_type(),
            Ok(TableType::Table | TableType::MaterializedTable)
        ) && (is_sparse_update_option(self.options.get(MERGE_ENGINE_OPTION))
            || is_sparse_update_option(extra.get(MERGE_ENGINE_OPTION)))
        {
            match self.options.get(MERGE_ENGINE_OPTION) {
                Some(stored) => extra.insert(MERGE_ENGINE_OPTION.into(), stored.clone()),
                None => extra.remove(MERGE_ENGINE_OPTION),
            };
        }
    }

    /// Create a copy of this schema with the options replaced entirely,
    /// keeping id, fields, keys, comment, and timestamps.
    ///
    /// Corresponds to Java `TableSchema.copy(Map<String, String> newOptions)`,
    /// which constructs a new schema with the given options rather than
    /// merging them.
    pub fn copy_with_replaced_options(&self, options: HashMap<String, String>) -> Self {
        let mut new_schema = self.clone();
        new_schema.options = options;
        new_schema
    }

    /// Validate the structural invariants of an externally supplied, already
    /// resolved schema, without normalizing or mutating it.
    ///
    /// This is the safety check for [`crate::table::Table::from_resolved_schema`],
    /// whose input is untrusted JSON. It rejects the malformed shapes that would
    /// otherwise panic or silently read the wrong column downstream:
    /// - duplicate top-level field names (a projected name could resolve to a
    ///   different field than a predicate on the same name),
    /// - duplicate field ids (including nested), which break schema-evolution
    ///   column mapping,
    /// - primary-key or partition columns that do not exist (e.g. the
    ///   `PartitionComputer` unwraps on a missing partition column),
    /// - primary keys that are exactly the partition columns (the read path
    ///   selects the key-value merge path from the raw primary keys but feeds
    ///   the reader the *trimmed* keys, which are then empty, panicking on a
    ///   zero-column key),
    /// - reserved system field names / ids (e.g. a user column named `_ROW_ID`
    ///   would be silently replaced by the system row number on read).
    ///
    /// It intentionally does NOT run create-time policy checks (merge-engine,
    /// changelog, aggregation, rowkind, blob strategy, bucket-key existence, …):
    /// those normalize the schema or reject shapes that are valid to *read*,
    /// which is not this entry point's contract.
    pub(crate) fn validate_resolved_structure(&self) -> crate::Result<()> {
        let field_names: Vec<String> = self.fields.iter().map(|f| f.name().to_string()).collect();
        Schema::validate_no_duplicate_fields(&field_names)?;
        Schema::validate_primary_keys(&field_names, &self.primary_keys)?;
        Schema::validate_partition_keys(&field_names, &self.partition_keys)?;
        Schema::validate_primary_keys_not_partition_only(&self.partition_keys, &self.primary_keys)?;
        self.validate_no_duplicate_field_ids()?;
        self.validate_no_reserved_fields()?;
        Ok(())
    }

    /// Reject reserved system field names, the `_KEY_` key-field prefix, and
    /// reserved system field ids, mirroring Java `SpecialFields`. A user column
    /// colliding with a system field (e.g. `_ROW_ID`) is otherwise excluded
    /// from the physical read and silently filled with the system value.
    fn validate_no_reserved_fields(&self) -> crate::Result<()> {
        // Java SpecialFields.SYSTEM_FIELD_ID_START = Integer.MAX_VALUE / 2.
        const SYSTEM_FIELD_ID_START: i32 = i32::MAX / 2;

        validate_no_reserved_field_names(&self.fields)?;

        for field in &self.fields {
            if field.id() >= SYSTEM_FIELD_ID_START {
                return Err(crate::Error::DataInvalid {
                    message: format!(
                        "Field '{}' uses reserved system field id {}",
                        field.name(),
                        field.id()
                    ),
                    source: None,
                });
            }
        }
        Ok(())
    }

    /// Reject duplicate field ids, including ids nested inside complex types.
    /// Field ids key schema-evolution column mapping, so a collision would map
    /// two logical columns onto one id.
    fn validate_no_duplicate_field_ids(&self) -> crate::Result<()> {
        let mut seen = HashSet::new();
        let mut ids = Vec::new();
        collect_field_ids(&self.fields, &mut ids);
        for id in ids {
            if !seen.insert(id) {
                return Err(crate::Error::DataInvalid {
                    message: format!("Table schema must not contain duplicate field id: {id}"),
                    source: None,
                });
            }
        }
        Ok(())
    }

    // Older Rust tables could bind a single trailing separator to an empty
    // column name. Resolve it before ALTER can introduce temporary names.
    fn legacy_sequence_fields(&self) -> Option<Vec<String>> {
        let prefix = self.options.get(SEQUENCE_FIELD_OPTION)?.strip_suffix(',')?;
        if prefix.ends_with(',') || field_index(&self.fields, "").is_none() {
            return None;
        }
        let options = self.core_options();
        let mut names = options.sequence_fields();
        // A list of only separators has no fields. A second empty name would
        // have been a duplicate in the legacy schema.
        if names.is_empty() || names.contains(&"") {
            return None;
        }
        names.push("");
        Some(names.into_iter().map(str::to_owned).collect())
    }

    /// Apply schema changes with an incremented ID and the current format version.
    ///
    /// Column paths traverse ROW fields, ARRAY elements and MAP values. Only
    /// changes to top-level fields can affect table keys or field options.
    ///
    /// Column errors ([`crate::Error::ColumnNotExist`] /
    /// [`crate::Error::ColumnAlreadyExist`]) are returned with an empty table
    /// name; the calling catalog fills in the table's full name.
    /// The catalog also checks snapshot-dependent immutable options before
    /// applying changes; this schema transformation has no snapshot context.
    pub fn apply_changes(&self, changes: Vec<crate::spec::SchemaChange>) -> crate::Result<Self> {
        use crate::spec::SchemaChange;

        // Column errors carry no table name here; the catalog layer fills it in.
        let full_name = "";

        // Both flags are read from the pre-alter options, mirroring Java
        // `SchemaManager.applySchemaChanges`.
        let disable_null_to_not_null = self
            .options
            .get(crate::spec::DISABLE_ALTER_COLUMN_NULL_TO_NOT_NULL_OPTION)
            .map(|v| v.eq_ignore_ascii_case("true"))
            .unwrap_or(true);
        let allow_explicit_cast = self
            .options
            .get(crate::spec::DISABLE_EXPLICIT_TYPE_CASTING_OPTION)
            .map(|v| !v.eq_ignore_ascii_case("true"))
            .unwrap_or(true);
        // Capture stable IDs before applying changes so removing the option or
        // renaming its column cannot bypass historical bucket-key protection.
        let mut bucket_keys = self.core_options().bucket_key().unwrap_or_default();
        let old_bucket_key_field_ids: HashSet<i32> = bucket_keys
            .iter()
            .filter_map(|name| {
                self.fields
                    .iter()
                    .find(|field| field.name() == name)
                    .map(DataField::id)
            })
            .collect();

        let mut new_schema = self.clone();
        // Keep resolved legacy options, but do not reapply old defaults after
        // RESET when this new schema is persisted and loaded again.
        new_schema.version = Self::CURRENT_VERSION;
        new_schema.id += 1;
        new_schema.time_millis = chrono::Utc::now().timestamp_millis();

        // Operate on an owned field list, then write it back.
        let mut fields = std::mem::take(&mut new_schema.fields);
        let mut highest_field_id = new_schema.highest_field_id;
        let mut key_renames = HashMap::new();
        let mut renamed_collections = HashSet::new();
        // Keep sequence names intact across renames until the ALTER batch is complete.
        let mut renamed_sequence_fields = self.legacy_sequence_fields();
        let mut renamed_sequence_entries: Option<Vec<String>> = None;

        for change in changes {
            match change {
                SchemaChange::SetOption { key, value } => {
                    if key == SEQUENCE_FIELD_OPTION {
                        renamed_sequence_fields = None;
                        renamed_sequence_entries = None;
                    }
                    let set_bucket_key = key == BUCKET_KEY_OPTION;
                    new_schema.options.insert(key, value);
                    if set_bucket_key {
                        bucket_keys = new_schema.core_options().bucket_key().unwrap_or_default();
                    }
                }
                SchemaChange::RemoveOption { key } => {
                    if key == SEQUENCE_FIELD_OPTION {
                        renamed_sequence_fields = None;
                        renamed_sequence_entries = None;
                    }
                    if key == BUCKET_KEY_OPTION {
                        bucket_keys.clear();
                    }
                    new_schema.options.remove(&key);
                }
                SchemaChange::UpdateComment { comment } => {
                    new_schema.comment = comment;
                }
                SchemaChange::AddColumn {
                    field_names,
                    mut data_type,
                    mut comment,
                    column_move,
                } => {
                    let (fields, name) = column_parent(&mut fields, &field_names)?;
                    let nested = field_names.len() > 1;
                    // Java constructs each ROW immediately, including intermediate
                    // versions of a column in a multi-change ALTER.
                    if nested {
                        validate_field_name(name)?;
                    }
                    validate_nested_field_names(&data_type, None)?;
                    if field_index(fields, name).is_some() {
                        return Err(crate::Error::ColumnAlreadyExist {
                            full_name: full_name.to_string(),
                            column: field_names.join("."),
                        });
                    }
                    if nested && comment.as_deref().is_some_and(is_column_directive) {
                        return Err(crate::Error::ConfigInvalid {
                            message: format!(
                                "Comment directive cannot be used on a nested column {}.",
                                field_names.join(".")
                            ),
                        });
                    }
                    if let Some((vector, description)) =
                        vector_directive(name, &data_type, comment.as_deref())?
                    {
                        append_csv_option(&mut new_schema.options, "vector-field", name);
                        data_type = vector;
                        comment = description;
                    } else if let Some(directive) =
                        parse_blob_comment_directive(comment.as_deref())?
                    {
                        append_csv_option(&mut new_schema.options, directive.option_key, name);
                        comment = directive.comment;
                        data_type = normalize_blob_field_type(name, data_type)?;
                    }
                    // Mirrors Java: an added column has no value for existing
                    // rows, so it must be nullable.
                    if !data_type.is_nullable() {
                        return Err(crate::Error::ConfigInvalid {
                            message: format!("Column {name} cannot specify NOT NULL."),
                        });
                    }
                    highest_field_id += 1;
                    let id = highest_field_id;
                    let data_type = reassign_field_ids(data_type, &mut highest_field_id);
                    let field =
                        DataField::new(id, name.to_string(), data_type).with_description(comment);
                    if !nested
                        && column_move.is_none()
                        && self
                            .options
                            .get("add-column-before-partition")
                            .is_some_and(|s| s.eq_ignore_ascii_case("true"))
                    {
                        let position = fields
                            .iter()
                            .position(|f| self.partition_keys.iter().any(|key| key == f.name()))
                            .unwrap_or(fields.len());
                        fields.insert(position, field);
                    } else {
                        insert_field_with_move(fields, field, column_move.as_ref(), full_name)?;
                    }
                    if nested {
                        continue;
                    }
                    // A CSV format table reads existing files positionally (no
                    // per-column header mapping), so a new column placed before an
                    // existing physical column shifts every later one: the
                    // permissive reader would pad/truncate against the wrong
                    // positions and silently mis-assign old rows. Partition keys
                    // are excluded from the physical CSV layout (as Java's
                    // FormatReadBuilder does), so only non-partition fields after
                    // the new column count. Appending after the last physical
                    // column is safe. Reject the shifting case, symmetric with the
                    // DropColumn guard.
                    {
                        let core_options = CoreOptions::new(&new_schema.options);
                        let pos = field_index(fields, name).unwrap_or(fields.len());
                        let shifts_physical = fields
                            .iter()
                            .skip(pos + 1)
                            .any(|f| !new_schema.partition_keys.iter().any(|k| k == f.name()));
                        if core_options.is_format_table()
                            && core_options.file_format() == "csv"
                            && shifts_physical
                        {
                            return Err(crate::Error::Unsupported {
                                message: format!(
                                    "Cannot add non-trailing column '{name}' to a CSV format table: it shifts the physical column positions of existing files"
                                ),
                            });
                        }
                    }
                }
                SchemaChange::RenameColumn {
                    field_names,
                    new_name,
                } => {
                    // NestedColumnModifier renames the last named field, but
                    // only a one-component input path rewrites keys and options.
                    let depth = if field_names.len() > 1 {
                        column_mut(&mut fields, &field_names)?.1
                    } else {
                        0
                    };
                    let owner = &field_names[..field_names.len() - depth];
                    let (fields, name) = column_parent(&mut fields, owner)?;
                    let top_level = field_names.len() == 1;
                    if top_level {
                        if new_schema.partition_keys.iter().any(|k| k == name) {
                            return Err(crate::Error::Unsupported {
                                message: format!("Cannot rename partition column: [{name}]"),
                            });
                        }
                        assert_not_updating_primary_key_index_column(self, name, "rename")?;
                    } else if owner.len() > 1 {
                        // Java rebuilds nested ROWs immediately. Top-level
                        // names are validated after the whole ALTER.
                        validate_field_name(&new_name)?;
                    }
                    let idx = column_index(fields, name, owner)?;
                    if top_level && fields[idx].data_type().is_blob_file_field() {
                        return Err(crate::Error::Unsupported {
                            message: format!("Cannot rename BLOB column: [{name}]"),
                        });
                    }
                    if field_index(fields, &new_name).is_some() {
                        let mut target = field_names;
                        *target.last_mut().unwrap() = new_name;
                        return Err(crate::Error::ColumnAlreadyExist {
                            full_name: full_name.to_string(),
                            column: target.join("."),
                        });
                    }
                    fields[idx].name = new_name.clone();
                    if !top_level {
                        if owner.len() == 1 {
                            renamed_collections.insert(name.to_owned());
                        }
                        continue;
                    }
                    if let Some(sequence_fields) = &mut renamed_sequence_fields {
                        rename_in_keys(sequence_fields, name, &new_name);
                    } else {
                        let core_options = new_schema.core_options();
                        let sequence_fields = core_options.sequence_fields();
                        if sequence_fields.contains(&name) {
                            let mut sequence_fields = sequence_fields
                                .into_iter()
                                .map(str::to_owned)
                                .collect::<Vec<_>>();
                            rename_in_keys(&mut sequence_fields, name, &new_name);
                            renamed_sequence_fields = Some(sequence_fields);
                        }
                    }
                    // Preserve the spelling of renamed entries that still resolve to the same field.
                    if let Some(value) = new_schema.options.get(SEQUENCE_FIELD_OPTION) {
                        let entries = renamed_sequence_entries
                            .get_or_insert_with(|| value.split(',').map(str::to_owned).collect());
                        rename_in_keys(entries, name, &new_name);
                    }
                    key_renames.insert(name.to_string(), new_name.clone());
                    rename_in_keys(&mut new_schema.primary_keys, name, &new_name);
                    // Keep parsed names through the whole ALTER. A temporary name may
                    // contain a comma or padding that would change how it parses.
                    rename_in_keys(&mut bucket_keys, name, &new_name);
                    // Field-scoped options can reference the column in their keys
                    // or in values that list top-level fields.
                    rename_field_scoped_options(&mut new_schema.options, name, &new_name);
                }
                SchemaChange::DropColumn { field_names } => {
                    let (fields, name) = column_parent(&mut fields, &field_names)?;
                    let idx = column_index(fields, name, &field_names)?;
                    if field_names.len() > 1 {
                        if fields.len() == 1 {
                            return Err(crate::Error::Unsupported {
                                message: "Cannot drop all fields in table".to_string(),
                            });
                        }
                        fields.remove(idx);
                        continue;
                    }
                    if new_schema.partition_keys.iter().any(|k| k == name)
                        || new_schema.primary_keys.iter().any(|k| k == name)
                    {
                        return Err(crate::Error::Unsupported {
                            message: format!(
                                "Cannot drop partition or primary key column '{name}' of table {full_name}"
                            ),
                        });
                    }
                    assert_not_updating_primary_key_index_column(self, name, "drop")?;
                    assert_not_updating_bucket_key_column(
                        &old_bucket_key_field_ids,
                        &fields[idx],
                        "drop",
                    )?;
                    // Dropping a column referenced by `bucket-key` / `sequence.field`
                    // would silently break bucket assignment / sequence ordering on
                    // existing data (e.g. `bucket_key_indices` becomes empty and writes
                    // fall back to bucket 0), so reject it instead.
                    {
                        let core_options = CoreOptions::new(&new_schema.options);
                        if bucket_keys.iter().any(|k| k == name) {
                            return Err(crate::Error::Unsupported {
                                message: format!(
                                    "Cannot drop column '{name}' referenced by '{BUCKET_KEY_OPTION}'"
                                ),
                            });
                        }
                        let is_sequence_field = renamed_sequence_fields.as_ref().map_or_else(
                            || core_options.sequence_fields().contains(&name),
                            |sequence_fields| sequence_fields.iter().any(|field| field == name),
                        );
                        if is_sequence_field {
                            return Err(crate::Error::Unsupported {
                                message: format!(
                                    "Cannot drop column '{name}' referenced by '{SEQUENCE_FIELD_OPTION}'"
                                ),
                            });
                        }
                    }
                    // A CSV format table reads existing files positionally (no
                    // per-column header mapping), so dropping a column before an
                    // existing physical column shifts every later one: the
                    // permissive reader would truncate the trailing field and
                    // mis-assign the rest, silently returning wrong values.
                    // Partition keys are excluded from the physical CSV layout (as
                    // Java's FormatReadBuilder does), so only non-partition fields
                    // after the dropped column count. Dropping the last physical
                    // column is safe. Reject the shifting case.
                    {
                        let core_options = CoreOptions::new(&new_schema.options);
                        let shifts_physical = fields
                            .iter()
                            .skip(idx + 1)
                            .any(|f| !new_schema.partition_keys.iter().any(|k| k == f.name()));
                        if core_options.is_format_table()
                            && core_options.file_format() == "csv"
                            && shifts_physical
                        {
                            return Err(crate::Error::Unsupported {
                                message: format!(
                                    "Cannot drop non-trailing column '{name}' of a CSV format table: it shifts the physical column positions of existing files"
                                ),
                            });
                        }
                    }
                    if fields.len() == 1 {
                        return Err(crate::Error::Unsupported {
                            message: "Cannot drop all fields in table".to_string(),
                        });
                    }
                    if fields[idx].data_type().is_blob_file_field()
                        || matches!(fields[idx].data_type(), DataType::Vector(_))
                    {
                        remove_blob_field_options(&mut new_schema.options, name);
                    }
                    fields.remove(idx);
                    // Drop the column's field-scoped aggregation options so no
                    // orphaned `fields.<col>.*` keys remain (which would otherwise
                    // fail the aggregation re-validation below).
                    remove_field_scoped_options(&mut new_schema.options, name);
                }
                SchemaChange::UpdateColumnType {
                    field_names,
                    new_data_type,
                    keep_nullability,
                } => {
                    let name = field_names.join(".");
                    if field_names.len() == 1 {
                        let name = name.as_str();
                        // Existing partitions, bucket assignment, and key encoding
                        // were all written with the old key type.
                        if new_schema.partition_keys.iter().any(|k| k == name) {
                            return Err(crate::Error::Unsupported {
                                message: format!("Cannot update partition column: [{name}]"),
                            });
                        }
                        if new_schema.primary_keys.iter().any(|k| k == name) {
                            return Err(crate::Error::Unsupported {
                                message: "Cannot update primary key".to_string(),
                            });
                        }
                        assert_not_updating_primary_key_index_column(self, name, "update type of")?;
                        let idx = column_index(&fields, name, &field_names)?;
                        let old = &fields[idx];
                        assert_not_updating_bucket_key_column(
                            &old_bucket_key_field_ids,
                            old,
                            "update type of",
                        )?;
                        // Mirrors Java `assertNotChangingBlobColumnType`: BLOB
                        // columns use a dedicated storage layout that other types
                        // cannot be converted to or from.
                        if old.data_type().is_blob_file_field()
                            || new_data_type.is_blob_file_field()
                        {
                            return Err(crate::Error::Unsupported {
                                message: format!(
                                    "Cannot change column type involving BLOB: [{name}] {:?} -> {new_data_type:?}",
                                    old.data_type()
                                ),
                            });
                        }
                    }
                    let field = update_column_type(&mut fields, &field_names, |source| {
                        let target = if keep_nullability {
                            new_data_type.copy_with_nullable(source.is_nullable())?
                        } else {
                            assert_nullability_change(
                                source.is_nullable(),
                                new_data_type.is_nullable(),
                                &name,
                                disable_null_to_not_null,
                            )?;
                            new_data_type
                        };
                        if !crate::spec::supports_cast(source, &target, allow_explicit_cast)
                            || !crate::arrow::nested_evolution::supports_column_cast(
                                source, &target,
                            )
                        {
                            return Err(crate::Error::Unsupported {
                                message: format!("Column type {name}[{source:?}] cannot be converted to {target:?} without losing information."),
                            });
                        }
                        Ok(target)
                    })?;
                    // Java validates the enclosing field even for an equivalent
                    // type. UpdateColumnNullability is a separate operation.
                    crate::table::validate_default_value(field)?;
                }
                SchemaChange::UpdateColumnNullability {
                    field_names,
                    new_nullability,
                } => {
                    if new_nullability
                        && field_names.len() == 1
                        && new_schema.primary_keys.contains(&field_names[0])
                    {
                        return Err(crate::Error::Unsupported {
                            message: "Cannot change nullability of primary key".to_string(),
                        });
                    }
                    update_column_type(&mut fields, &field_names, |source| {
                        assert_nullability_change(
                            source.is_nullable(),
                            new_nullability,
                            &field_names.join("."),
                            disable_null_to_not_null,
                        )?;
                        source.copy_with_nullable(new_nullability)
                    })?;
                }
                SchemaChange::UpdateColumnComment {
                    field_names,
                    new_comment,
                } => {
                    if let Some(comment) = new_comment.as_deref().filter(|s| is_column_directive(s))
                    {
                        return Err(crate::Error::ConfigInvalid {
                            message: format!("Should not alter existing field's type through column directives: {comment}"),
                        });
                    }
                    let (field, _) = column_mut(&mut fields, &field_names)?;
                    field.description = new_comment;
                }
                SchemaChange::UpdateColumnDefaultValue {
                    field_names,
                    new_default_value,
                } => {
                    let (field, _) = column_mut(&mut fields, &field_names)?;
                    field.default_value = new_default_value;
                    crate::table::validate_default_value(field)?;
                }
                SchemaChange::UpdateColumnPosition { column_move } => {
                    apply_move(&mut fields, &column_move, full_name)?;
                }
            }
        }

        if let Some(value) = new_schema.options.get_mut(BUCKET_KEY_OPTION) {
            rewrite_bucket_keys(value, &bucket_keys)?;
        }

        if let Some(sequence_fields) = renamed_sequence_fields {
            if let Some(name) = sequence_fields
                .iter()
                .find(|name| name.contains(',') || java_trim(name) != name.as_str())
            {
                return Err(crate::Error::ConfigInvalid {
                    message: format!(
                        "Cannot represent column '{name}' in '{SEQUENCE_FIELD_OPTION}'."
                    ),
                });
            }
            let value = new_schema.options[SEQUENCE_FIELD_OPTION]
                .split(',')
                .zip(&sequence_fields)
                .enumerate()
                .map(|(position, (entry, name))| {
                    if java_trim(entry) == name {
                        return entry;
                    }
                    renamed_sequence_entries
                        .as_ref()
                        .and_then(|entries| entries.get(position))
                        .filter(|s| java_trim(s) == name)
                        .map_or(name.as_str(), String::as_str)
                })
                .collect::<Vec<_>>()
                .join(",");
            new_schema
                .options
                .insert(SEQUENCE_FIELD_OPTION.to_string(), value);
        }

        // SchemaManagerUtils.applyNotNestedColumnRename applies the complete
        // mapping once to the original keys, not transitively through aliases.
        if !key_renames.is_empty() {
            let mapped_keys: Vec<_> = self
                .primary_keys
                .iter()
                .map(|key| key_renames.get(key).unwrap_or(key).clone())
                .collect();
            let names = fields
                .iter()
                .map(|f| f.name().to_string())
                .collect::<Vec<_>>();
            Schema::validate_primary_keys(&names, &mapped_keys)?;
            // The sequential renames track the original key columns. A reused
            // alias can make the one-step mapping point to a different field.
            if mapped_keys != new_schema.primary_keys {
                return Err(crate::Error::ConfigInvalid {
                    message: "Renaming columns would bind a primary key to a different field."
                        .into(),
                });
            }
        }
        // SchemaValidation.validateFieldsPrefix sees the final ALTER result.
        // Do not reject unrelated options from older tables.
        for name in renamed_collections {
            if name != "default-aggregate-function"
                && field_index(&fields, &name).is_none()
                && new_schema.options.keys().any(|key| {
                    key.strip_prefix("fields.")
                        .and_then(|rest| rest.split('.').next())
                        .is_some_and(|names| names.split(',').any(|field| field == name))
                })
            {
                return Err(crate::Error::ConfigInvalid {
                    message: format!("Field {name} can not be found in table schema."),
                });
            }
        }
        // Java rebuilds Schema after ALTER, including keys supplied as options.
        new_schema.partition_keys =
            Schema::normalize_partition_keys(&new_schema.partition_keys, &mut new_schema.options)?;
        new_schema.primary_keys =
            Schema::normalize_primary_keys(&new_schema.primary_keys, &mut new_schema.options)?;
        Schema::normalize_fields(
            &mut fields,
            &new_schema.partition_keys,
            &new_schema.primary_keys,
            &mut new_schema.options,
        )?;
        new_schema.fields = fields;
        new_schema.highest_field_id =
            highest_field_id.max(Self::current_highest_field_id(&new_schema.fields));

        super::generated_column::validate_evolution(&self.fields, &new_schema.fields)?;

        if PartialUpdateConfig::new(&new_schema.options).is_enabled()
            && self.core_options().ignore_delete()
            && !CoreOptions::new(&new_schema.options).ignore_delete()
        {
            return Err(crate::Error::Unsupported {
                message: "Cannot change ignore-delete from true to false.".to_string(),
            });
        }

        // Older tables may have an unsupported spelling. Keep unrelated ALTERs possible.
        if new_schema.options.get(MERGE_ENGINE_OPTION) != self.options.get(MERGE_ENGINE_OPTION) {
            Schema::validate_merge_engine(&new_schema.options)?;
            if matches!(
                self.core_options().table_type(),
                Ok(TableType::Table | TableType::MaterializedTable)
            ) && is_sparse_update_option(new_schema.options.get(MERGE_ENGINE_OPTION))
                != is_sparse_update_option(self.options.get(MERGE_ENGINE_OPTION))
            {
                return Err(crate::Error::Unsupported {
                    message: "Cannot change merge-engine to or from sparse-update".into(),
                });
            }
        }
        for key in new_schema.options.keys() {
            super::validate_schema_option(key)?;
        }
        Schema::validate_final_schema(
            &new_schema.fields,
            &self.fields,
            &new_schema.partition_keys,
            &new_schema.primary_keys,
            &new_schema.options,
        )?;
        Ok(new_schema)
    }

    pub fn comment(&self) -> Option<&str> {
        self.comment.as_deref()
    }

    pub fn time_millis(&self) -> i64 {
        self.time_millis
    }

    /// Compute the effective bucket key columns.
    ///
    /// Priority: explicit `bucket-key` option > primary keys > all non-partition fields.
    pub fn bucket_keys(&self) -> Vec<String> {
        let core_options = CoreOptions::new(&self.options);
        if let Some(keys) = core_options.bucket_key() {
            return keys;
        }
        if !self.primary_keys.is_empty() {
            return self.trimmed_primary_keys();
        }
        let partition_set: HashSet<&str> = self.partition_keys.iter().map(String::as_str).collect();
        self.fields
            .iter()
            .filter(|f| !partition_set.contains(f.name()))
            .map(|f| f.name().to_string())
            .collect()
    }
}

/// Whether `name` is one Paimon reserves for a system column. Java
/// `SpecialFields.SYSTEM_FIELD_NAMES` plus the `_KEY_` key-field prefix.
pub(crate) fn is_reserved_system_field_name(name: &str) -> bool {
    name.starts_with(KEY_FIELD_PREFIX) || SYSTEM_FIELD_NAMES.contains(&name)
}

// Java SpecialFields.SYSTEM_FIELD_NAMES.
const SYSTEM_FIELD_NAMES: [&str; 5] = [
    SEQUENCE_NUMBER_FIELD_NAME,
    VALUE_KIND_FIELD_NAME,
    "_LEVEL",
    ROW_KIND_FIELD_NAME,
    ROW_ID_FIELD_NAME,
];
const KEY_FIELD_PREFIX: &str = "_KEY_";

/// Reject column names reserved for system use, mirroring Java `SpecialFields`.
///
/// A user column colliding with a system field is otherwise excluded from the
/// physical read and silently filled with the system value.
fn validate_no_reserved_field_names(fields: &[DataField]) -> crate::Result<()> {
    for field in fields {
        let name = field.name();
        if name.starts_with(KEY_FIELD_PREFIX) || SYSTEM_FIELD_NAMES.contains(&name) {
            return Err(crate::Error::ConfigInvalid {
                message: format!(
                    "Field name '{name}' is reserved for system use and cannot be used in a table schema"
                ),
            });
        }
    }
    Ok(())
}

fn validate_field_name(name: &str) -> crate::Result<()> {
    if is_java_whitespace_only(name) {
        return Err(crate::Error::ConfigInvalid {
            message: "Field names must contain at least one non-whitespace character.".into(),
        });
    }
    Ok(())
}

fn validate_field_names(fields: &[DataField], previous_fields: &[DataField]) -> crate::Result<()> {
    if fields == previous_fields {
        return Ok(());
    }
    // Match each existing field ID once within its row.
    let mut previous_by_id: HashMap<_, _> = previous_fields
        .iter()
        .map(|field| (field.id(), field))
        .collect();
    let mut names = HashSet::with_capacity(fields.len());
    for field in fields {
        if !names.insert(field.name()) {
            return Err(crate::Error::ConfigInvalid {
                message: format!("Duplicate field name '{}' in ROW.", field.name()),
            });
        }
        let previous = previous_by_id.remove(&field.id());
        if previous.is_none_or(|old| old.name() != field.name()) {
            validate_field_name(field.name())?;
        }
        validate_nested_field_names(field.data_type(), previous.map(DataField::data_type))?;
    }
    Ok(())
}

fn validate_nested_field_names(
    data_type: &DataType,
    previous_type: Option<&DataType>,
) -> crate::Result<()> {
    match data_type {
        DataType::Row(row) => {
            let previous_fields = match previous_type {
                Some(DataType::Row(previous)) => previous.fields(),
                _ => &[],
            };
            validate_field_names(row.fields(), previous_fields)
        }
        DataType::Array(array) => {
            let previous_element = match previous_type {
                Some(DataType::Array(previous)) => Some(previous.element_type()),
                _ => None,
            };
            validate_nested_field_names(array.element_type(), previous_element)
        }
        DataType::Multiset(multiset) => {
            let previous_element = match previous_type {
                Some(DataType::Multiset(previous)) => Some(previous.element_type()),
                _ => None,
            };
            validate_nested_field_names(multiset.element_type(), previous_element)
        }
        DataType::Map(map) => {
            let (previous_key, previous_value) = match previous_type {
                Some(DataType::Map(previous)) => {
                    (Some(previous.key_type()), Some(previous.value_type()))
                }
                _ => (None, None),
            };
            validate_nested_field_names(map.key_type(), previous_key)?;
            validate_nested_field_names(map.value_type(), previous_value)
        }
        _ => Ok(()),
    }
}

fn is_column_directive(comment: &str) -> bool {
    let s = java_trim(comment);
    s.starts_with("__VECTOR") || s.starts_with("__BLOB") || s.starts_with("__VIDEO")
}

fn missing_column(path: &[String]) -> crate::Error {
    crate::Error::ColumnNotExist {
        full_name: String::new(),
        column: path.join("."),
    }
}

fn column_index(fields: &[DataField], name: &str, path: &[String]) -> crate::Result<usize> {
    field_index(fields, name).ok_or_else(|| missing_column(path))
}

/// Follow a path to a field's containing ROW, preserving wrappers and IDs.
/// ARRAY and MAP each consume one placeholder step, conventionally "element" and "value".
fn column_parent<'a, 'b>(
    fields: &'a mut Vec<DataField>,
    path: &'b [String],
) -> crate::Result<(&'a mut Vec<DataField>, &'b str)> {
    let Some((name, parents)) = path.split_last() else {
        return Err(crate::Error::ConfigInvalid {
            message: "Schema change has empty fieldNames".to_string(),
        });
    };
    if parents.is_empty() {
        return Ok((fields, name));
    }
    let (field, depth) = column_mut(fields, parents)?;
    match collection_type_mut(&mut field.typ, depth) {
        DataType::Row(row) => Ok((&mut row.fields, name)),
        _ => Err(missing_column(path)),
    }
}

/// Resolve the last named field and the number of collection steps after it.
/// Java attaches comments and defaults to the field, while type and nullability
/// changes descend through any remaining ARRAY elements or MAP values.
fn column_mut<'a>(
    mut fields: &'a mut [DataField],
    path: &[String],
) -> crate::Result<(&'a mut DataField, usize)> {
    if path.is_empty() {
        return Err(crate::Error::ConfigInvalid {
            message: "Schema change has empty fieldNames".to_string(),
        });
    }
    let mut pos = 0;
    loop {
        let idx = column_index(fields, &path[pos], &path[..=pos])?;
        let field = &mut fields[idx];
        pos += 1;
        let start = pos;
        let mut typ = field.data_type();
        // NestedColumnModifier uses the type to interpret each placeholder.
        // A MAP step always selects the value, regardless of its spelling.
        while pos < path.len() {
            typ = match typ {
                DataType::Array(array) => array.element_type(),
                DataType::Map(map) => map.value_type(),
                DataType::Row(_) => break,
                _ => return Err(missing_column(&path[..=pos])),
            };
            pos += 1;
        }
        let depth = pos - start;
        if pos == path.len() {
            return Ok((field, depth));
        }
        let DataType::Row(row) = collection_type_mut(&mut field.typ, depth) else {
            unreachable!("only ROWs contain named fields")
        };
        fields = &mut row.fields;
    }
}

fn collection_type_mut(mut typ: &mut DataType, depth: usize) -> &mut DataType {
    for _ in 0..depth {
        typ = match typ {
            DataType::Array(array) => &mut array.element_type,
            DataType::Map(map) => &mut map.value_type,
            _ => unreachable!("collection steps checked by column_mut"),
        };
    }
    typ
}

/// Unlike ADD or DROP, a type change can end at a collection element itself.
fn update_column_type<'a>(
    fields: &'a mut [DataField],
    path: &[String],
    update: impl FnOnce(&DataType) -> crate::Result<DataType>,
) -> crate::Result<&'a DataField> {
    let (field, depth) = column_mut(fields, path)?;
    let typ = collection_type_mut(&mut field.typ, depth);
    *typ = update(typ)?;
    Ok(field)
}

/// Index of the field with the given name, if any.
fn field_index(fields: &[DataField], name: &str) -> Option<usize> {
    fields.iter().position(|f| f.name() == name)
}

/// Mirrors Java `SchemaManager.assertNullabilityChange`: converting a nullable
/// column to NOT NULL is rejected unless explicitly enabled, because existing
/// rows may already contain NULLs.
fn assert_nullability_change(
    old_nullable: bool,
    new_nullable: bool,
    field_name: &str,
    disable_null_to_not_null: bool,
) -> crate::Result<()> {
    if disable_null_to_not_null && old_nullable && !new_nullable {
        return Err(crate::Error::Unsupported {
            message: format!(
                "Cannot update column type from nullable to non nullable for {field_name}. \
                 You can set table configuration option 'alter-column-null-to-not-null.disabled' = 'false' \
                 to allow converting null columns to not null"
            ),
        });
    }
    Ok(())
}

/// Reject destructive changes to columns referenced by a primary-key index.
///
/// The index metadata and existing index files are tied to the original column
/// name and type. Mirrors Java
/// `SchemaManager.assertNotUpdatingPrimaryKeyIndexColumn`.
fn assert_not_updating_primary_key_index_column(
    schema: &TableSchema,
    field_name: &str,
    operation: &str,
) -> crate::Result<()> {
    let options = schema.options();
    let core_options = CoreOptions::new(options);
    if schema.primary_keys().is_empty() || core_options.data_evolution_enabled() {
        return Ok(());
    }
    let is_vector_index_column = core_options.vector_index_enabled()
        && core_options
            .vector_index_columns()
            .iter()
            .any(|column| column == field_name);
    let is_full_text_index_column = core_options
        .full_text_index_columns()
        .iter()
        .any(|column| column == field_name);

    let is_scalar_index_column = ["btree", "bitmap", "multivalue", "fm"]
        .iter()
        .any(|family| {
            core_options
                .global_index_columns(family)
                .iter()
                .any(|column| column == field_name)
        });
    if is_vector_index_column || is_full_text_index_column || is_scalar_index_column {
        return Err(crate::Error::Unsupported {
            message: format!("Cannot {operation} primary-key index column: [{field_name}]"),
        });
    }
    Ok(())
}

fn assert_not_updating_bucket_key_column(
    old_bucket_key_field_ids: &HashSet<i32>,
    field: &DataField,
    operation: &str,
) -> crate::Result<()> {
    if old_bucket_key_field_ids.contains(&field.id()) {
        return Err(crate::Error::Unsupported {
            message: format!("Cannot {operation} bucket-key column: [{}]", field.name()),
        });
    }
    Ok(())
}

/// Rename exact matches in a list of resolved column names.
fn rename_in_keys(keys: &mut [String], old: &str, new: &str) {
    for key in keys.iter_mut() {
        if key == old {
            *key = new.to_string();
        }
    }
}

/// Only replace renamed entries. Keep the spelling of other entries, including
/// the blank ones skipped by `CoreOptions::bucket_key`.
fn rewrite_bucket_keys(value: &mut String, keys: &[String]) -> crate::Result<()> {
    let mut entries: Vec<_> = value.split(',').collect();
    let non_empty = entries.iter_mut().filter(|entry| !entry.trim().is_empty());
    for (entry, name) in non_empty.zip(keys) {
        if entry.trim() == name {
            continue;
        }
        if name.is_empty() || name.contains(',') || name.trim() != name {
            return Err(crate::Error::ConfigInvalid {
                message: format!("Cannot represent column '{name}' in '{BUCKET_KEY_OPTION}'."),
            });
        }
        *entry = name;
    }
    *value = entries.join(",");
    Ok(())
}

/// The highest field ID nested inside a data type, or -1 if it contains none.
fn highest_nested_field_id(data_type: &DataType) -> i32 {
    match data_type {
        DataType::Array(t) => highest_nested_field_id(t.element_type()),
        DataType::Multiset(t) => highest_nested_field_id(t.element_type()),
        DataType::Map(t) => {
            highest_nested_field_id(t.key_type()).max(highest_nested_field_id(t.value_type()))
        }
        DataType::Row(t) => t
            .fields()
            .iter()
            .map(|f| f.id().max(highest_nested_field_id(f.data_type())))
            .max()
            .unwrap_or(-1),
        _ => -1,
    }
}

/// Collect the field ids of `fields` and of any fields nested inside their
/// complex types, in traversal order. Used to detect duplicate ids.
fn collect_field_ids(fields: &[DataField], out: &mut Vec<i32>) {
    for field in fields {
        out.push(field.id());
        collect_nested_field_ids(field.data_type(), out);
    }
}

fn collect_nested_field_ids(data_type: &DataType, out: &mut Vec<i32>) {
    match data_type {
        DataType::Array(t) => collect_nested_field_ids(t.element_type(), out),
        DataType::Multiset(t) => collect_nested_field_ids(t.element_type(), out),
        DataType::Map(t) => {
            collect_nested_field_ids(t.key_type(), out);
            collect_nested_field_ids(t.value_type(), out);
        }
        DataType::Row(t) => collect_field_ids(t.fields(), out),
        _ => {}
    }
}

/// Reassign the IDs of all row fields nested inside a data type from the
/// table-wide highest field ID, so they cannot collide with existing fields.
///
/// Mirrors Java `ReassignFieldId`: IDs nested inside a field's type are
/// assigned before the field's own ID.
fn reassign_field_ids(data_type: DataType, next_id: &mut i32) -> DataType {
    let nullable = data_type.is_nullable();
    match data_type {
        DataType::Array(t) => DataType::Array(ArrayType::with_nullable(
            nullable,
            reassign_field_ids(t.element_type().clone(), next_id),
        )),
        DataType::Multiset(t) => DataType::Multiset(MultisetType::with_nullable(
            nullable,
            reassign_field_ids(t.element_type().clone(), next_id),
        )),
        DataType::Map(t) => DataType::Map(MapType::with_nullable(
            nullable,
            reassign_field_ids(t.key_type().clone(), next_id),
            reassign_field_ids(t.value_type().clone(), next_id),
        )),
        DataType::Row(t) => {
            let fields = t
                .fields()
                .iter()
                .map(|f| {
                    let typ = reassign_field_ids(f.data_type().clone(), next_id);
                    *next_id += 1;
                    f.clone().with_id(*next_id).with_data_type(typ)
                })
                .collect();
            DataType::Row(RowType::with_nullable(nullable, fields))
        }
        other => other,
    }
}

/// Java ColumnDirectiveUtils converts an ARRAY declaration and keeps any
/// description following the dimension. The dimension is stored in the type.
fn vector_directive(
    name: &str,
    data_type: &DataType,
    comment: Option<&str>,
) -> crate::Result<Option<(DataType, Option<String>)>> {
    let Some(comment) = comment.map(java_trim).filter(|s| s.starts_with("__VECTOR")) else {
        return Ok(None);
    };
    let invalid = || crate::Error::ConfigInvalid {
        message: format!(
            "Expected '__VECTOR_FIELD;<dimension>' for column {name}, got '{comment}'."
        ),
    };
    let spec = comment
        .strip_prefix("__VECTOR_FIELD;")
        .ok_or_else(invalid)?;
    let (dim, description) = spec.split_once(';').unwrap_or((spec, ""));
    let dim = java_trim(dim)
        .parse::<i32>()
        .ok()
        .filter(|n| *n > 0)
        .ok_or_else(invalid)?;
    let DataType::Array(array) = data_type else {
        return Err(crate::Error::ConfigInvalid {
            message: format!(
                "Column {name} declared with a VECTOR directive must be of ARRAY type."
            ),
        });
    };
    let vector = crate::spec::VectorType::try_new(
        data_type.is_nullable(),
        dim as u32,
        array.element_type().clone(),
    )?;
    let description = java_trim(description);
    Ok(Some((
        DataType::Vector(vector),
        (!description.is_empty()).then(|| description.to_string()),
    )))
}

struct BlobCommentDirective {
    option_key: &'static str,
    comment: Option<String>,
}

fn parse_blob_comment_directive(
    comment: Option<&str>,
) -> crate::Result<Option<BlobCommentDirective>> {
    let Some(comment) = comment else {
        return Ok(None);
    };
    let comment = java_trim(comment);
    if !comment.starts_with("__BLOB") && !comment.starts_with("__VIDEO") {
        return Ok(None);
    }
    let Some((option_key, marker)) = match_blob_comment_directive(comment) else {
        return Err(crate::Error::ConfigInvalid {
            message: format!(
                "Unsupported BLOB comment directive '{comment}'. Supported directives are \
                 '{BLOB_FIELD_DIRECTIVE}', '{BLOB_DESCRIPTOR_FIELD_DIRECTIVE}', and \
                 '{BLOB_VIEW_FIELD_DIRECTIVE}'."
            ),
        });
    };
    let real_comment = if comment.len() == marker.len() {
        None
    } else {
        let real_comment = java_trim(&comment[marker.len() + 1..]);
        (!real_comment.is_empty()).then(|| real_comment.to_string())
    };
    Ok(Some(BlobCommentDirective {
        option_key,
        comment: real_comment,
    }))
}

fn match_blob_comment_directive(comment: &str) -> Option<(&'static str, &'static str)> {
    [
        (BLOB_VIEW_FIELD_DIRECTIVE, BLOB_VIEW_FIELD_OPTION),
        (
            BLOB_DESCRIPTOR_FIELD_DIRECTIVE,
            BLOB_DESCRIPTOR_FIELD_OPTION,
        ),
        (BLOB_FIELD_DIRECTIVE, BLOB_FIELD_OPTION),
        ("__VIDEO_FRAME_FIELD", VIDEO_FRAME_FIELD_OPTION),
    ]
    .into_iter()
    .find_map(|(marker, option_key)| {
        if !comment.starts_with(marker) {
            return None;
        }
        if comment.len() == marker.len() || comment.as_bytes().get(marker.len()) == Some(&b';') {
            Some((option_key, marker))
        } else {
            None
        }
    })
}

fn append_csv_option(options: &mut HashMap<String, String>, key: &'static str, field_name: &str) {
    // Java ColumnDirectiveUtils.modifyFieldOptions migrates the fallback
    // before adding a canonical entry so existing descriptor fields survive.
    if key == BLOB_DESCRIPTOR_FIELD_OPTION && options.get(key).is_none_or(String::is_empty) {
        if let Some(value) = options.remove(BLOB_DESCRIPTOR_FIELD_FALLBACK) {
            options.insert(key.to_string(), value);
        }
    }
    let value = append_csv_field(options.get(key).map(String::as_str), field_name);
    options.insert(key.to_string(), value);
}

fn remove_blob_field_options(options: &mut HashMap<String, String>, field_name: &str) {
    for key in [
        BLOB_FIELD_OPTION,
        BLOB_DESCRIPTOR_FIELD_OPTION,
        BLOB_DESCRIPTOR_FIELD_FALLBACK,
        BLOB_VIEW_FIELD_OPTION,
        VIDEO_FRAME_FIELD_OPTION,
        "vector-field",
    ] {
        let Some(value) = options.get(key) else {
            continue;
        };
        // An exact empty canonical value disables fallback keys in Java.
        // Dropping an unrelated column must preserve that override.
        if value.is_empty() {
            continue;
        }
        let retained = value
            .split(',')
            .map(str::trim)
            .filter(|name| !name.is_empty() && *name != field_name)
            .collect::<Vec<_>>()
            .join(",");
        if retained.is_empty() {
            options.remove(key);
        } else {
            options.insert(key.to_string(), retained);
        }
    }
}

fn append_csv_field(existing: Option<&str>, field_name: &str) -> String {
    let mut fields = existing
        .into_iter()
        .flat_map(|value| value.split(','))
        .map(str::trim)
        .filter(|field| !field.is_empty())
        .map(ToString::to_string)
        .collect::<Vec<_>>();
    if !fields.iter().any(|field| field == field_name) {
        fields.push(field_name.to_string());
    }
    fields.join(",")
}

fn normalize_blob_field_type(field_name: &str, data_type: DataType) -> crate::Result<DataType> {
    let nullable = data_type.is_nullable();
    match data_type {
        ref value if value.is_blob_file_field() => Ok(data_type),
        DataType::Binary(_) | DataType::VarBinary(_) => {
            Ok(DataType::Blob(BlobType::with_nullable(nullable)))
        }
        other => Err(crate::Error::ConfigInvalid {
            message: format!(
                "BLOB field option references non-binary column '{field_name}' with type {other:?}"
            ),
        }),
    }
}

/// Insert a brand-new field according to an optional move (used by `AddColumn`).
fn insert_field_with_move(
    fields: &mut Vec<DataField>,
    field: DataField,
    column_move: Option<&ColumnMove>,
    full_name: &str,
) -> crate::Result<()> {
    let Some(mv) = column_move else {
        fields.push(field);
        return Ok(());
    };
    match mv.move_type() {
        ColumnMoveType::FIRST => fields.insert(0, field),
        ColumnMoveType::LAST => fields.push(field),
        ColumnMoveType::AFTER | ColumnMoveType::BEFORE => {
            let reference = move_reference(mv)?;
            let ref_idx =
                field_index(fields, reference).ok_or_else(|| crate::Error::ColumnNotExist {
                    full_name: full_name.to_string(),
                    column: reference.to_string(),
                })?;
            let at = match mv.move_type() {
                ColumnMoveType::AFTER => ref_idx + 1,
                _ => ref_idx,
            };
            fields.insert(at, field);
        }
    }
    Ok(())
}

/// Move an existing field to a new position (used by `UpdateColumnPosition`).
///
/// Mirrors Java `SchemaManager.applyMove`: remove the field first, then resolve
/// the reference index in the reduced list so the offset is already adjusted.
fn apply_move(fields: &mut Vec<DataField>, mv: &ColumnMove, full_name: &str) -> crate::Result<()> {
    let idx = field_index(fields, mv.field_name()).ok_or_else(|| crate::Error::ColumnNotExist {
        full_name: full_name.to_string(),
        column: mv.field_name().to_string(),
    })?;
    let field = fields.remove(idx);
    match mv.move_type() {
        ColumnMoveType::FIRST => fields.insert(0, field),
        ColumnMoveType::LAST => fields.push(field),
        ColumnMoveType::AFTER | ColumnMoveType::BEFORE => {
            let reference = move_reference(mv)?;
            let ref_idx =
                field_index(fields, reference).ok_or_else(|| crate::Error::ColumnNotExist {
                    full_name: full_name.to_string(),
                    column: reference.to_string(),
                })?;
            let at = match mv.move_type() {
                ColumnMoveType::AFTER => ref_idx + 1,
                _ => ref_idx,
            };
            fields.insert(at, field);
        }
    }
    Ok(())
}

/// The reference (anchor) field name required by `AFTER`/`BEFORE` moves.
fn move_reference(mv: &ColumnMove) -> crate::Result<&str> {
    mv.reference_field_name()
        .ok_or_else(|| crate::Error::ConfigInvalid {
            message: format!(
                "Move of type {:?} requires a reference field name",
                mv.move_type()
            ),
        })
}

/// Must match Java Paimon's `SpecialFields.KEY_FIELD_ID_START`. Duplicated
/// primary-key fields belong to reserved ID space, outside all user fields.
pub(crate) const KEY_FIELD_ID_START: i32 = i32::MAX / 2;

pub const ROW_ID_FIELD_NAME: &str = "_ROW_ID";

pub const ROW_ID_FIELD_ID: i32 = i32::MAX - 5;

pub const SEQUENCE_NUMBER_FIELD_NAME: &str = "_SEQUENCE_NUMBER";

/// Must match Java Paimon's `SpecialFields.SEQUENCE_NUMBER` (Integer.MAX_VALUE - 1).
pub const SEQUENCE_NUMBER_FIELD_ID: i32 = i32::MAX - 1;

pub const VALUE_KIND_FIELD_NAME: &str = "_VALUE_KIND";

/// Must match Java Paimon's `SpecialFields.VALUE_KIND` (Integer.MAX_VALUE - 2).
pub const VALUE_KIND_FIELD_ID: i32 = i32::MAX - 2;

/// Hidden value column used by Java's SparseUpdateMergeFunction.
pub(crate) const SPARSE_UPDATE_FIELD_NAME: &str = "_SPARSE_UPDATE";
pub(crate) const SPARSE_UPDATE_FIELD_ID: i32 = i32::MAX - 6;

pub const ROW_KIND_FIELD_NAME: &str = "rowkind";

/// A row's global id. Nullable: a data file lacking `first_row_id` yields nulls.
pub(crate) fn row_id_data_field() -> DataField {
    DataField::new(
        ROW_ID_FIELD_ID,
        ROW_ID_FIELD_NAME.to_string(),
        DataType::BigInt(crate::spec::BigIntType::with_nullable(true)),
    )
}

/// `_ROW_ID` conditions alone can be converted to positional row ranges.
pub(crate) fn is_row_id_column(name: &str) -> bool {
    name == ROW_ID_FIELD_NAME
}

/// Java's row-tracking version column. A missing or NULL physical value is
/// supplied from the data file's max sequence number.
pub(crate) fn sequence_number_data_field() -> DataField {
    DataField::new(
        SEQUENCE_NUMBER_FIELD_ID,
        SEQUENCE_NUMBER_FIELD_NAME.to_string(),
        DataType::BigInt(crate::spec::BigIntType::with_nullable(false)),
    )
}

/// Row-tracking metadata has no index in the logical table schema. Resolve
/// predicates by reserved name instead of interpreting a placeholder index as
/// a user column. `_VALUE_KIND` remains a physical KV column.
pub(crate) fn is_row_tracking_column(name: &str) -> bool {
    is_row_id_column(name) || name == SEQUENCE_NUMBER_FIELD_NAME
}

/// Must match Java Paimon's `SpecialFields.ROW_KIND` (Integer.MAX_VALUE - 4).
pub const ROW_KIND_FIELD_ID: i32 = i32::MAX - 4;

/// A field in a Paimon table schema.
#[serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Hash, Deserialize, Serialize)]
pub struct DataField {
    id: i32,
    name: String,
    #[serde(rename = "type")]
    typ: DataType,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    #[serde(rename = "defaultValue", skip_serializing_if = "Option::is_none")]
    default_value: Option<String>,
    #[serde(
        rename = "generationExpression",
        skip_serializing_if = "Option::is_none"
    )]
    generation_expression: Option<String>,
}

impl DataField {
    pub fn new(id: i32, name: String, typ: DataType) -> Self {
        Self {
            id,
            name,
            typ,
            description: None,
            default_value: None,
            generation_expression: None,
        }
    }

    pub fn id(&self) -> i32 {
        self.id
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn data_type(&self) -> &DataType {
        &self.typ
    }

    pub fn description(&self) -> Option<&str> {
        self.description.as_deref()
    }

    pub fn default_value(&self) -> Option<&str> {
        self.default_value.as_deref()
    }

    /// The stored expression for a generated physical column. Callers supply its value on write.
    pub fn generation_expression(&self) -> Option<&str> {
        self.generation_expression.as_deref()
    }

    pub fn with_id(mut self, new_id: i32) -> Self {
        self.id = new_id;
        self
    }

    pub fn with_name(mut self, new_name: String) -> Self {
        self.name = new_name;
        self
    }

    pub fn with_data_type(mut self, data_type: DataType) -> Self {
        self.typ = data_type;
        self
    }

    pub fn with_description(mut self, new_description: Option<String>) -> Self {
        self.description = new_description;
        self
    }

    pub fn with_default_value(mut self, default_value: Option<String>) -> Self {
        self.default_value = default_value;
        self
    }

    pub fn with_generation_expression(mut self, expression: Option<String>) -> Self {
        self.generation_expression = expression;
        self
    }
}

/// Quote an identifier the way Java `EncodingUtils.escapeIdentifier` does: wrap it
/// in backticks and double any backtick it contains.
pub fn escape_identifier(identifier: &str) -> String {
    format!("`{}`", identifier.replace('`', "``"))
}

pub fn escape_single_quotes(text: &str) -> String {
    text.replace('\'', "''")
}

// ======================= Schema (DDL) ===============================

/// Option key for primary key in table options (same as [CoreOptions.PRIMARY_KEY](https://github.com/apache/paimon/blob/release-1.3/paimon-api/src/main/java/org/apache/paimon/CoreOptions.java)).
pub const PRIMARY_KEY_OPTION: &str = "primary-key";
/// Option key for partition in table options (same as [CoreOptions.PARTITION](https://github.com/apache/paimon/blob/release-1.3/paimon-api/src/main/java/org/apache/paimon/CoreOptions.java)).
pub const PARTITION_OPTION: &str = "partition";
const MERGE_ENGINE_OPTION: &str = "merge-engine";

fn is_sparse_update_option(value: Option<&String>) -> bool {
    value.is_some_and(|value| value.eq_ignore_ascii_case("sparse-update"))
}

/// Schema of a table (logical DDL schema).
///
/// Corresponds to [org.apache.paimon.schema.Schema](https://github.com/apache/paimon/blob/release-1.3/paimon-api/src/main/java/org/apache/paimon/schema/Schema.java).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Schema {
    fields: Vec<DataField>,
    partition_keys: Vec<String>,
    primary_keys: Vec<String>,
    options: HashMap<String, String>,
    comment: Option<String>,
}

impl Schema {
    /// Build a schema with validation. Normalizes partition/primary keys from options if present.
    fn new(
        mut fields: Vec<DataField>,
        partition_keys: Vec<String>,
        primary_keys: Vec<String>,
        mut options: HashMap<String, String>,
        comment: Option<String>,
    ) -> crate::Result<Self> {
        let partition_keys = Self::normalize_partition_keys(&partition_keys, &mut options)?;
        let primary_keys = Self::normalize_primary_keys(&primary_keys, &mut options)?;
        Self::normalize_column_directives(&mut fields, &mut options)?;
        Self::normalize_fields(&mut fields, &partition_keys, &primary_keys, &mut options)?;
        Self::validate_final_schema(&fields, &[], &partition_keys, &primary_keys, &options)?;

        Ok(Self {
            fields,
            partition_keys,
            primary_keys,
            options,
            comment,
        })
    }

    /// Fill missing options and check the effective values before catalog-specific DDL.
    pub(crate) fn with_table_defaults(
        mut self,
        defaults: &HashMap<String, String>,
    ) -> crate::Result<Self> {
        for (key, value) in defaults {
            self.options
                .entry(key.clone())
                .or_insert_with(|| value.clone());
        }
        self.validate_create_options()?;
        Ok(self)
    }

    pub(crate) fn validate_create_options(&self) -> crate::Result<()> {
        if self
            .options
            .get("auto-create")
            .is_some_and(|v| v.eq_ignore_ascii_case("true"))
        {
            return Err(crate::Error::ConfigInvalid {
                message: "The value of auto-create property should be false.".into(),
            });
        }
        CoreOptions::new(&self.options).target_file_row_num()?;
        Ok(())
    }

    /// Apply the same normalization to wire schemas as to builder-created schemas.
    pub fn into_validated(self) -> crate::Result<Self> {
        Self::new(
            self.fields,
            self.partition_keys,
            self.primary_keys,
            self.options,
            self.comment,
        )
    }

    /// Validate the supplied parts of an external table definition, preserving
    /// the stored schema and its field IDs as in Java FileSystemSchemaManager.
    pub(crate) fn resolve_external_table(self, latest: &TableSchema) -> crate::Result<Self> {
        let mut existing = latest.to_schema();
        if !self.fields.is_empty() {
            // Assign deterministic IDs only to the rows used for comparison.
            let row = |schema: &Self| reassign_field_ids(DataType::Row(schema.row_type()), &mut 0);
            if row(&self) != row(&existing) {
                return Err(crate::Error::ConfigInvalid {
                    message: "External table fields do not match the existing schema.".into(),
                });
            }
        }
        for (name, supplied, stored) in [
            (
                "partition keys",
                &self.partition_keys,
                &existing.partition_keys,
            ),
            ("primary keys", &self.primary_keys, &existing.primary_keys),
        ] {
            if !supplied.is_empty() && supplied != stored {
                return Err(crate::Error::ConfigInvalid {
                    message: format!("External table {name} do not match the existing schema."),
                });
            }
        }
        for (key, value) in self.options {
            if matches!(key.as_str(), "owner" | "path") {
                existing.options.insert(key, value);
            } else if existing.options.get(&key) != Some(&value) {
                return Err(crate::Error::ConfigInvalid {
                    message: format!(
                        "External table option '{key}' does not match the existing schema."
                    ),
                });
            }
        }
        Ok(existing)
    }

    pub(crate) fn validate_fields_for_create(&self) -> crate::Result<()> {
        for key in self.options.keys() {
            super::validate_schema_option(key)?;
        }
        // Resolve keys as Java Schema does, without consuming options from the REST payload.
        let mut options = self.options.clone();
        let partition_keys = Self::normalize_partition_keys(&self.partition_keys, &mut options)?;
        let primary_keys = Self::normalize_primary_keys(&self.primary_keys, &mut options)?;
        Self::validate_column_names_and_keys(self.fields(), &partition_keys, &primary_keys)?;
        validate_field_names(self.fields(), &[])?;
        crate::table::validate_array_row_index_options(self.fields(), &primary_keys, &options)?;
        for field in self.fields() {
            if field.generation_expression().is_some() {
                return Err(crate::Error::Unsupported {
                    message: format!(
                        "Cannot create generated column '{}': Rust cannot type-check its generation expression.",
                        field.name()
                    ),
                });
            }
            super::generated_column::validate_no_nested_generated_columns(field.data_type())?;
            crate::table::validate_default_value(field)?;
        }
        Ok(())
    }

    fn validate_final_schema(
        fields: &[DataField],
        previous_fields: &[DataField],
        partition_keys: &[String],
        primary_keys: &[String],
        options: &HashMap<String, String>,
    ) -> crate::Result<()> {
        // Create and alter share this, so an unparsable type never lands.
        let table_type = CoreOptions::new(options).table_type()?;
        if primary_keys.is_empty() && CoreOptions::new(options).primary_key_nullable() {
            return Err(crate::Error::ConfigInvalid {
                message: format!(
                    "Option '{PRIMARY_KEY_NULLABLE_OPTION}' can only be enabled for a table with primary keys."
                ),
            });
        }
        validate_field_names(fields, previous_fields)?;
        validate_no_reserved_field_names(fields)?;
        super::generated_column::validate_schema(fields, options)?;
        Self::validate_key_field_types(fields, partition_keys, primary_keys, options)?;
        Self::validate_bucket_count(options)?;
        Self::validate_row_tracking(primary_keys, options)?;
        super::map_shredding::validate(fields, options)?;
        Self::validate_blob_fields(fields, partition_keys, primary_keys, options)?;
        Self::validate_decimal_formats(fields, options)?;
        Self::validate_primary_key_blob_configuration(fields, primary_keys, options)?;
        Self::validate_vector_store_fields(fields, partition_keys, options)?;
        crate::table::validate_array_row_index_options(fields, primary_keys, options)?;
        let partial_update = PartialUpdateConfig::new(options);
        partial_update.validate_create_mode(!primary_keys.is_empty())?;
        partial_update.validate_create_fields(fields, primary_keys)?;
        validate_no_aggregation_on_sequence_field(options)?;
        AggregationConfig::new(options).validate_create_mode(primary_keys, fields)?;
        Self::validate_first_row_changelog_producer(options)?;
        Self::validate_changelog_producer_requires_primary_keys(options, primary_keys)?;
        Self::validate_read_sequence_number_requires_primary_keys(options, primary_keys)?;
        Self::validate_rowkind_field(options, fields)?;
        Self::validate_deletion_vectors(options)?;
        Self::validate_bucket_keys(options, fields, partition_keys, primary_keys)?;
        Self::validate_sequence_field(options, fields, partition_keys, primary_keys)?;
        Self::validate_snapshot_sequence_ordering(options, primary_keys)?;
        Self::validate_pk_clustering_override(options, fields, primary_keys)?;
        Self::validate_read_batch_size(options)?;
        CoreOptions::new(options).validate_data_file_path_directory()?;
        let core_options = CoreOptions::new(options);
        if !core_options.is_format_table() {
            core_options.target_file_row_num()?;
        }
        if matches!(table_type, TableType::Table | TableType::MaterializedTable)
            && is_sparse_update_option(options.get(MERGE_ENGINE_OPTION))
            && (primary_keys.is_empty()
                || fields
                    .iter()
                    .any(|field| field.name() == SPARSE_UPDATE_FIELD_NAME))
        {
            return Err(crate::Error::ConfigInvalid {
                message: format!(
                    "merge-engine=sparse-update requires primary keys and reserves the {SPARSE_UPDATE_FIELD_NAME} column"
                ),
            });
        }
        if !core_options.data_evolution_enabled()
            && (!primary_keys.is_empty()
                || options
                    .keys()
                    .any(|key| key.starts_with("pk-") && key.ends_with(".index.columns")))
        {
            Self::validate_primary_key_vector_index(fields, primary_keys, options)?;
            Self::validate_primary_key_full_text_index(fields, primary_keys, options)?;
        }
        Ok(())
    }

    /// Reject an out-of-range or non-integer `bucket` option at create/alter time.
    ///
    /// `bucket()` parses the option with `unwrap_or(DEFAULT_BUCKET)`, so `bucket='0'`
    /// is taken verbatim (silently disabling read-side bucket pruning) and a
    /// non-integer such as `bucket='abc'` silently falls back to dynamic (-1) rather
    /// than the fixed bucketing the user asked for. Mirror Java `validateBucket`'s
    /// "number of buckets needs to be greater than 0" check: allow -1 (dynamic),
    /// -2 (postpone), and any value >= 1. (The Java `bucket=-1` + `bucket-key` arm is
    /// intentionally not ported here; it is enforced separately by bucket-key
    /// validation.)
    fn validate_bucket_count(options: &HashMap<String, String>) -> crate::Result<()> {
        let Some(raw) = options.get("bucket") else {
            return Ok(());
        };
        // Parse the raw value exactly as `CoreOptions::bucket()` does (no trim):
        // it uses `v.parse().ok().unwrap_or(-1)`, so a padded value like `" 4 "`
        // silently runs as dynamic (-1). Validating a trimmed copy would accept
        // `" 4 "` here yet persist a value the runtime reads as -1, so reject what
        // the runtime cannot parse.
        let bucket: i32 = raw.parse().map_err(|_| crate::Error::ConfigInvalid {
            message: format!("Option 'bucket' must be an integer, got: '{raw}'."),
        })?;
        if bucket < 1 && bucket != -1 && bucket != -2 {
            return Err(crate::Error::ConfigInvalid {
                message: format!(
                    "The number of buckets needs to be greater than 0, got: {bucket}."
                ),
            });
        }
        Ok(())
    }

    fn validate_row_tracking(
        primary_keys: &[String],
        options: &HashMap<String, String>,
    ) -> crate::Result<()> {
        let core_options = CoreOptions::new(options);
        if core_options.row_tracking_enabled() {
            if !primary_keys.is_empty() {
                return Err(crate::Error::ConfigInvalid {
                    message: "Cannot define primary-key for row tracking table.".to_string(),
                });
            }
            if core_options.bucket() != -1 {
                return Err(crate::Error::ConfigInvalid {
                    message:
                        "Cannot define bucket for row tracking table, it only support bucket = -1"
                            .to_string(),
                });
            }
        }
        if core_options.data_evolution_enabled() {
            if !core_options.row_tracking_enabled() {
                return Err(crate::Error::ConfigInvalid {
                    message: "Data evolution config must enabled with row-tracking.enabled"
                        .to_string(),
                });
            }
            if core_options.clustering_incremental_enabled() {
                return Err(crate::Error::ConfigInvalid {
                    message: "Data evolution config must disabled with clustering.incremental"
                        .to_string(),
                });
            }
        }
        Ok(())
    }

    /// Normalize primary keys: optionally take from table options (`primary-key`), remove from options.
    /// Corresponds to Java `normalizePrimaryKeys`.
    fn normalize_primary_keys(
        primary_keys: &[String],
        options: &mut HashMap<String, String>,
    ) -> crate::Result<Vec<String>> {
        if let Some(pk) = options.remove(PRIMARY_KEY_OPTION) {
            if !primary_keys.is_empty() {
                return Err(crate::Error::ConfigInvalid {
                    message: "Cannot define primary key on DDL and table options at the same time."
                        .to_string(),
                });
            }
            return Ok(pk
                .split(',')
                .map(java_trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect());
        }
        Ok(primary_keys.to_vec())
    }

    /// Normalize partition keys: optionally take from table options (`partition`), remove from options.
    /// Corresponds to Java `normalizePartitionKeys`.
    fn normalize_partition_keys(
        partition_keys: &[String],
        options: &mut HashMap<String, String>,
    ) -> crate::Result<Vec<String>> {
        if let Some(part) = options.remove(PARTITION_OPTION) {
            if !partition_keys.is_empty() {
                return Err(crate::Error::ConfigInvalid {
                    message: "Cannot define partition on DDL and table options at the same time."
                        .to_string(),
                });
            }
            return Ok(part
                .split(',')
                .map(java_trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect());
        }
        Ok(partition_keys.to_vec())
    }

    /// Java Schema checks the top-level column list before validating individual ROWs.
    fn validate_column_names_and_keys(
        fields: &[DataField],
        partition_keys: &[String],
        primary_keys: &[String],
    ) -> crate::Result<()> {
        let field_names: Vec<String> = fields.iter().map(|f| f.name().to_string()).collect();
        Self::validate_no_duplicate_fields(&field_names)?;
        Self::validate_partition_keys(&field_names, partition_keys)?;
        Self::validate_primary_keys(&field_names, primary_keys)
    }

    /// Apply Java Schema's field and key normalization to both CREATE and ALTER.
    fn normalize_fields(
        fields: &mut [DataField],
        partition_keys: &[String],
        primary_keys: &[String],
        options: &mut HashMap<String, String>,
    ) -> crate::Result<()> {
        Self::validate_column_names_and_keys(fields, partition_keys, primary_keys)?;
        Self::validate_primary_keys_not_partition_only(partition_keys, primary_keys)?;

        if let Some(value) = options.get_mut("vector-field") {
            // CoreOptions.resolveVectorFields prefers an exact column name over trimming.
            let find = |name: &str| fields.iter().find(|f| f.name() == name);
            let mut names = Vec::new();
            for entry in java_trim(value).split(',') {
                match find(entry).or_else(|| find(java_trim(entry))) {
                    Some(f) if matches!(f.data_type(), DataType::Vector(_)) => names.push(f.name()),
                    None if java_trim(entry).is_empty() => continue,
                    _ => {
                        return Err(crate::Error::ConfigInvalid {
                            message: format!("Invalid VECTOR column '{entry}' in 'vector-field'."),
                        })
                    }
                }
            }
            let normalized = names.join(",");
            // Trimming the whole list again must not change its first or last name.
            if java_trim(&normalized) == normalized {
                *value = normalized;
            }
        }

        if primary_keys.is_empty() {
            return Ok(());
        }
        let nullable = CoreOptions::new(options).primary_key_nullable();
        let primary_keys: HashSet<&str> = primary_keys.iter().map(String::as_str).collect();
        for field in fields {
            if primary_keys.contains(field.name()) && field.typ.is_nullable() != nullable {
                field.typ = field.typ.copy_with_nullable(nullable)?;
            }
        }
        Ok(())
    }

    /// Table columns must not contain duplicate field names.
    fn validate_no_duplicate_fields(field_names: &[String]) -> crate::Result<()> {
        let duplicates = Self::duplicate_fields(field_names);
        if duplicates.is_empty() {
            Ok(())
        } else {
            Err(crate::Error::ConfigInvalid {
                message: format!(
                    "Table column {field_names:?} must not contain duplicate fields. Found: {duplicates:?}"
                ),
            })
        }
    }

    fn normalize_column_directives(
        fields: &mut [DataField],
        options: &mut HashMap<String, String>,
    ) -> crate::Result<()> {
        for field in fields.iter_mut() {
            if let Some((vector, description)) =
                vector_directive(field.name(), field.data_type(), field.description())?
            {
                append_csv_option(options, "vector-field", field.name());
                *field = field
                    .clone()
                    .with_data_type(vector)
                    .with_description(description);
                continue;
            }
            let Some(directive) = parse_blob_comment_directive(field.description())? else {
                continue;
            };
            append_csv_option(options, directive.option_key, field.name());
            *field = field.clone().with_description(directive.comment);
        }
        // Only CREATE may promote existing binary declarations to BLOB.
        let blob_fields = CoreOptions::new(options).blob_fields();
        for field in fields {
            if blob_fields.contains(field.name()) {
                field.typ = normalize_blob_field_type(field.name(), field.data_type().clone())?;
            }
        }
        Ok(())
    }

    /// Partition key constraint must not contain duplicates; all partition keys must be in table columns.
    fn validate_partition_keys(
        field_names: &[String],
        partition_keys: &[String],
    ) -> crate::Result<()> {
        let all_names: HashSet<&str> = field_names.iter().map(String::as_str).collect();
        let duplicates = Self::duplicate_fields(partition_keys);
        if !duplicates.is_empty() {
            return Err(crate::Error::ConfigInvalid {
                message: format!(
                    "Partition key constraint {partition_keys:?} must not contain duplicate columns. Found: {duplicates:?}"
                ),
            });
        }
        if !partition_keys
            .iter()
            .all(|k| all_names.contains(k.as_str()))
        {
            return Err(crate::Error::ConfigInvalid {
                message: format!(
                    "Table column {field_names:?} should include all partition fields {partition_keys:?}"
                ),
            });
        }
        Ok(())
    }

    /// Primary key constraint must not contain duplicates; all primary keys must be in table columns.
    fn validate_primary_keys(field_names: &[String], primary_keys: &[String]) -> crate::Result<()> {
        if primary_keys.is_empty() {
            return Ok(());
        }
        let all_names: HashSet<&str> = field_names.iter().map(String::as_str).collect();
        let duplicates = Self::duplicate_fields(primary_keys);
        if !duplicates.is_empty() {
            return Err(crate::Error::ConfigInvalid {
                message: format!(
                    "Primary key constraint {primary_keys:?} must not contain duplicate columns. Found: {duplicates:?}"
                ),
            });
        }
        if !primary_keys.iter().all(|k| all_names.contains(k.as_str())) {
            return Err(crate::Error::ConfigInvalid {
                message: format!(
                    "Table column {field_names:?} should include all primary key constraint {primary_keys:?}"
                ),
            });
        }
        Ok(())
    }

    fn validate_primary_keys_not_partition_only(
        partition_keys: &[String],
        primary_keys: &[String],
    ) -> crate::Result<()> {
        if primary_keys.is_empty() || partition_keys.is_empty() {
            return Ok(());
        }

        let partition_set: HashSet<&str> = partition_keys.iter().map(String::as_str).collect();
        if primary_keys
            .iter()
            .all(|pk| partition_set.contains(pk.as_str()))
        {
            return Err(crate::Error::ConfigInvalid {
                message: format!(
                    "Primary key constraint {primary_keys:?} should not be same with partition fields {partition_keys:?}, this will result in only one record in a partition"
                ),
            });
        }

        Ok(())
    }

    /// Reject types that cannot serve as a key. Primary and partition keys mirror
    /// Java `SchemaValidation.validateOnlyContainPrimitiveType`, which forbids
    /// nested/complex types (`MAP`, `ARRAY`, `ROW`, `MULTISET`, `VECTOR`,
    /// `VARIANT`): they have no key ordering, and a partition value is encoded
    /// into a directory path. A bucket key only hashes a `BinaryRow`, so it allows
    /// the one extra type that encodes into that row without ordering — `VARIANT`
    /// — mirroring Java's narrower nested-type bucket check (`ARRAY`/`MULTISET`/
    /// `MAP`/`ROW`). `VECTOR` stays rejected everywhere.
    fn validate_key_field_types(
        fields: &[DataField],
        partition_keys: &[String],
        primary_keys: &[String],
        options: &HashMap<String, String>,
    ) -> crate::Result<()> {
        let reject = |key_kind: &str, name: &str, for_bucket: bool| -> crate::Result<()> {
            let Some(field) = fields.iter().find(|f| f.name() == name) else {
                return Ok(());
            };
            let unsupported = match field.data_type() {
                DataType::Geometry(_) => Some("GEOMETRY"),
                DataType::Geography(_) => Some("GEOGRAPHY"),
                DataType::Map(_) => Some("MAP"),
                DataType::Array(_) => Some("ARRAY"),
                DataType::Multiset(_) => Some("MULTISET"),
                DataType::Row(_) => Some("ROW"),
                DataType::Vector(_) => Some("VECTOR"),
                // VARIANT is the one non-primitive allowed as a bucket key: it
                // encodes into the hashed BinaryRow and needs no ordering, so
                // only primary/partition keys reject it (Java's bucket check
                // lists ARRAY/MULTISET/MAP/ROW, not VARIANT; VECTOR stays rejected
                // everywhere).
                DataType::Variant(_) if !for_bucket => Some("VARIANT"),
                _ => None,
            };
            if let Some(type_name) = unsupported {
                return Err(crate::Error::ConfigInvalid {
                    message: format!(
                        "The {type_name} type of {key_kind} field '{name}' is unsupported."
                    ),
                });
            }
            Ok(())
        };

        for pk in primary_keys {
            reject("primary key", pk, false)?;
        }
        for partition_key in partition_keys {
            reject("partition key", partition_key, false)?;
        }
        if let Some(bucket_keys) = CoreOptions::new(options).bucket_key() {
            for bk in &bucket_keys {
                reject("bucket key", bk, true)?;
            }
        }
        Ok(())
    }

    fn validate_decimal_formats(
        fields: &[DataField],
        options: &HashMap<String, String>,
    ) -> crate::Result<()> {
        use super::map_shredding::{contains, validate_file_options};

        // Only the fields in the normal data file are subject to its format.
        let has_wide_decimal = fields.iter().any(|field| {
            let ty = field.data_type();
            !ty.is_blob_file_field()
                && contains(ty, |t| matches!(t, DataType::Decimal(d) if d.is_wide()))
        });
        if !has_wide_decimal {
            return Ok(());
        }
        validate_file_options(options, "file.format", |key, value| {
            if value.trim().eq_ignore_ascii_case("orc") {
                return Err(crate::Error::ConfigInvalid {
                    message: format!("ORC does not support DECIMAL precision above 38 in {key}."),
                });
            }
            Ok(())
        })
    }

    fn validate_blob_fields(
        fields: &[DataField],
        partition_keys: &[String],
        primary_keys: &[String],
        options: &HashMap<String, String>,
    ) -> crate::Result<()> {
        let core_options = CoreOptions::new(options);
        for field in fields {
            if !Self::is_top_level_blob_file_type(field.data_type())
                && Self::contains_blob_type(field.data_type())
            {
                return Err(crate::Error::ConfigInvalid {
                    message: format!(
                        "Field '{}' has unsupported nested BLOB type {:?}. BLOB is only supported as a top-level BLOB, ARRAY<BLOB>, or MAP<X, BLOB> field.",
                        field.name(),
                        field.data_type()
                    ),
                });
            }
        }

        // Java CoreOptions.blobField includes video fields. Inline declarations
        // are validated separately so their errors name the declaring option.
        let blob_field_names = Self::top_level_blob_field_names(fields);
        let video_fields = core_options.video_frame_fields();
        for name in core_options.explicit_blob_fields().union(&video_fields) {
            if !blob_field_names.contains(&name.as_str()) {
                return Err(crate::Error::ConfigInvalid {
                    message: format!(
                        "Field '{name}' in '{BLOB_FIELD_OPTION}' must be a BLOB, ARRAY<BLOB> or MAP<X, BLOB> field in table schema."
                    ),
                });
            }
        }

        let is_scalar_blob = |name: &str| {
            fields
                .iter()
                .any(|field| field.name() == name && field.data_type().is_blob_type())
        };
        let blob_descriptor_fields = core_options.blob_descriptor_fields();
        let blob_view_fields = core_options.blob_view_fields();
        let inline_fields = [
            (BLOB_DESCRIPTOR_FIELD_OPTION, &blob_descriptor_fields),
            (BLOB_VIEW_FIELD_OPTION, &blob_view_fields),
        ];
        for (option_name, names) in inline_fields {
            for name in names {
                if !is_scalar_blob(name) {
                    return Err(crate::Error::ConfigInvalid {
                        message: format!(
                            "Field '{name}' in '{option_name}' must be a BLOB field in table schema. ARRAY<BLOB> and MAP<X, BLOB> are only supported by '{BLOB_FIELD_OPTION}'."
                        ),
                    });
                }
                if option_name == BLOB_VIEW_FIELD_OPTION && blob_descriptor_fields.contains(name) {
                    return Err(crate::Error::ConfigInvalid {
                        message: format!(
                            "Field '{name}' in '{BLOB_VIEW_FIELD_OPTION}' can not also be in '{BLOB_DESCRIPTOR_FIELD_OPTION}'."
                        ),
                    });
                }
            }
        }

        for name in &video_fields {
            if !is_scalar_blob(name) {
                return Err(crate::Error::ConfigInvalid {
                    message: format!(
                        "Field '{name}' in '{VIDEO_FRAME_FIELD_OPTION}' must be a scalar BLOB field in table schema."
                    ),
                });
            }
            for (option, names) in inline_fields {
                if names.contains(name) {
                    return Err(crate::Error::ConfigInvalid {
                        message: format!(
                            "Field '{name}' in '{VIDEO_FRAME_FIELD_OPTION}' can not also be in '{option}'."
                        ),
                    });
                }
            }
        }
        if !video_fields.is_empty() && !primary_keys.is_empty() {
            return Err(crate::Error::ConfigInvalid {
                message: format!("'{VIDEO_FRAME_FIELD_OPTION}' only supports append-only tables."),
            });
        }

        if blob_field_names.is_empty() {
            return Ok(());
        }

        if primary_keys.is_empty() && !core_options.data_evolution_enabled() {
            return Err(crate::Error::ConfigInvalid {
                message: "Data evolution config must enabled for table with BLOB, ARRAY<BLOB> or MAP<X, BLOB> type column.".to_string(),
            });
        }

        if fields.len() == blob_field_names.len() {
            return Err(crate::Error::ConfigInvalid {
                message: "Table with BLOB type column must have other normal columns.".to_string(),
            });
        }

        let partition_key_set: HashSet<&str> = partition_keys.iter().map(String::as_str).collect();
        if blob_field_names
            .iter()
            .any(|name| partition_key_set.contains(name))
        {
            return Err(crate::Error::ConfigInvalid {
                message: "The BLOB type column can not be part of partition keys.".to_string(),
            });
        }

        Ok(())
    }

    pub(crate) fn validate_primary_key_blob_configuration(
        fields: &[DataField],
        primary_keys: &[String],
        options: &HashMap<String, String>,
    ) -> crate::Result<()> {
        if primary_keys.is_empty() {
            return Ok(());
        }
        let core = CoreOptions::new(options);
        let inline = core.blob_inline_fields();
        let managed = fields
            .iter()
            .filter(|field| {
                Self::is_top_level_blob_file_type(field.data_type())
                    && !inline.contains(field.name())
            })
            .map(|field| field.name())
            .collect::<Vec<_>>();
        if managed.is_empty() {
            return Ok(());
        }
        if !matches!(
            core.merge_engine()?,
            MergeEngine::Deduplicate | MergeEngine::PartialUpdate | MergeEngine::FirstRow
        ) {
            return Err(crate::Error::ConfigInvalid {
                message: "Primary-key managed BLOB tables only support deduplicate, partial-update or first-row merge engine.".to_string(),
            });
        }
        if core.try_changelog_producer()? != ChangelogProducer::None {
            return Err(crate::Error::ConfigInvalid {
                message: "Primary-key managed BLOB tables only support changelog-producer 'none'."
                    .to_string(),
            });
        }
        if options.contains_key("data-file.external-paths") {
            return Err(crate::Error::ConfigInvalid {
                message:
                    "Primary-key managed BLOB tables do not support 'data-file.external-paths'."
                        .to_string(),
            });
        }
        if core.pk_clustering_override() {
            return Err(crate::Error::ConfigInvalid {
                message: "Primary-key managed BLOB tables do not support 'pk-clustering-override'."
                    .to_string(),
            });
        }
        for (name, keys) in [
            ("primary keys", primary_keys.to_vec()),
            ("bucket keys", core.bucket_key().unwrap_or_default()),
            (
                "sequence fields",
                core.sequence_fields()
                    .iter()
                    .map(|s| s.to_string())
                    .collect(),
            ),
        ] {
            if let Some(field) = managed
                .iter()
                .find(|field| keys.iter().any(|key| key == **field))
            {
                return Err(crate::Error::ConfigInvalid {
                    message: format!("Managed BLOB field '{field}' cannot be used as {name}."),
                });
            }
        }
        Ok(())
    }

    fn validate_vector_store_fields(
        fields: &[DataField],
        partition_keys: &[String],
        options: &HashMap<String, String>,
    ) -> crate::Result<()> {
        let vector_field_names = Self::top_level_vector_field_names(fields);
        let core_options = CoreOptions::new(options);
        if vector_field_names.is_empty() || core_options.vector_file_format().is_none() {
            return Ok(());
        }

        if !core_options.data_evolution_enabled() {
            return Err(crate::Error::ConfigInvalid {
                message:
                    "Data evolution config must enabled for table with dedicated VECTOR storage."
                        .to_string(),
            });
        }
        if !core_options.row_tracking_enabled() {
            return Err(crate::Error::ConfigInvalid {
                message:
                    "Row tracking config must enabled for table with dedicated VECTOR storage."
                        .to_string(),
            });
        }

        if fields.len() == vector_field_names.len() {
            return Err(crate::Error::ConfigInvalid {
                message: "Table with dedicated VECTOR storage must have other normal columns."
                    .to_string(),
            });
        }

        let partition_key_set: HashSet<&str> = partition_keys.iter().map(String::as_str).collect();
        if vector_field_names
            .iter()
            .any(|name| partition_key_set.contains(name))
        {
            return Err(crate::Error::ConfigInvalid {
                message: "The VECTOR type column can not be part of partition keys.".to_string(),
            });
        }

        Ok(())
    }

    pub(crate) fn validate_merge_engine(options: &HashMap<String, String>) -> crate::Result<()> {
        let core_options = CoreOptions::new(options);
        let table_type = core_options.table_type()?;
        // Only the Paimon file-store writer parses the merge engine.
        if table_type == TableType::FormatTable || table_type.requires_table_engine() {
            return Ok(());
        }

        core_options
            .merge_engine()
            .map(|_| ())
            .map_err(Self::options_error_to_config_invalid)
    }

    fn validate_first_row_changelog_producer(
        options: &HashMap<String, String>,
    ) -> crate::Result<()> {
        if !options
            .get(MERGE_ENGINE_OPTION)
            .is_some_and(|value| value.eq_ignore_ascii_case("first-row"))
        {
            return Ok(());
        }

        let changelog_producer = CoreOptions::new(options)
            .try_changelog_producer()
            .map_err(Self::options_error_to_config_invalid)?;
        if first_row_supports_changelog_producer(changelog_producer) {
            return Ok(());
        }

        Err(crate::Error::ConfigInvalid {
            message: format!(
                "merge-engine=first-row only supports changelog-producer=none or lookup, but found changelog-producer={}",
                changelog_producer.as_str()
            ),
        })
    }

    /// Reject a non-`none` `changelog-producer` on a table without primary keys,
    /// mirroring Java `SchemaValidation#validateTableSchema`.
    ///
    /// An append table has no merge step, so no changelog can be produced: the
    /// option is persisted into the schema and then silently ignored by the
    /// write path, which decides `input_changelog` from the producer alone and
    /// never reaches a compaction that could emit changelog files.
    fn validate_changelog_producer_requires_primary_keys(
        options: &HashMap<String, String>,
        primary_keys: &[String],
    ) -> crate::Result<()> {
        if !primary_keys.is_empty() {
            return Ok(());
        }

        let changelog_producer = CoreOptions::new(options)
            .try_changelog_producer()
            .map_err(Self::options_error_to_config_invalid)?;
        if changelog_producer == ChangelogProducer::None {
            return Ok(());
        }

        Err(crate::Error::ConfigInvalid {
            message: format!(
                "Can not set {CHANGELOG_PRODUCER_OPTION} on table without primary keys, \
                 please define primary keys."
            ),
        })
    }

    /// Reject `table-read.sequence-number.enabled` on a table without primary keys,
    /// mirroring Java `SchemaValidation#validateChangelogReadSequenceNumber`.
    ///
    /// The sequence number is part of the merge key, so an append table has no such
    /// column. Enabling the option there is accepted today and the read path then
    /// projects a field id that no data file carries, so the column comes back
    /// entirely NULL instead of raising.
    fn validate_read_sequence_number_requires_primary_keys(
        options: &HashMap<String, String>,
        primary_keys: &[String],
    ) -> crate::Result<()> {
        if !primary_keys.is_empty()
            || !CoreOptions::new(options).table_read_sequence_number_enabled()
        {
            return Ok(());
        }

        Err(crate::Error::ConfigInvalid {
            message: format!(
                "Cannot enable '{TABLE_READ_SEQUENCE_NUMBER_ENABLED_OPTION}' for \
                 non-primary-key table. Sequence number is only available for \
                 primary key tables."
            ),
        })
    }

    fn validate_deletion_vectors(options: &HashMap<String, String>) -> crate::Result<()> {
        let core = CoreOptions::new(options);
        if !core.deletion_vectors_enabled() {
            return Ok(());
        }

        let changelog_producer = core
            .try_changelog_producer()
            .map_err(Self::options_error_to_config_invalid)?;
        if !matches!(
            changelog_producer,
            ChangelogProducer::None | ChangelogProducer::Input | ChangelogProducer::Lookup
        ) {
            return Err(crate::Error::ConfigInvalid {
                message: "Deletion vectors mode is only supported for NONE/INPUT/LOOKUP changelog producer now.".to_string(),
            });
        }

        let merge_engine = core
            .merge_engine()
            .map_err(Self::options_error_to_config_invalid)?;
        if merge_engine == MergeEngine::FirstRow && !core.pk_clustering_override() {
            return Err(crate::Error::ConfigInvalid {
                message: "First row merge engine does not need deletion vectors because there is no deletion of old data in this merge engine.".to_string(),
            });
        }
        Ok(())
    }

    fn validate_pk_clustering_override(
        options: &HashMap<String, String>,
        fields: &[DataField],
        primary_keys: &[String],
    ) -> crate::Result<()> {
        let core = CoreOptions::new(options);
        core.validate_clustering_flags(!primary_keys.is_empty())?;
        if !core.pk_clustering_override() {
            return Ok(());
        }
        let columns = core.clustering_columns();
        let geospatial: Vec<_> = fields
            .iter()
            .filter(|f| columns.contains(&f.name()) && f.data_type().contains_geospatial())
            .map(DataField::name)
            .collect();
        if !geospatial.is_empty() {
            return Err(crate::Error::ConfigInvalid {
                message: format!(
                    "Geometry and geography columns cannot be clustering columns: [{}].",
                    geospatial.join(", ")
                ),
            });
        }
        if columns.is_empty() {
            return Err(crate::Error::ConfigInvalid {
                message:
                    "Cannot support 'pk-clustering-override' mode without 'clustering.columns'."
                        .into(),
            });
        }
        let engine = core
            .merge_engine()
            .map_err(Self::options_error_to_config_invalid)?;
        let producer = core
            .try_changelog_producer()
            .map_err(Self::options_error_to_config_invalid)?;
        let unsupported = if !core.deletion_vectors_enabled() && engine != MergeEngine::FirstRow {
            "deletion-vectors disabled".into()
        } else if options.contains_key("record-level.expire-time") {
            "record level expire time enabled".into()
        } else if !matches!(engine, MergeEngine::Deduplicate | MergeEngine::FirstRow) {
            format!("merge engine: {engine:?}")
        } else if !core.sequence_fields().is_empty() {
            format!("sequence field: {:?}", core.sequence_fields())
        } else if !matches!(producer, ChangelogProducer::None | ChangelogProducer::Input) {
            format!("changelog producer: {producer:?}")
        } else {
            return Ok(());
        };
        Err(crate::Error::Unsupported {
            message: format!("Cannot support {unsupported} in 'pk-clustering-override' mode."),
        })
    }

    fn validate_rowkind_field(
        options: &HashMap<String, String>,
        fields: &[DataField],
    ) -> crate::Result<()> {
        let core = CoreOptions::new(options);
        let Some(field_name) = core.rowkind_field() else {
            return Ok(());
        };
        core.try_changelog_producer()
            .map_err(Self::options_error_to_config_invalid)?;

        let Some(field) = fields.iter().find(|f| f.name() == field_name) else {
            return Err(crate::Error::ConfigInvalid {
                message: format!("Rowkind field '{field_name}' can not be found in table schema."),
            });
        };

        if !matches!(field.data_type(), DataType::Char(_) | DataType::VarChar(_)) {
            return Err(crate::Error::ConfigInvalid {
                message: format!(
                    "rowkind.field '{field_name}' must be CHARACTER_STRING (CHAR or VARCHAR) type"
                ),
            });
        }

        Ok(())
    }

    /// Validate the explicit `bucket-key` option against the schema, mirroring
    /// Java `TableSchema#originalBucketKeys`. A bucket key that is missing,
    /// partitioned, or outside the primary key otherwise resolves to no field
    /// index in `TableWrite`, which silently degrades to a constant bucket 0
    /// assigner instead of hashing.
    fn validate_bucket_keys(
        options: &HashMap<String, String>,
        fields: &[DataField],
        partition_keys: &[String],
        primary_keys: &[String],
    ) -> crate::Result<()> {
        let core = CoreOptions::new(options);
        let bucket_keys = core.bucket_key();
        if matches!(
            core.bucket_function_type(),
            Ok(super::BucketFunctionType::Hive)
        ) {
            let keys = bucket_keys.as_deref().unwrap_or(primary_keys);
            if fields.iter().any(|field| {
                matches!(field.data_type(), DataType::Decimal(d) if d.is_wide())
                    && (keys.is_empty() || keys.iter().any(|key| key == field.name()))
                    && !partition_keys.iter().any(|key| key == field.name())
            }) {
                return Err(crate::Error::ConfigInvalid {
                    message: "Hive bucket keys cannot use DECIMAL precision above 38".into(),
                });
            }
        }
        let Some(bucket_keys) = bucket_keys else {
            return Ok(());
        };

        let mut seen: HashSet<&str> = HashSet::new();
        for key in &bucket_keys {
            if fields.iter().all(|f| f.name() != key) {
                return Err(crate::Error::ConfigInvalid {
                    message: format!(
                        "Field names should contain all bucket keys, but bucket key '{key}' \
                         can not be found in table schema."
                    ),
                });
            }
            if !seen.insert(key.as_str()) {
                return Err(crate::Error::ConfigInvalid {
                    message: format!("Bucket key '{key}' is defined repeatedly."),
                });
            }
            if partition_keys.contains(key) {
                return Err(crate::Error::ConfigInvalid {
                    message: format!(
                        "Bucket keys should not be in partition keys, but bucket key '{key}' \
                         is a partition field."
                    ),
                });
            }
            if !primary_keys.is_empty() && !primary_keys.contains(key) {
                return Err(crate::Error::ConfigInvalid {
                    message: format!(
                        "Primary keys {primary_keys:?} should contain all bucket keys, but \
                         bucket key '{key}' is not a primary key field."
                    ),
                });
            }
        }

        Ok(())
    }

    fn options_error_to_config_invalid(error: crate::Error) -> crate::Error {
        match error {
            crate::Error::Unsupported { message } => crate::Error::ConfigInvalid { message },
            other => crate::Error::ConfigInvalid {
                message: other.to_string(),
            },
        }
    }

    fn validate_read_batch_size(options: &HashMap<String, String>) -> crate::Result<()> {
        CoreOptions::new(options)
            .read_batch_size()
            .map(|_| ())
            .map_err(Self::options_error_to_config_invalid)
    }

    /// Validate the `sequence.field` option against the schema, mirroring four
    /// of the five checks in Java `SchemaValidation#validateSequenceField`:
    /// * every listed field must exist in the table schema — otherwise the
    ///   write path silently falls back to the auto-increment sequence
    ///   (`TableWrite` resolves sequence fields with a lenient lookup) and
    ///   merge results would ignore the user's ordering intent;
    /// * a field must not be listed more than once;
    /// * `merge-engine=first-row` does not support user-defined sequence
    ///   fields;
    /// * cross-partition update tables (primary key constraint not including
    ///   all partition fields) do not support user-defined sequence fields,
    ///   because partition migration retracts old rows with generated DELETEs
    ///   whose ordering a user-provided sequence value could break.
    ///
    /// The fifth check — Java's `options.fieldAggFunc(field) == null` — is
    /// [`validate_no_aggregation_on_sequence_field`], which is keyed only on the
    /// option map so it applies to every merge engine.
    fn validate_sequence_field(
        options: &HashMap<String, String>,
        fields: &[DataField],
        partition_keys: &[String],
        primary_keys: &[String],
    ) -> crate::Result<()> {
        let core = CoreOptions::new(options);
        let sequence_fields = core.sequence_fields();
        if sequence_fields.is_empty() {
            return Ok(());
        }

        let mut seen: HashSet<&str> = HashSet::new();
        for name in &sequence_fields {
            let Some(field) = fields.iter().find(|f| f.name() == *name) else {
                return Err(crate::Error::ConfigInvalid {
                    message: format!("Sequence field '{name}' can not be found in table schema."),
                });
            };
            if field.data_type().is_geospatial() {
                return Err(crate::Error::ConfigInvalid {
                    message: format!("Geospatial column '{name}' cannot be a sequence field."),
                });
            }
            if !seen.insert(name) {
                return Err(crate::Error::ConfigInvalid {
                    message: format!("Sequence field '{name}' is defined repeatedly."),
                });
            }
        }

        let merge_engine = core
            .merge_engine()
            .map_err(Self::options_error_to_config_invalid)?;
        if merge_engine == MergeEngine::FirstRow {
            return Err(crate::Error::ConfigInvalid {
                message: "Do not support use sequence field on FIRST_ROW merge engine.".to_string(),
            });
        }

        let cross_partition_update = !primary_keys.is_empty()
            && !partition_keys.is_empty()
            && partition_keys.iter().any(|pt| !primary_keys.contains(pt));
        if cross_partition_update {
            return Err(crate::Error::ConfigInvalid {
                message: format!(
                    "You can not use sequence.field in cross partition update case \
                     (Primary key constraint '{primary_keys:?}' not include all partition fields '{partition_keys:?}')."
                ),
            });
        }

        Ok(())
    }

    /// Mirror Java `SchemaValidation#validateSnapshotSequenceOrdering`.
    ///
    /// Snapshot ordering stamps primary-key APPEND files at commit. A
    /// user-defined `sequence.field` already overrides `_SEQUENCE_NUMBER` and
    /// must not be mixed with it; the stamped values only remain well-defined
    /// when automatic compaction/global-index work is skipped via
    /// `write-only=true`. Dynamic option copies (`Table::copy_with_options`)
    /// bypass schema validation, so compaction can still override `write-only`
    /// at runtime.
    fn validate_snapshot_sequence_ordering(
        options: &HashMap<String, String>,
        primary_keys: &[String],
    ) -> crate::Result<()> {
        let core = CoreOptions::new(options);
        if !core.snapshot_sequence_ordering()? {
            return Ok(());
        }
        if primary_keys.is_empty() {
            return Err(crate::Error::ConfigInvalid {
                message: "Option 'sequence.snapshot-ordering' requires a table with primary keys."
                    .to_string(),
            });
        }
        if !core.sequence_fields().is_empty() {
            return Err(crate::Error::ConfigInvalid {
                message: "Option 'sequence.snapshot-ordering' cannot be used together with 'sequence.field'."
                    .to_string(),
            });
        }
        if !core.write_only()? {
            return Err(crate::Error::ConfigInvalid {
                message: "Option 'sequence.snapshot-ordering' requires 'write-only' = true."
                    .to_string(),
            });
        }
        Ok(())
    }

    fn validate_primary_key_vector_index(
        fields: &[DataField],
        primary_keys: &[String],
        options: &HashMap<String, String>,
    ) -> crate::Result<()> {
        let core = CoreOptions::new(options);
        if !core.vector_index_enabled() {
            return Ok(());
        }

        let column = core.single_vector_index_column()?;
        if column.is_empty() {
            return Err(crate::Error::ConfigInvalid {
                message: "pk-vector.index.columns must name a non-empty column".to_string(),
            });
        }
        let declared = core.global_index_types().iter().any(|kind| {
            !matches!(
                kind.as_str(),
                "vector" | "btree" | "bitmap" | "multivalue" | "fm" | "rtree" | "full-text"
            ) && core.global_index_columns(kind).contains(&column)
        });
        let legacy_type = options
            .get(&format!("fields.{column}.global-index.vector.index-type"))
            .is_some_and(|kind| !kind.trim().is_empty())
            || (options
                .get("pk-vector.index.columns")
                .is_some_and(|columns| columns.split(',').any(|c| c.trim() == column))
                && options
                    .get(&format!("fields.{column}.pk-vector.index.type"))
                    .is_some_and(|kind| !kind.trim().is_empty()));
        if !declared && !legacy_type {
            return Err(crate::Error::ConfigInvalid {
                message: "Vector index implementation is not configured".into(),
            });
        }
        Self::validate_primary_key_index_prerequisites("vector", primary_keys, &core)?;

        let field = fields
            .iter()
            .find(|field| field.name() == column)
            .ok_or_else(|| crate::Error::ConfigInvalid {
                message: format!(
                    "pk-vector.index.columns entry '{column}' must reference an existing column."
                ),
            })?;
        let supported_type = match field.data_type() {
            DataType::Vector(vector) => matches!(vector.element_type(), DataType::Float(_)),
            DataType::Array(array) => matches!(array.element_type(), DataType::Float(_)),
            _ => false,
        };
        if !supported_type {
            return Err(crate::Error::ConfigInvalid {
                message: format!(
                    "pk-vector.index.columns entry '{column}' must reference an ARRAY<FLOAT> or VECTOR<FLOAT> column."
                ),
            });
        }

        let metric = options
            .get(&format!("fields.{column}.pk-vector.distance.metric"))
            .map(String::as_str)
            .unwrap_or("inner_product");
        crate::vindex::pkvector::metric::VectorSearchMetric::parse(metric)
            .map(|_| ())
            .map_err(Self::options_error_to_config_invalid)
    }

    fn validate_primary_key_full_text_index(
        fields: &[DataField],
        primary_keys: &[String],
        options: &HashMap<String, String>,
    ) -> crate::Result<()> {
        let core = CoreOptions::new(options);
        if !core.full_text_index_enabled() {
            return Ok(());
        }

        let columns = core.full_text_index_columns();
        if columns.len() != 1 {
            return Err(crate::Error::ConfigInvalid {
                message: format!(
                    "pk-full-text.index.columns must name exactly one column, got {}",
                    columns.len()
                ),
            });
        }
        let column = &columns[0];
        if column.is_empty() {
            return Err(crate::Error::ConfigInvalid {
                message: "pk-full-text.index.columns must name a non-empty column".to_string(),
            });
        }

        Self::validate_primary_key_index_prerequisites("full-text", primary_keys, &core)?;
        if core.vector_index_enabled() && core.single_vector_index_column()? == *column {
            return Err(crate::Error::ConfigInvalid {
                message: format!(
                    "Primary-key vector and full-text indexes cannot reference the same column: '{column}'."
                ),
            });
        }

        let field = fields
            .iter()
            .find(|field| field.name() == column)
            .ok_or_else(|| crate::Error::ConfigInvalid {
                message: format!(
                    "pk-full-text.index.columns entry '{column}' must reference an existing column."
                ),
            })?;
        if !matches!(field.data_type(), DataType::Char(_) | DataType::VarChar(_)) {
            return Err(crate::Error::ConfigInvalid {
                message: format!(
                    "pk-full-text.index.columns entry '{column}' must reference a CHAR or VARCHAR column."
                ),
            });
        }
        Ok(())
    }

    fn validate_primary_key_index_prerequisites(
        index_name: &str,
        primary_keys: &[String],
        core: &CoreOptions<'_>,
    ) -> crate::Result<()> {
        if primary_keys.is_empty() {
            return Err(crate::Error::ConfigInvalid {
                message: format!("Primary-key {index_name} index requires a primary-key table."),
            });
        }

        let merge_engine = core
            .merge_engine()
            .map_err(Self::options_error_to_config_invalid)?;
        if merge_engine != MergeEngine::FirstRow && !core.deletion_vectors_enabled() {
            return Err(crate::Error::ConfigInvalid {
                message: format!(
                    "Primary-key {index_name} index requires deletion-vectors.enabled = true."
                ),
            });
        }
        if core.deletion_vectors_enabled() && core.deletion_vectors_merge_on_read() {
            return Err(crate::Error::ConfigInvalid {
                message: format!(
                    "Primary-key {index_name} index requires deletion-vectors.merge-on-read = false."
                ),
            });
        }

        let bucket = core.bucket();
        if bucket <= 0 && bucket != POSTPONE_BUCKET {
            return Err(crate::Error::ConfigInvalid {
                message: format!(
                    "Primary-key {index_name} index requires fixed or postpone bucket mode (bucket > 0 or bucket = -2), but bucket is {bucket}."
                ),
            });
        }
        Ok(())
    }

    /// Returns top-level Blob field names for create-time Blob contract checks.
    fn top_level_blob_field_names(fields: &[DataField]) -> Vec<&str> {
        fields
            .iter()
            .filter(|field| Self::is_top_level_blob_file_type(field.data_type()))
            .map(|field| field.name())
            .collect()
    }

    fn is_top_level_blob_file_type(data_type: &DataType) -> bool {
        match data_type {
            DataType::Blob(_) => true,
            DataType::Array(array) => matches!(array.element_type(), DataType::Blob(_)),
            DataType::Map(map) => matches!(map.value_type(), DataType::Blob(_)),
            _ => false,
        }
    }

    fn contains_blob_type(data_type: &DataType) -> bool {
        match data_type {
            DataType::Blob(_) => true,
            DataType::Array(array) => Self::contains_blob_type(array.element_type()),
            DataType::Map(map) => {
                Self::contains_blob_type(map.key_type())
                    || Self::contains_blob_type(map.value_type())
            }
            DataType::Multiset(multiset) => Self::contains_blob_type(multiset.element_type()),
            DataType::Row(row) => row
                .fields()
                .iter()
                .any(|field| Self::contains_blob_type(field.data_type())),
            _ => false,
        }
    }

    /// Returns top-level Vector field names for dedicated vector-store checks.
    fn top_level_vector_field_names(fields: &[DataField]) -> Vec<&str> {
        fields
            .iter()
            .filter_map(|field| match field.data_type() {
                DataType::Vector(_) => Some(field.name()),
                _ => None,
            })
            .collect()
    }

    /// Returns the set of names that appear more than once.
    pub fn duplicate_fields(names: &[String]) -> HashSet<String> {
        let mut seen = HashMap::new();
        for n in names {
            *seen.entry(n.clone()).or_insert(0) += 1;
        }
        seen.into_iter()
            .filter(|(_, count)| *count > 1)
            .map(|(name, _)| name)
            .collect()
    }

    /// Row type with these fields (nullable = false for table row).
    pub fn row_type(&self) -> RowType {
        RowType::with_nullable(false, self.fields.clone())
    }

    pub fn fields(&self) -> &[DataField] {
        &self.fields
    }

    pub fn partition_keys(&self) -> &[String] {
        &self.partition_keys
    }

    pub fn primary_keys(&self) -> &[String] {
        &self.primary_keys
    }

    /// Primary keys with partition columns removed.
    ///
    /// Within a single partition the partition columns are constant, so they
    /// are redundant in the KV key. Java Paimon calls these "trimmed primary keys".
    pub fn trimmed_primary_keys(&self) -> Vec<String> {
        if self.partition_keys.is_empty() {
            return self.primary_keys.clone();
        }
        let partition_set: HashSet<&str> = self.partition_keys.iter().map(String::as_str).collect();
        self.primary_keys
            .iter()
            .filter(|pk| !partition_set.contains(pk.as_str()))
            .cloned()
            .collect()
    }

    pub fn options(&self) -> &HashMap<String, String> {
        &self.options
    }

    pub fn comment(&self) -> Option<&str> {
        self.comment.as_deref()
    }

    /// Create a new schema with the same keys/options/comment but different row type
    pub fn copy(&self, row_type: RowType) -> crate::Result<Self> {
        Self::new(
            row_type.fields().to_vec(),
            self.partition_keys.clone(),
            self.primary_keys.clone(),
            self.options.clone(),
            self.comment.clone(),
        )
    }

    /// Create a new builder for configuring a schema.
    pub fn builder() -> SchemaBuilder {
        SchemaBuilder::new()
    }
}

/// Builder for [`Schema`].
pub struct SchemaBuilder {
    columns: Vec<DataField>,
    partition_keys: Vec<String>,
    primary_keys: Vec<String>,
    options: HashMap<String, String>,
    comment: Option<String>,
    next_field_id: i32,
}

impl SchemaBuilder {
    pub fn new() -> Self {
        Self {
            columns: Vec::new(),
            partition_keys: Vec::new(),
            primary_keys: Vec::new(),
            options: HashMap::new(),
            comment: None,
            next_field_id: 0,
        }
    }

    /// Add a column (name, data type).
    pub fn column(self, column_name: impl Into<String>, data_type: DataType) -> Self {
        self.column_with_description(column_name, data_type, None)
    }

    /// Add a column with optional description.
    pub fn column_with_description(
        self,
        column_name: impl Into<String>,
        data_type: DataType,
        description: Option<String>,
    ) -> Self {
        self.field(DataField::new(0, column_name.into(), data_type).with_description(description))
    }

    /// Add a field with its metadata, assigning fresh IDs to it and its nested fields.
    /// A generation expression describes an existing column. Rust catalogs reject it on CREATE.
    pub fn field(mut self, mut field: DataField) -> Self {
        field.id = self.next_field_id;
        self.next_field_id += 1;
        field.typ = Self::assign_nested_field_ids(field.typ, &mut self.next_field_id);
        self.columns.push(field);
        self
    }

    /// Set partition keys.
    pub fn partition_keys(mut self, names: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.partition_keys = names.into_iter().map(Into::into).collect();
        self
    }

    /// Set primary key columns. Their nullability follows `primary-key.nullable`
    /// (false by default), regardless of the declared column nullability.
    pub fn primary_key(mut self, names: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.primary_keys = names.into_iter().map(Into::into).collect();
        self
    }

    /// Set table options (merged with existing).
    pub fn options(mut self, opts: impl IntoIterator<Item = (String, String)>) -> Self {
        self.options.extend(opts);
        self
    }

    /// Set a single option.
    pub fn option(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.options.insert(key.into(), value.into());
        self
    }

    /// Set table comment.
    pub fn comment(mut self, comment: Option<String>) -> Self {
        self.comment = comment;
        self
    }

    /// Build the schema (validates and normalizes).
    pub fn build(self) -> crate::Result<Schema> {
        Schema::new(
            self.columns,
            self.partition_keys,
            self.primary_keys,
            self.options,
            self.comment,
        )
    }

    /// Recursively assign field IDs to nested fields in complex types.
    fn assign_nested_field_ids(data_type: DataType, next_id: &mut i32) -> DataType {
        let nullable = data_type.is_nullable();
        match data_type {
            DataType::Row(row) => {
                let fields = row
                    .fields()
                    .iter()
                    .map(|f| {
                        let id = *next_id;
                        *next_id += 1;
                        let typ = Self::assign_nested_field_ids(f.data_type().clone(), next_id);
                        f.clone().with_id(id).with_data_type(typ)
                    })
                    .collect();
                DataType::Row(RowType::with_nullable(nullable, fields))
            }
            DataType::Array(arr) => {
                let element = Self::assign_nested_field_ids(arr.element_type().clone(), next_id);
                DataType::Array(ArrayType::with_nullable(nullable, element))
            }
            DataType::Map(map) => {
                let key = Self::assign_nested_field_ids(map.key_type().clone(), next_id);
                let value = Self::assign_nested_field_ids(map.value_type().clone(), next_id);
                DataType::Map(MapType::with_nullable(nullable, key, value))
            }
            DataType::Multiset(ms) => {
                let element = Self::assign_nested_field_ids(ms.element_type().clone(), next_id);
                DataType::Multiset(MultisetType::with_nullable(nullable, element))
            }
            other => other,
        }
    }
}

impl Default for SchemaBuilder {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use crate::spec::{
        BlobType, CharType, FloatType, IntType, VarCharType, VariantType, VectorType,
    };

    use super::*;

    #[test]
    fn alter_column_metadata_validates_defaults_and_preserves_other_attributes() {
        use crate::spec::SchemaChange;

        let schema = Schema::builder()
            .column("n", DataType::Int(IntType::new()))
            .build()
            .unwrap();
        let original = TableSchema::new(0, &schema);
        let set = |value| SchemaChange::update_column_default_value("n".into(), value);
        let comment = |text: &str| SchemaChange::update_column_comment("n".into(), text.into());
        let changed = original
            .apply_changes(vec![comment("count"), set(Some("42".into()))])
            .unwrap();
        assert_eq!(changed.fields[0].description(), Some("count"));
        assert_eq!(changed.fields[0].default_value(), Some("42"));
        let cleared = changed
            .apply_changes(vec![SchemaChange::UpdateColumnComment {
                field_names: vec!["n".into()],
                new_comment: None,
            }])
            .unwrap();
        assert_eq!(cleared.fields[0].description(), None);
        assert_eq!(cleared.fields[0].default_value(), Some("42"));
        assert_eq!(
            cleared.apply_changes(vec![set(None)]).unwrap().fields,
            original.fields
        );

        assert!(changed
            .apply_changes(vec![comment("bad"), set(Some("oops".into()))])
            .is_err());
        assert_eq!(changed.fields[0].description(), Some("count"));
        for directive in [
            "__BLOB_FIELD",
            "__VECTOR_FIELD;3",
            "__VIDEO_FRAME_FIELD",
            "\u{0001}__BLOB_FIELD",
        ] {
            assert!(changed.apply_changes(vec![comment(directive)]).is_err());
        }
        let text = "\u{00a0}__BLOB_FIELD";
        let updated = changed.apply_changes(vec![comment(text)]).unwrap();
        assert_eq!(updated.fields[0].description(), Some(text));
    }

    #[test]
    fn alter_collection_metadata_belongs_to_the_last_named_field() {
        use crate::spec::SchemaChange;

        let int = DataType::Int(IntType::new());
        for (typ, step, literal) in [
            (
                DataType::Array(ArrayType::new(int.clone())),
                "element",
                "[7]",
            ),
            (
                DataType::Map(MapType::new(int.clone(), int.clone())),
                "value",
                "{2 -> 3}",
            ),
        ] {
            let schema = Schema::builder().column("v", typ).build().unwrap();
            let original = TableSchema::new(0, &schema);
            let path = vec!["v".into(), step.to_string()];
            let set = |value| SchemaChange::UpdateColumnDefaultValue {
                field_names: path.clone(),
                new_default_value: value,
            };
            let changed = original
                .apply_changes(vec![
                    SchemaChange::update_columns_comment(path.clone(), "items".into()),
                    set(Some(literal.into())),
                ])
                .unwrap();
            assert_eq!(changed.fields[0].description(), Some("items"));
            assert_eq!(changed.fields[0].default_value(), Some(literal));
            // Validate against the entire container, not the INT element.
            assert!(original.apply_changes(vec![set(Some("7".into()))]).is_err());
            let cleared = changed
                .apply_changes(vec![
                    SchemaChange::UpdateColumnComment {
                        field_names: path.clone(),
                        new_comment: None,
                    },
                    set(None),
                ])
                .unwrap();
            assert_eq!(cleared.fields, original.fields);
        }
    }

    #[test]
    fn alter_map_null_default_survives_value_type_change_until_cleared() {
        use crate::spec::{BigIntType, SchemaChange};
        let int = DataType::Int(IntType::new());
        let map = DataType::Map(MapType::new(int.clone(), int.clone()));
        let schema = Schema::builder().column("v", map).build().unwrap();
        let path = vec!["v".into(), "VALUE".into()];
        let set = |value| SchemaChange::UpdateColumnDefaultValue {
            field_names: path.clone(),
            new_default_value: value,
        };
        let bigint = DataType::BigInt(BigIntType::new());
        let changed = TableSchema::new(0, &schema)
            .apply_changes(vec![
                set(Some("NULL".into())),
                SchemaChange::UpdateColumnType {
                    field_names: path.clone(),
                    new_data_type: bigint.clone(),
                    keep_nullability: true,
                },
            ])
            .unwrap();
        let field = &changed.fields[0];
        assert_eq!(field.data_type(), &DataType::Map(MapType::new(int, bigint)));
        assert_eq!(field.default_value(), Some("NULL"));
        assert!(crate::table::column_default_value(field)
            .unwrap()
            .unwrap()
            .is_null(0));
        let cleared = changed.apply_changes(vec![set(None)]).unwrap();
        assert_eq!(cleared.fields[0].default_value(), None);
    }

    #[test]
    fn alter_nested_requires_valid_rows_at_each_step() {
        use crate::spec::SchemaChange;
        let int = DataType::Int(IntType::new());
        let n = DataField::new(1, "n".into(), int.clone());
        let row = DataType::Row(RowType::new(vec![n.clone()]));
        let schema = Schema::builder().column("v", row.clone()).build().unwrap();
        let table = TableSchema::new(0, &schema);
        let add = |name: &str, data_type| SchemaChange::AddColumn {
            field_names: vec!["v".into(), name.into()],
            data_type,
            comment: None,
            column_move: None,
        };
        let rename = |from: &str, to: &str| SchemaChange::RenameColumn {
            field_names: vec!["v".into(), from.into()],
            new_name: to.into(),
        };
        for change in [add(" ", int.clone()), rename("n", " ")] {
            assert!(table.apply_changes(vec![change, rename(" ", "m")]).is_err());
        }
        // The same name in two different ROWs is legal.
        table.apply_changes(vec![add("child", row)]).unwrap();
        let duplicate = DataType::Row(RowType::new(vec![
            n,
            DataField::new(2, "n".into(), int.clone()),
        ]));
        for typ in [
            DataType::Array(ArrayType::new(duplicate.clone())),
            DataType::Multiset(MultisetType::new(duplicate.clone())),
            DataType::Map(MapType::new(duplicate.clone(), int.clone())),
            DataType::Map(MapType::new(int, duplicate)),
        ] {
            let drop = SchemaChange::DropColumn {
                field_names: vec!["v".into(), "child".into()],
            };
            assert!(matches!(table.apply_changes(vec![add("child", typ), drop]),
                Err(crate::Error::ConfigInvalid { message }) if message.contains("Duplicate field name")));
        }
    }

    #[test]
    fn nested_type_change_revalidates_legacy_defaults_even_for_the_same_type() {
        use crate::spec::SchemaChange;
        let int = DataType::Int(IntType::new());
        let row = DataType::Row(RowType::new(vec![DataField::new(
            1,
            "n".into(),
            int.clone(),
        )]));
        let schema = Schema::builder().column("v", row).build().unwrap();
        let mut json = serde_json::to_value(TableSchema::new(0, &schema)).unwrap();
        json["fields"][0]["type"]["fields"][0]["defaultValue"] = serde_json::json!("oops");
        let table: TableSchema = serde_json::from_value(json).unwrap();
        let path = vec!["v".into(), "n".into()];
        let change = SchemaChange::UpdateColumnType {
            field_names: path.clone(),
            new_data_type: int,
            keep_nullability: true,
        };
        assert!(
            matches!(table.apply_changes(vec![change]), Err(crate::Error::DataInvalid { message, .. }) if message.contains("oops"))
        );
        table
            .apply_changes(vec![SchemaChange::update_columns_nullability(path, true)])
            .unwrap();
    }

    #[test]
    fn collection_paths_follow_the_type_and_rename_the_last_named_field() {
        use crate::spec::SchemaChange;
        let int = DataType::Int(IntType::new());
        let string = DataType::VarChar(VarCharType::string_type());
        let row = |typ| DataType::Row(RowType::new(vec![DataField::new(1, "n".into(), typ)]));
        let items = |typ| {
            DataType::Array(ArrayType::new(DataType::Map(MapType::new(
                int.clone(),
                row(typ),
            ))))
        };
        let schema = Schema::builder()
            .column("v", items(int.clone()))
            .build()
            .unwrap();
        for (element, value) in [("ELEMENT", "VALUE"), ("item", "values")] {
            let mut path = vec!["v".into(), element.into(), value.into()];
            let rename = SchemaChange::RenameColumn {
                field_names: path.clone(),
                new_name: "x".into(),
            };
            path.push("n".into());
            let changed = TableSchema::new(0, &schema)
                .apply_changes(vec![
                    SchemaChange::UpdateColumnType {
                        field_names: path,
                        new_data_type: string.clone(),
                        keep_nullability: true,
                    },
                    rename,
                ])
                .unwrap();
            assert_eq!(changed.fields[0].name(), "x");
            assert_eq!(changed.fields[0].data_type(), &items(string.clone()));
        }
    }

    #[test]
    fn collection_rename_does_not_rewrite_top_level_options() {
        use crate::spec::SchemaChange;
        let int = DataType::Int(IntType::new());
        let map = DataType::Map(MapType::new(
            DataType::VarChar(VarCharType::string_type())
                .copy_with_nullable(false)
                .unwrap(),
            int.clone(),
        ));
        for (ty, step, suffix, value) in [
            (map, "value", "map.storage-layout", "shared-shredding"),
            (
                DataType::Array(ArrayType::new(int)),
                "element",
                "distinct",
                "true",
            ),
        ] {
            let key = format!("fields.v.{suffix}");
            let schema = Schema::builder()
                .column("v", ty)
                .option(&key, value)
                .build()
                .unwrap();
            let table = TableSchema::new(0, &schema);
            let rename = |target: &str| SchemaChange::RenameColumn {
                field_names: vec!["v".into(), step.into()],
                new_name: target.into(),
            };
            assert!(matches!(
                table.apply_changes(vec![rename("v")]),
                Err(crate::Error::ColumnAlreadyExist { .. })
            ));
            assert!(
                matches!(table.apply_changes(vec![rename("x")]), Err(crate::Error::ConfigInvalid { message }) if message.contains("Field v"))
            );
            assert!(matches!(
                table.apply_changes(vec![SchemaChange::rename_column("v".into(), "v".into())]),
                Err(crate::Error::ColumnAlreadyExist { .. })
            ));
            let mut bare = table.clone();
            bare.options = HashMap::from([("fields.v".into(), "true".into())]);
            assert!(matches!(
                bare.apply_changes(vec![rename("x")]),
                Err(crate::Error::ConfigInvalid { .. })
            ));
            let direct = table
                .apply_changes(vec![SchemaChange::rename_column("v".into(), "x".into())])
                .unwrap();
            assert_eq!(direct.options()[&format!("fields.x.{suffix}")], value);
            let temporary = table
                .apply_changes(vec![
                    rename(" "),
                    SchemaChange::rename_column(" ".into(), "v".into()),
                ])
                .unwrap();
            assert_eq!(temporary.fields(), table.fields());
            let changed = table
                .apply_changes(vec![rename("x"), SchemaChange::remove_option(key)])
                .unwrap();
            assert_eq!(changed.fields()[0].name(), "x");
        }
    }

    #[test]
    fn alter_nested_reports_first_missing_field_with_its_parents() {
        use crate::spec::SchemaChange;

        let int = DataType::Int(IntType::new());
        let row = DataType::Row(RowType::new(vec![DataField::new(
            1,
            "value".into(),
            int.clone(),
        )]));
        let schema = Schema::builder().column("v", row).build().unwrap();
        let table = TableSchema::new(0, &schema);
        let changed = table
            .apply_changes(vec![SchemaChange::update_columns_comment(
                vec!["v".into(), "value".into()],
                "child".into(),
            )])
            .unwrap();
        let DataType::Row(row) = changed.fields[0].data_type() else {
            panic!()
        };
        assert_eq!(row.fields()[0].description(), Some("child"));
        assert_eq!(changed.fields[0].description(), None);

        let path = vec!["v".into(), "invalid".into(), "n".into()];
        for change in [
            SchemaChange::UpdateColumnType {
                field_names: path.clone(),
                new_data_type: int,
                keep_nullability: true,
            },
            SchemaChange::update_columns_comment(path.clone(), "missing".into()),
            SchemaChange::DropColumn { field_names: path },
        ] {
            assert!(matches!(table.apply_changes(vec![change]),
                Err(crate::Error::ColumnNotExist { column, .. }) if column == "v.invalid"
            ));
        }
    }

    #[test]
    fn alter_decimal_default_preserves_overflow_but_rejects_invalid_text() {
        use crate::spec::{DecimalType, SchemaChange};
        use arrow_array::cast::AsArray;

        let decimal = DataType::Decimal(DecimalType::new(3, 1).unwrap());
        let schema = Schema::builder()
            .column("n", decimal.clone())
            .column("items", DataType::Array(ArrayType::new(decimal)))
            .build()
            .unwrap();
        let table = TableSchema::new(0, &schema);
        let set = |name: &str, value: &str| {
            SchemaChange::update_column_default_value(name.into(), Some(value.into()))
        };
        let changed = table
            .apply_changes(vec![set("n", "999.9"), set("items", "[999.9]")])
            .unwrap();
        assert_eq!(changed.fields[0].default_value(), Some("999.9"));
        let value = |index| {
            crate::table::column_default_value(&changed.fields[index])
                .unwrap()
                .unwrap()
        };
        assert!(value(0).is_null(0));
        assert!(value(1).as_list::<i32>().values().is_null(0));
        assert!(table.apply_changes(vec![set("n", "invalid")]).is_err());
        assert!(table
            .apply_changes(vec![set("items", "[invalid]")])
            .is_err());
    }

    #[test]
    fn alter_nested_columns_keeps_ids_and_collection_wrappers() {
        use crate::spec::{BigIntType, SchemaChange};
        let int = DataType::Int(IntType::new());
        let row = DataType::Row(RowType::new(vec![DataField::new(
            1,
            "n".into(),
            int.clone(),
        )]));
        let map = DataType::Map(MapType::with_nullable(false, int.clone(), row));
        let schema = Schema::builder()
            .column("n", int.clone())
            .column("items", DataType::Array(ArrayType::new(map)))
            .column("numbers", DataType::Array(ArrayType::new(int.clone())))
            .option("alter-column-null-to-not-null.disabled", "TrUe")
            .build()
            .unwrap();
        let original = TableSchema::new(0, &schema);
        let path = |name: &str| {
            vec![
                "items".into(),
                "element".into(),
                "value".into(),
                name.to_string(),
            ]
        };
        let mut changed = original
            .apply_changes(vec![
                SchemaChange::RenameColumn {
                    field_names: path("n"),
                    new_name: "old".into(),
                },
                SchemaChange::AddColumn {
                    field_names: path("n"),
                    data_type: int.clone(),
                    comment: None,
                    column_move: Some(ColumnMove::move_first("n".into())),
                },
                SchemaChange::UpdateColumnDefaultValue {
                    field_names: path("n"),
                    new_default_value: Some("7".into()),
                },
                SchemaChange::update_columns_comment(path("n"), "child".into()),
                SchemaChange::UpdateColumnType {
                    field_names: path("n"),
                    new_data_type: DataType::BigInt(BigIntType::new()),
                    keep_nullability: true,
                },
                SchemaChange::DropColumn {
                    field_names: path("old"),
                },
                SchemaChange::UpdateColumnType {
                    field_names: vec!["numbers".into(), "element".into()],
                    new_data_type: DataType::BigInt(BigIntType::new()),
                    keep_nullability: false,
                },
            ])
            .unwrap();
        assert_eq!(changed.fields[0], original.fields[0]);
        assert_eq!(changed.highest_field_id, original.highest_field_id + 1);
        let (field, _) = column_mut(&mut changed.fields, &path("n")).unwrap();
        assert_eq!(field.id(), original.highest_field_id + 1);
        assert_eq!(field.description(), Some("child"));
        assert_eq!(field.default_value(), Some("7"));
        assert_eq!(field.data_type(), &DataType::BigInt(BigIntType::new()));
        let DataType::Array(items) = changed.fields[1].data_type() else {
            panic!()
        };
        assert!(!items.element_type().is_nullable());
        assert_eq!(
            changed.fields[2].data_type(),
            &DataType::Array(ArrayType::new(DataType::BigInt(BigIntType::new())))
        );
        for change in [
            SchemaChange::DropColumn {
                field_names: path("n"),
            },
            SchemaChange::DropColumn {
                field_names: path("missing"),
            },
            SchemaChange::update_columns_nullability(path("n"), false),
            SchemaChange::AddColumn {
                field_names: path("other"),
                data_type: int,
                comment: Some("__BLOB_FIELD".into()),
                column_move: None,
            },
        ] {
            assert!(changed.apply_changes(vec![change]).is_err());
        }
    }

    #[test]
    fn alter_constructed_columns_uses_the_readers_explicit_string_cast() {
        use crate::spec::SchemaChange;
        let int = DataType::Int(IntType::new());
        let string = DataType::VarChar(VarCharType::string_type());
        for source in [
            DataType::Row(RowType::new(vec![DataField::new(
                1,
                "n".into(),
                int.clone(),
            )])),
            DataType::Array(ArrayType::new(int.clone())),
            DataType::Map(MapType::new(string.clone(), int.clone())),
            DataType::Row(RowType::new(vec![DataField::new(
                1,
                "shape".into(),
                DataType::Geometry(crate::spec::GeometryType::new("EPSG:4326").unwrap()),
            )])),
        ] {
            let schema = Schema::builder().column("value", source).build().unwrap();
            let mut table = TableSchema::new(0, &schema);
            let change = SchemaChange::update_column_type("value".into(), string.clone());
            assert_eq!(
                table.apply_changes(vec![change.clone()]).unwrap().fields[0].data_type(),
                &string
            );
            table.options.insert(
                crate::spec::DISABLE_EXPLICIT_TYPE_CASTING_OPTION.into(),
                "TRUE".into(),
            );
            assert!(table.apply_changes(vec![change]).is_err());
        }
    }

    #[test]
    fn alter_collections_requires_an_element_or_value_path_and_preserves_map_keys() {
        use crate::spec::{BigIntType, SchemaChange};

        let int = DataType::Int(IntType::new());
        let string = DataType::VarChar(VarCharType::string_type());
        let row = |typ| DataType::Row(RowType::new(vec![DataField::new(1, "n".into(), typ)]));
        let array = |typ| DataType::Array(ArrayType::new(typ));
        let map = |key, value| DataType::Map(MapType::new(key, value));
        let change = |step: &str, new_data_type| SchemaChange::UpdateColumnType {
            field_names: vec!["v".into(), step.into()],
            new_data_type,
            keep_nullability: false,
        };
        let table = |typ| TableSchema::new(0, &Schema::builder().column("v", typ).build().unwrap());
        for (source, step, target) in [
            (array(row(int.clone())), "element", array(string.clone())),
            (
                map(int.clone(), row(int.clone())),
                "value",
                map(int.clone(), string.clone()),
            ),
        ] {
            let original = table(source);
            let whole = SchemaChange::update_column_type("v".into(), target.clone());
            assert!(original.apply_changes(vec![whole]).is_err());
            let changed = original
                .apply_changes(vec![change(step, string.clone())])
                .unwrap();
            assert_eq!(changed.fields[0].data_type(), &target);
        }
        let whole = SchemaChange::update_column_type("v".into(), map(string, int.clone()));
        assert!(table(map(row(int.clone()), int.clone()))
            .apply_changes(vec![whole])
            .is_err());
        let nested = table(row(map(int.clone(), int.clone())));
        let new_map = map(DataType::BigInt(BigIntType::new()), int);
        assert!(nested.apply_changes(vec![change("n", new_map)]).is_err());
    }

    fn schema_json_with_version(version: Option<i32>) -> serde_json::Value {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .build()
            .unwrap();
        let mut json = serde_json::to_value(TableSchema::new(0, &schema)).unwrap();
        match version {
            Some(version) => json["version"] = serde_json::json!(version),
            None => {
                json.as_object_mut().unwrap().remove("version");
            }
        }
        json
    }

    #[test]
    fn legacy_schema_defaults_follow_java_version_boundaries() {
        for (version, bucket, format) in [
            (None, 1, "orc"),
            (Some(1), 1, "orc"),
            (Some(2), -1, "orc"),
            (Some(3), -1, "parquet"),
            (Some(4), -1, "parquet"),
        ] {
            let schema: TableSchema =
                serde_json::from_value(schema_json_with_version(version)).unwrap();
            assert_eq!(schema.version(), version.unwrap_or(1));
            assert_eq!(schema.core_options().bucket(), bucket);
            assert_eq!(schema.core_options().file_format(), format);
            let restored: TableSchema =
                serde_json::from_str(&serde_json::to_string(&schema).unwrap()).unwrap();
            assert_eq!(restored, schema);
        }
    }

    #[test]
    fn legacy_schema_defaults_preserve_explicit_options() {
        for version in [None, Some(1), Some(2), Some(3)] {
            let mut json = schema_json_with_version(version);
            json["options"] = serde_json::json!({"bucket": "8", "file.format": "parquet"});
            let schema: TableSchema = serde_json::from_value(json).unwrap();
            assert_eq!(schema.core_options().bucket(), 8);
            assert_eq!(schema.core_options().file_format(), "parquet");
        }
    }

    #[test]
    fn stored_schema_options_accept_only_string_number_and_boolean() {
        let mut json = schema_json_with_version(Some(3));
        json["options"] = serde_json::json!({"bucket": 2, "flag": true, "label": "0001"});
        let schema: TableSchema = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(schema.options()["bucket"], "2");
        assert_eq!(schema.options()["flag"], "true");
        assert_eq!(schema.options()["label"], "0001");
        for invalid in [
            serde_json::json!(null),
            serde_json::json!([]),
            serde_json::json!({}),
        ] {
            json["options"]["flag"] = invalid;
            assert!(serde_json::from_value::<TableSchema>(json.clone()).is_err());
        }
    }

    #[test]
    fn legacy_schema_accepts_missing_creation_time() {
        let mut json = schema_json_with_version(None);
        json.as_object_mut().unwrap().remove("timeMillis");
        let schema: TableSchema = serde_json::from_value(json).unwrap();
        assert_eq!(schema.time_millis(), 0);
    }

    #[test]
    fn legacy_schema_rejects_malformed_explicit_version() {
        for version in [
            serde_json::Value::Null,
            serde_json::json!("1"),
            serde_json::json!(1.5),
        ] {
            let mut json = schema_json_with_version(None);
            json["version"] = version;
            assert!(serde_json::from_value::<TableSchema>(json).is_err());
        }
    }

    #[test]
    fn legacy_schema_evolution_upgrades_version_and_preserves_resolved_defaults() {
        for version in [None, Some(1), Some(2)] {
            let schema: TableSchema =
                serde_json::from_value(schema_json_with_version(version)).unwrap();
            let evolved = schema
                .apply_changes(vec![crate::spec::SchemaChange::update_comment(Some(
                    "updated".into(),
                ))])
                .unwrap();
            assert_eq!(evolved.version(), TableSchema::CURRENT_VERSION);
            assert_eq!(evolved.id(), schema.id() + 1);
            assert_eq!(evolved.options(), schema.options());
            let restored: TableSchema =
                serde_json::from_value(serde_json::to_value(&evolved).unwrap()).unwrap();
            assert_eq!(restored, evolved);

            // Reading or making a temporary options copy must not upgrade history.
            assert_eq!(schema.version(), version.unwrap_or(1));
            assert_eq!(
                schema.copy_with_options(HashMap::new()).version(),
                schema.version()
            );
            assert_eq!(
                schema
                    .copy_with_replaced_options(schema.options().clone())
                    .version(),
                schema.version()
            );
        }
    }

    fn build_index_test_schema(
        columns: Vec<(&str, DataType)>,
        primary_keys: &[&str],
        options: &[(&str, &str)],
    ) -> crate::Result<Schema> {
        let mut builder = Schema::builder();
        for (name, data_type) in columns {
            builder = builder.column(name, data_type);
        }
        if !primary_keys.is_empty() {
            builder = builder.primary_key(primary_keys.iter().copied());
        }
        for (key, value) in options {
            builder = builder.option(*key, *value);
        }
        builder.build()
    }

    fn assert_config_invalid<T: std::fmt::Debug>(result: crate::Result<T>, expected_message: &str) {
        let error = result.unwrap_err();
        assert!(
            matches!(&error, crate::Error::ConfigInvalid { message }
                if message.contains(expected_message)),
            "expected ConfigInvalid containing '{expected_message}', got {error:?}"
        );
    }

    #[test]
    fn geospatial_key_and_clustering_options() {
        let geo = DataType::Geometry(crate::spec::GeometryType::default());
        let schema = || Schema::builder().column("g", geo.clone());
        assert_config_invalid(schema().primary_key(["g"]).build(), "primary key");
        assert_config_invalid(schema().partition_keys(["g"]).build(), "partition key");
        assert_config_invalid(schema().option("bucket-key", "g").build(), "bucket key");
        assert_config_invalid(
            schema().option("sequence.field", "g").build(),
            "sequence field",
        );
        for option in ["clustering.columns", "sink.clustering.by-columns"] {
            Schema::builder()
                .column("g", geo.clone())
                .column("items", DataType::Array(ArrayType::new(geo.clone())))
                .option(option, "g,items")
                .build()
                .unwrap();
        }
    }

    #[test]
    fn alter_geospatial_children_preserves_the_interpretation_of_existing_wkb() {
        use crate::spec::{EdgeAlgorithm, GeographyType, GeometryType, SchemaChange};

        let geometry = |crs| DataType::Geometry(GeometryType::new(crs).unwrap());
        let geography =
            |algorithm| DataType::Geography(GeographyType::new("OGC:CRS84", algorithm).unwrap());
        let nested = |element| {
            DataType::Map(MapType::new(
                DataType::Int(IntType::new()),
                DataType::Array(ArrayType::new(DataType::Row(RowType::new(vec![
                    DataField::new(1, "shape".into(), element),
                ])))),
            ))
        };
        let binary = DataType::VarBinary(crate::spec::VarBinaryType::new(128).unwrap());
        for (source, target) in [
            (geometry("EPSG:4326"), geometry("EPSG:3857")),
            (geometry("OGC:CRS84"), geography(EdgeAlgorithm::Spherical)),
            (
                geography(EdgeAlgorithm::Karney),
                geography(EdgeAlgorithm::Thomas),
            ),
            (geometry("EPSG:4326"), binary.clone()),
            (binary, geometry("EPSG:4326")),
        ] {
            let schema = Schema::builder()
                .column("shapes", nested(source))
                .build()
                .unwrap();
            let change = SchemaChange::update_column_type("shapes".into(), nested(target));
            assert!(matches!(
                TableSchema::new(0, &schema).apply_changes(vec![change]),
                Err(crate::Error::Unsupported { message }) if message.contains("cannot be converted")
            ));
        }
        let schema = Schema::builder()
            .column("shapes", nested(geometry("EPSG:4326")))
            .build()
            .unwrap();
        // CRS normalization preserves the logical type. Java still requires a
        // direct MAP -> MAP executor even for an equivalent replacement.
        let target = nested(geometry("epsg:4326"));
        let table = TableSchema::new(0, &schema);
        assert_eq!(table.fields[0].data_type(), &target);
        let change = SchemaChange::update_column_type("shapes".into(), target);
        assert!(matches!(
            table.apply_changes(vec![change]),
            Err(crate::Error::Unsupported { .. })
        ));
    }

    fn build_vector_index_test_schema(
        data_type: DataType,
        primary_keys: &[&str],
        configure: impl FnOnce(&mut HashMap<String, String>),
    ) -> crate::Result<Schema> {
        let mut options = HashMap::from([
            ("bucket".to_string(), "1".to_string()),
            ("deletion-vectors.enabled".to_string(), "true".to_string()),
            (
                "pk-vector.index.columns".to_string(),
                "embedding".to_string(),
            ),
            (
                "fields.embedding.pk-vector.index.type".to_string(),
                "ivf-flat".to_string(),
            ),
            (
                "fields.embedding.pk-vector.distance.metric".to_string(),
                "l2".to_string(),
            ),
        ]);
        configure(&mut options);
        let option_refs: Vec<(&str, &str)> = options
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str()))
            .collect();
        build_index_test_schema(
            vec![
                ("id", DataType::Int(IntType::new())),
                ("embedding", data_type),
            ],
            primary_keys,
            &option_refs,
        )
    }

    fn build_full_text_index_test_schema(
        data_type: DataType,
        primary_keys: &[&str],
        configure: impl FnOnce(&mut HashMap<String, String>),
    ) -> crate::Result<Schema> {
        let mut options = HashMap::from([
            ("bucket".to_string(), "1".to_string()),
            ("deletion-vectors.enabled".to_string(), "true".to_string()),
            (
                "pk-full-text.index.columns".to_string(),
                "content".to_string(),
            ),
        ]);
        configure(&mut options);
        let option_refs: Vec<(&str, &str)> = options
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str()))
            .collect();
        build_index_test_schema(
            vec![
                ("id", DataType::Int(IntType::new())),
                ("content", data_type),
            ],
            primary_keys,
            &option_refs,
        )
    }

    #[test]
    fn test_create_data_field() {
        let id = 1;
        let name = "field1".to_string();
        let typ = DataType::Int(IntType::new());
        let description = "test description".to_string();

        let data_field = DataField::new(id, name.clone(), typ.clone())
            .with_description(Some(description.clone()));

        assert_eq!(data_field.id(), id);
        assert_eq!(data_field.name(), name);
        assert_eq!(data_field.data_type(), &typ);
        assert_eq!(data_field.description(), Some(description).as_deref());
        assert_eq!(data_field.default_value(), None);
        assert_eq!(data_field.generation_expression(), None);
    }

    #[test]
    fn generated_column_schema_json_roundtrip() {
        let mut json: serde_json::Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/generated_column_schema.json"
        ))
        .unwrap();
        let schema: TableSchema = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(schema.fields()[0].generation_expression(), None);
        assert_eq!(
            schema.fields()[1].generation_expression(),
            Some("YEAR(event_time)")
        );
        assert_eq!(schema.fields()[2].generation_expression(), None);
        json["fields"][2]
            .as_object_mut()
            .unwrap()
            .remove("generationExpression");
        assert_eq!(serde_json::to_value(&schema).unwrap(), json);
        for expression in ["", "  future_function(`event_time`)  "] {
            let field = schema.fields()[1]
                .clone()
                .with_generation_expression(Some(expression.into()));
            let decoded: DataField =
                serde_json::from_str(&serde_json::to_string(&field).unwrap()).unwrap();
            assert_eq!(decoded, field);
        }
    }

    #[test]
    fn test_current_highest_field_id_includes_nested_fields() {
        let fields = vec![
            DataField::new(0, "id".to_string(), DataType::Int(IntType::new())),
            DataField::new(
                1,
                "s".to_string(),
                DataType::Row(RowType::new(vec![DataField::new(
                    7,
                    "a".to_string(),
                    DataType::Array(ArrayType::new(DataType::Row(RowType::new(vec![
                        DataField::new(9, "b".to_string(), DataType::Int(IntType::new())),
                    ])))),
                )])),
            ),
        ];
        assert_eq!(TableSchema::current_highest_field_id(&fields), 9);
    }

    #[test]
    fn test_data_field_copies_preserve_metadata() {
        let field = DataField::new(1, "event_year".into(), DataType::Int(IntType::new()))
            .with_description(Some("stored year".into()))
            .with_default_value(Some("0".into()))
            .with_generation_expression(Some("YEAR(event_time)".into()));
        let original_json = serde_json::to_value(&field).unwrap();
        for (copied, property, value) in [
            (field.clone().with_id(5), "id", serde_json::json!(5)),
            (
                field.clone().with_name("renamed".into()),
                "name",
                serde_json::json!("renamed"),
            ),
            (
                field
                    .clone()
                    .with_data_type(DataType::BigInt(crate::spec::BigIntType::new())),
                "type",
                serde_json::json!("BIGINT"),
            ),
            (
                field.clone().with_description(Some("updated".into())),
                "description",
                serde_json::json!("updated"),
            ),
            (
                field.clone().with_default_value(Some("1".into())),
                "defaultValue",
                serde_json::json!("1"),
            ),
            (
                field
                    .clone()
                    .with_generation_expression(Some("MONTH(event_time)".into())),
                "generationExpression",
                serde_json::json!("MONTH(event_time)"),
            ),
            (
                field.clone().with_generation_expression(None),
                "generationExpression",
                serde_json::Value::Null,
            ),
        ] {
            let mut expected = original_json.clone();
            if value.is_null() {
                expected.as_object_mut().unwrap().remove(property);
            } else {
                expected[property] = value;
            }
            assert_eq!(
                serde_json::to_value(copied).unwrap(),
                expected,
                "{property}"
            );
        }
        assert_eq!(serde_json::to_value(field).unwrap(), original_json);
    }

    #[test]
    fn test_escape_identifier() {
        // Java doubles backticks and wraps in backticks; a double quote is not
        // special (`EncodingUtils.escapeIdentifier`).
        assert_eq!(escape_identifier("id"), "`id`");
        assert_eq!(escape_identifier("a`b"), "`a``b`");
        assert_eq!(escape_identifier("\"identifier\""), "`\"identifier\"`");
        assert_eq!(escape_identifier("two words"), "`two words`");
        assert_eq!(escape_identifier(""), "``");
    }

    #[test]
    fn test_escape_single_quotes() {
        let escaped_text = escape_single_quotes("text with 'single' quotes");
        assert_eq!(escaped_text, "text with ''single'' quotes");
    }

    #[test]
    fn test_schema_builder_build() {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::with_nullable(true)))
            .column("name", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("k", "v")
            .comment(Some("table comment".into()))
            .build()
            .unwrap();
        assert_eq!(schema.fields().len(), 2);
        assert_eq!(schema.primary_keys(), &["id"]);
        assert_eq!(schema.options().get("k"), Some(&"v".to_string()));
        assert_eq!(schema.comment(), Some("table comment"));
        let id_field = schema.fields().iter().find(|f| f.name() == "id").unwrap();
        assert!(
            !id_field.data_type().is_nullable(),
            "primary key column should be normalized to NOT NULL"
        );
    }

    #[test]
    fn test_schema_rejects_invalid_read_batch_size() {
        for value in ["0", "-1", "invalid"] {
            let err = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .option("read.batch-size", value)
                .build()
                .unwrap_err();
            assert!(
                matches!(err, crate::Error::ConfigInvalid { ref message }
                    if message.contains("read.batch-size")),
                "got {err:?} for read.batch-size={value}"
            );
        }
    }

    #[test]
    fn nullable_primary_key_option_normalizes_declared_not_null_keys() {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::with_nullable(false)))
            .column("value", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("bucket", "1")
            .option("primary-key.nullable", "true")
            .build()
            .unwrap();
        assert!(schema.fields()[0].data_type().is_nullable());
    }

    #[test]
    fn primary_key_normalization_preserves_field_metadata() {
        for (default, expression) in [(Some("42"), None), (None, Some("CAST(value AS INT)"))] {
            for nullable in [false, true] {
                let fields = vec![
                    DataField::new(
                        7,
                        "id".into(),
                        DataType::Int(IntType::with_nullable(!nullable)),
                    )
                    .with_description(Some("identifier".into()))
                    .with_default_value(default.map(str::to_string))
                    .with_generation_expression(expression.map(str::to_string)),
                    DataField::new(11, "value".into(), DataType::Int(IntType::new()))
                        .with_default_value(Some("1".into())),
                ];
                let schema = Schema::new(
                    fields.clone(),
                    vec![],
                    vec!["id".into()],
                    HashMap::from([(PRIMARY_KEY_NULLABLE_OPTION.into(), nullable.to_string())]),
                    None,
                )
                .unwrap();
                let mut expected = fields;
                expected[0].typ = DataType::Int(IntType::with_nullable(nullable));
                assert_eq!(schema.fields(), expected.as_slice());
                let stored = TableSchema::new(0, &schema).copy_with_options(HashMap::from([(
                    "alter-column-null-to-not-null.disabled".into(),
                    "false".into(),
                )]));
                let changed = stored
                    .apply_changes(vec![crate::spec::SchemaChange::UpdateColumnNullability {
                        field_names: vec!["id".into()],
                        new_nullability: false,
                    }])
                    .unwrap();
                assert_eq!(changed.fields(), expected.as_slice());
            }
        }
    }

    #[test]
    fn nullable_primary_keys_include_partition_columns() {
        let schema = Schema::builder()
            .column("pt", DataType::Int(IntType::with_nullable(false)))
            .column("id", DataType::Int(IntType::with_nullable(false)))
            .column("value", DataType::Int(IntType::with_nullable(false)))
            .primary_key(["pt", "id"])
            .partition_keys(["pt"])
            .option(PRIMARY_KEY_NULLABLE_OPTION, "TRUE")
            .build()
            .unwrap();
        assert!(schema.fields()[0].data_type().is_nullable());
        assert!(schema.fields()[1].data_type().is_nullable());
        assert!(!schema.fields()[2].data_type().is_nullable());
    }

    #[test]
    fn nullable_primary_key_option_requires_primary_keys() {
        let error = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .option(PRIMARY_KEY_NULLABLE_OPTION, "true")
            .build()
            .unwrap_err();
        assert!(error
            .to_string()
            .contains("can only be enabled for a table with primary keys"));
    }

    #[test]
    fn dynamic_options_preserve_primary_key_nullability() {
        for nullable in [false, true] {
            let schema = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option(PRIMARY_KEY_NULLABLE_OPTION, nullable.to_string())
                .build()
                .unwrap();
            let stored = TableSchema::new(0, &schema);
            let copied = stored.copy_with_options(HashMap::from([(
                PRIMARY_KEY_NULLABLE_OPTION.into(),
                (!nullable).to_string(),
            )]));
            assert_eq!(copied.core_options().primary_key_nullable(), nullable);
            assert_eq!(copied.fields(), stored.fields());
            let replaced = stored.copy_with_replaced_dynamic_options(HashMap::new());
            assert_eq!(replaced.core_options().primary_key_nullable(), nullable);
        }
    }

    #[test]
    fn nullable_key_option_wins_over_alter_column_not_null() {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option(PRIMARY_KEY_NULLABLE_OPTION, "true")
            .option("alter-column-null-to-not-null.disabled", "false")
            .build()
            .unwrap();
        let stored = TableSchema::new(0, &schema);
        let changed = stored
            .apply_changes(vec![crate::spec::SchemaChange::UpdateColumnNullability {
                field_names: vec!["id".into()],
                new_nullability: false,
            }])
            .unwrap();
        // Java reconstructs Schema after ALTER and reapplies the key option.
        assert!(changed.fields()[0].data_type().is_nullable());
        assert!(changed.core_options().primary_key_nullable());
    }

    #[test]
    fn schema_changes_normalize_primary_key_nullability_option() {
        use crate::spec::SchemaChange;

        for nullable in [false, true] {
            let schema = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option(PRIMARY_KEY_NULLABLE_OPTION, nullable.to_string())
                .build()
                .unwrap();
            let stored = TableSchema::new(0, &schema);
            let changed = stored
                .apply_changes(vec![SchemaChange::SetOption {
                    key: PRIMARY_KEY_NULLABLE_OPTION.into(),
                    value: (!nullable).to_string(),
                }])
                .unwrap();
            assert_eq!(changed.core_options().primary_key_nullable(), !nullable);
            assert_eq!(changed.fields()[0].data_type().is_nullable(), !nullable);
            assert_eq!(stored.fields()[0].data_type().is_nullable(), nullable);
            let removed = stored
                .apply_changes(vec![SchemaChange::RemoveOption {
                    key: PRIMARY_KEY_NULLABLE_OPTION.into(),
                }])
                .unwrap();
            assert!(!removed.core_options().primary_key_nullable());
            assert!(!removed.fields()[0].data_type().is_nullable());
        }
    }

    #[test]
    fn test_apply_changes_rejects_invalid_read_batch_size() {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .build()
            .unwrap();
        let table_schema = TableSchema::new(0, &schema);

        let err = table_schema
            .apply_changes(vec![crate::spec::SchemaChange::set_option(
                "read.batch-size".to_string(),
                "0".to_string(),
            )])
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("read.batch-size")),
            "got {err:?}"
        );
    }

    #[test]
    fn a_dynamic_copy_cannot_move_where_index_files_live() {
        // Every reader and writer of a bucket-local index file asks the schema for
        // this option — the deletion-vector and hash-index writers included — and an
        // index manifest records only a file name, so a copy that changed it would
        // write files where a normally loaded table cannot find them.
        let stored = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .option(INDEX_FILE_IN_DATA_FILE_DIR_OPTION, "true")
                .build()
                .unwrap(),
        );
        let copied = stored.copy_with_options(HashMap::from([(
            INDEX_FILE_IN_DATA_FILE_DIR_OPTION.to_string(),
            "false".to_string(),
        )]));
        assert!(
            copied.core_options().index_file_in_data_file_dir(),
            "an override must not turn a stored bucket-local layout off"
        );

        // The default is equally load-bearing: turning it on for a table written
        // without it would look for existing index files in the bucket directory.
        let unset = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .build()
                .unwrap(),
        );
        let copied = unset.copy_with_options(HashMap::from([(
            INDEX_FILE_IN_DATA_FILE_DIR_OPTION.to_string(),
            "true".to_string(),
        )]));
        assert!(
            !copied.core_options().index_file_in_data_file_dir(),
            "an override must not turn a defaulted layout on"
        );
        assert!(
            !copied
                .options()
                .contains_key(INDEX_FILE_IN_DATA_FILE_DIR_OPTION),
            "an absent option must stay absent rather than be pinned to a literal"
        );

        // Unrelated overrides still merge.
        let copied = stored.copy_with_options(HashMap::from([(
            "scan.snapshot-id".to_string(),
            "7".to_string(),
        )]));
        assert_eq!(
            copied.options().get("scan.snapshot-id"),
            Some(&"7".to_string())
        );
        assert!(copied.core_options().index_file_in_data_file_dir());
    }

    #[test]
    fn a_dynamic_copy_can_disable_parquet_page_indexes() {
        let stored = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .option("parquet.filter.columnindex.enabled", "true")
                .build()
                .unwrap(),
        );
        let copied = stored.copy_with_options(HashMap::from([(
            "parquet.filter.columnindex.enabled".to_string(),
            "false".to_string(),
        )]));

        assert!(!copied
            .core_options()
            .parquet_filter_column_index_enabled()
            .unwrap());
    }

    #[test]
    fn test_copy_with_replaced_options() {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("old-key", "old-value")
            .comment(Some("c".into()))
            .build()
            .unwrap();
        let table_schema = TableSchema::new(3, &schema);

        let mut new_options = HashMap::new();
        new_options.insert("new-key".to_string(), "new-value".to_string());
        let copied = table_schema.copy_with_replaced_options(new_options);

        // Options are replaced entirely, not merged.
        assert_eq!(copied.options().get("old-key"), None);
        assert_eq!(
            copied.options().get("new-key"),
            Some(&"new-value".to_string())
        );
        // Everything else is preserved.
        assert_eq!(copied.id(), table_schema.id());
        assert_eq!(copied.fields(), table_schema.fields());
        assert_eq!(copied.primary_keys(), table_schema.primary_keys());
        assert_eq!(copied.comment(), table_schema.comment());
        assert_eq!(copied.time_millis(), table_schema.time_millis());
    }

    #[test]
    fn wire_schema_checks_table_columns_and_keys_before_create() {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("pt", DataType::Int(IntType::new()))
            .build()
            .unwrap();
        let json = serde_json::to_value(schema).unwrap();
        for (key, values, message) in [
            ("partitionKeys", ["pt", "pt"], "Partition key constraint"),
            ("primaryKeys", ["id", "id"], "Primary key constraint"),
            (
                "partitionKeys",
                ["pt", "missing"],
                "should include all partition",
            ),
            (
                "primaryKeys",
                ["id", "missing"],
                "should include all primary",
            ),
        ] {
            let mut wire = json.clone();
            wire[key] = serde_json::json!(values);
            let decoded: Schema = serde_json::from_value(wire).unwrap();
            assert_config_invalid(decoded.validate_fields_for_create(), message);
        }
        let mut wire = json;
        wire["fields"][1]["name"] = "id".into();
        let decoded: Schema = serde_json::from_value(wire).unwrap();
        assert_config_invalid(
            decoded.validate_fields_for_create(),
            "must not contain duplicate fields",
        );
    }

    #[test]
    fn key_options_follow_java_string_trim() {
        // String.trim() removes control characters but preserves non-breaking spaces.
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("pt\u{00a0}", DataType::Int(IntType::new()))
            .option(PARTITION_OPTION, " pt\u{00a0} ,")
            .option(PRIMARY_KEY_OPTION, "\u{001c}id, , pt\u{00a0}")
            .build()
            .unwrap();
        assert_eq!(schema.partition_keys(), &["pt\u{00a0}"]);
        assert_eq!(schema.primary_keys(), &["id", "pt\u{00a0}"]);
    }

    #[test]
    fn test_schema_validation() {
        // Duplicate field names
        let res = Schema::builder()
            .column("a", DataType::Int(IntType::new()))
            .column("b", DataType::Int(IntType::new()))
            .column("a", DataType::Int(IntType::new()))
            .build();
        assert!(res.is_err(), "duplicate field names should be rejected");

        // Duplicate partition keys
        let res = Schema::builder()
            .column("a", DataType::Int(IntType::new()))
            .column("b", DataType::Int(IntType::new()))
            .partition_keys(["a", "a"])
            .build();
        assert!(res.is_err(), "duplicate partition keys should be rejected");

        // Partition key not in fields
        let res = Schema::builder()
            .column("a", DataType::Int(IntType::new()))
            .column("b", DataType::Int(IntType::new()))
            .partition_keys(["c"])
            .build();
        assert!(
            res.is_err(),
            "partition key not in columns should be rejected"
        );

        // Duplicate primary keys
        let res = Schema::builder()
            .column("a", DataType::Int(IntType::with_nullable(false)))
            .column("b", DataType::Int(IntType::new()))
            .primary_key(["a", "a"])
            .build();
        assert!(res.is_err(), "duplicate primary keys should be rejected");

        // Primary key not in fields
        let res = Schema::builder()
            .column("a", DataType::Int(IntType::with_nullable(false)))
            .column("b", DataType::Int(IntType::new()))
            .primary_key(["c"])
            .build();
        assert!(
            res.is_err(),
            "primary key not in columns should be rejected"
        );

        // Primary key cannot be fully covered by partition keys.
        let res = Schema::builder()
            .column("a", DataType::Int(IntType::with_nullable(false)))
            .column("b", DataType::Int(IntType::new()))
            .partition_keys(["a", "b"])
            .primary_key(["a"])
            .build();
        assert!(
            matches!(res, Err(crate::Error::ConfigInvalid { message }) if message.contains("only one record in a partition")),
            "primary key fully covered by partition keys should be rejected"
        );

        // primary-key in options and DDL at same time
        let res = Schema::builder()
            .column("a", DataType::Int(IntType::with_nullable(false)))
            .column("b", DataType::Int(IntType::new()))
            .primary_key(["a"])
            .option(PRIMARY_KEY_OPTION, "a")
            .build();
        assert!(
            res.is_err(),
            "primary key defined in both DDL and options should be rejected"
        );

        // partition in options and DDL at same time
        let res = Schema::builder()
            .column("a", DataType::Int(IntType::new()))
            .column("b", DataType::Int(IntType::new()))
            .partition_keys(["a"])
            .option(PARTITION_OPTION, "a")
            .build();
        assert!(
            res.is_err(),
            "partition defined in both DDL and options should be rejected"
        );

        // Valid: partition keys and primary key subset of fields
        let schema = Schema::builder()
            .column("a", DataType::Int(IntType::with_nullable(false)))
            .column("b", DataType::Int(IntType::new()))
            .column("c", DataType::Int(IntType::new()))
            .partition_keys(["a"])
            .primary_key(["a", "b"])
            .build()
            .unwrap();
        assert_eq!(schema.partition_keys(), &["a"]);
        assert_eq!(schema.primary_keys(), &["a", "b"]);
    }

    #[test]
    fn test_row_tracking_rejects_primary_key_and_bucket() {
        assert_config_invalid(
            Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .primary_key(vec!["id".to_string()])
                .option("row-tracking.enabled", "true")
                .build(),
            "primary-key",
        );

        assert_config_invalid(
            Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .option("row-tracking.enabled", "true")
                .option("bucket", "1")
                .build(),
            "bucket = -1",
        );

        // Combination reported in review: PK + bucket=1 + row tracking + DE.
        assert_config_invalid(
            Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .primary_key(vec!["id".to_string()])
                .option("bucket", "1")
                .option("row-tracking.enabled", "true")
                .option("data-evolution.enabled", "true")
                .build(),
            "row tracking",
        );
    }

    #[test]
    fn test_data_evolution_rejects_incremental_clustering() {
        assert_config_invalid(
            Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .option("row-tracking.enabled", "true")
                .option("data-evolution.enabled", "true")
                .option("clustering.incremental", "true")
                .build(),
            "clustering.incremental",
        );
    }

    #[test]
    fn test_data_evolution_requires_row_tracking() {
        assert_config_invalid(
            Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .option("data-evolution.enabled", "true")
                .build(),
            "row-tracking.enabled",
        );

        Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true")
            .build()
            .unwrap();

        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .build()
                .unwrap(),
        );
        assert_config_invalid(
            table_schema.apply_changes(vec![crate::spec::SchemaChange::set_option(
                "data-evolution.enabled".to_string(),
                "true".to_string(),
            )]),
            "row-tracking.enabled",
        );
    }

    #[test]
    fn test_blob_schema_validation_requires_data_evolution() {
        let err = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("payload", DataType::Blob(BlobType::new()))
            .build()
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::ConfigInvalid { message } if message.contains("Data evolution config must enabled")),
            "blob columns should require data-evolution.enabled"
        );
    }

    #[test]
    fn test_blob_schema_validation_rejects_all_blob_columns() {
        let err = Schema::builder()
            .column("payload", DataType::Blob(BlobType::new()))
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true")
            .build()
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::ConfigInvalid { message } if message.contains("must have other normal columns")),
            "blob-only tables should be rejected"
        );
    }

    #[test]
    fn test_blob_schema_validation_rejects_blob_partition_keys() {
        let err = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("payload", DataType::Blob(BlobType::new()))
            .partition_keys(["payload"])
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true")
            .build()
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::ConfigInvalid { message } if message.contains("can not be part of partition keys")),
            "blob columns should be rejected as partition keys during schema validation"
        );
    }

    #[test]
    fn test_schema_validation_rejects_non_primitive_partition_key() {
        // A partition value is encoded into a directory path, so a partition key
        // must be primitive. Java validateOnlyContainPrimitiveType rejects ARRAY;
        // before this guard the partition-key column type was never checked.
        let err = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column(
                "tags",
                DataType::Array(ArrayType::new(DataType::Int(IntType::new()))),
            )
            .partition_keys(["tags"])
            .option("bucket", "1")
            .build()
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message } if message.contains("ARRAY") && message.contains("partition key")),
            "ARRAY partition key must be rejected, got {err:?}"
        );
    }

    #[test]
    fn test_schema_validation_rejects_non_primitive_primary_key() {
        // A key has no ordering when its type is a MAP; Java rejects it, and this
        // guard now covers more than the previous VECTOR-only check.
        let err = Schema::builder()
            .column(
                "k",
                DataType::Map(MapType::new(
                    DataType::Int(IntType::new()),
                    DataType::Int(IntType::new()),
                )),
            )
            .primary_key(["k"])
            .option("bucket", "1")
            .build()
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message } if message.contains("MAP") && message.contains("primary key")),
            "MAP primary key must be rejected, got {err:?}"
        );
    }

    #[test]
    fn test_variant_bucket_key_is_accepted() {
        // A bucket key only hashes a BinaryRow, which already encodes VARIANT, so
        // a VARIANT bucket key stays valid (Java's bucket check lists only
        // ARRAY/MULTISET/MAP/ROW). Primary/partition keys still reject VARIANT.
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("v", DataType::Variant(VariantType::new()))
            .option("bucket", "2")
            .option("bucket-key", "v")
            .build()
            .unwrap();
        assert_eq!(schema.fields().len(), 2);
    }

    #[test]
    fn test_schema_validation_rejects_non_primitive_bucket_key() {
        // Nested types still have no hash-key semantics as a bucket key; Java
        // rejects ARRAY/MULTISET/MAP/ROW there even though VARIANT is allowed.
        let err = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column(
                "tags",
                DataType::Array(ArrayType::new(DataType::Int(IntType::new()))),
            )
            .option("bucket", "2")
            .option("bucket-key", "tags")
            .build()
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message } if message.contains("ARRAY") && message.contains("bucket key")),
            "ARRAY bucket key must be rejected, got {err:?}"
        );
    }

    #[test]
    fn test_blob_schema_validation_accepts_valid_blob_table() {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("payload", DataType::Blob(BlobType::new()))
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true")
            .build()
            .unwrap();

        assert_eq!(schema.fields().len(), 2);
    }

    #[test]
    fn test_primary_key_managed_blob_does_not_require_data_evolution() {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("payload", DataType::Blob(BlobType::new()))
            .column(
                "payloads",
                DataType::Array(ArrayType::new(DataType::Blob(BlobType::new()))),
            )
            .primary_key(["id"])
            .option("bucket", "1")
            .build()
            .unwrap();
        assert_eq!(schema.primary_keys(), &["id"]);
        assert!(!CoreOptions::new(schema.options()).data_evolution_enabled());
    }

    #[test]
    fn test_primary_key_managed_blob_rejects_incompatible_write_modes() {
        for (option, value, expected) in [
            ("merge-engine", "aggregation", "merge engine"),
            ("changelog-producer", "input", "changelog-producer"),
            (
                "data-file.external-paths",
                "file:///tmp/external",
                "external-paths",
            ),
            ("pk-clustering-override", "true", "pk-clustering-override"),
        ] {
            let result = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("payload", DataType::Blob(BlobType::new()))
                .primary_key(["id"])
                .option("bucket", "1")
                .option(option, value)
                .build();
            assert!(
                matches!(result, Err(crate::Error::ConfigInvalid { ref message })
                    if message.contains(expected)),
                "expected '{option}={value}' to be rejected for {expected}, got {result:?}"
            );
        }
    }

    #[test]
    fn test_primary_key_managed_blob_rejects_key_and_ordering_fields() {
        let result = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("payload", DataType::Blob(BlobType::new()))
            .primary_key(["payload"])
            .option("bucket", "1")
            .build();
        assert!(
            matches!(result, Err(crate::Error::ConfigInvalid { ref message })
            if message.contains("Managed BLOB") && message.contains("primary keys"))
        );

        for (option, value, expected) in [
            ("bucket-key", "payload", "bucket keys"),
            ("sequence.field", "payload", "sequence fields"),
        ] {
            let result = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("payload", DataType::Blob(BlobType::new()))
                .primary_key(["id"])
                .option("bucket", "2")
                .option(option, value)
                .build();
            assert!(
                matches!(result, Err(crate::Error::ConfigInvalid { ref message })
                if message.contains("Managed BLOB") && message.contains(expected)),
                "expected {option} to reject managed BLOB values, got {result:?}"
            );
        }
    }

    #[test]
    fn test_blob_schema_validation_rejects_unsupported_nested_shapes_and_inline_options() {
        let nested = DataType::Row(RowType::new(vec![DataField::new(
            0,
            "inner".to_string(),
            DataType::Blob(BlobType::new()),
        )]));
        for field_type in [
            nested,
            DataType::Map(MapType::new(
                DataType::Blob(BlobType::new()),
                DataType::Int(IntType::new()),
            )),
            DataType::Array(ArrayType::new(DataType::Array(ArrayType::new(
                DataType::Blob(BlobType::new()),
            )))),
        ] {
            let result = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("payload", field_type)
                .primary_key(["id"])
                .option("bucket", "1")
                .build();
            assert!(
                matches!(result, Err(crate::Error::ConfigInvalid { ref message })
                if message.contains("unsupported nested BLOB")),
                "unsupported nesting should fail at schema validation: {result:?}"
            );
        }

        for option in [
            "blob-descriptor-field",
            "blob.stored-descriptor-fields",
            "blob-view-field",
        ] {
            let result = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column(
                    "payloads",
                    DataType::Array(ArrayType::new(DataType::Blob(BlobType::new()))),
                )
                .primary_key(["id"])
                .option("bucket", "1")
                .option(option, "payloads")
                .build();
            assert!(
                matches!(result, Err(crate::Error::ConfigInvalid { ref message })
                if message.contains("must be a BLOB field in table schema")),
                "{option} is scalar-only in Java: {result:?}"
            );
        }
    }

    #[test]
    fn missing_inline_blob_column_reports_the_declaring_option() {
        for option in ["blob-descriptor-field", "blob-view-field"] {
            let error = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .option(option, "missing")
                .build()
                .unwrap_err();
            assert!(error.to_string().contains(&format!(
                "Field 'missing' in '{option}' must be a BLOB field in table schema"
            )));
        }
    }

    #[test]
    fn missing_blob_field_takes_precedence_over_inline_options() {
        for (field_option, inline_option) in [
            ("blob-field", "blob-descriptor-field"),
            ("blob-field", "blob-view-field"),
            ("video-frame-field", "blob-view-field"),
        ] {
            let error = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .option(field_option, "missing")
                .option(inline_option, "missing")
                .build()
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("Field 'missing' in 'blob-field'"),
                "{field_option} and {inline_option}: {error}"
            );
        }
    }

    #[test]
    fn inline_blob_validation_precedes_video_frame_validation() {
        let error = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column(
                "frames",
                DataType::Array(ArrayType::new(DataType::Blob(BlobType::new()))),
            )
            .option("video-frame-field", "frames")
            .option("blob-view-field", "frames")
            .build()
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Field 'frames' in 'blob-view-field'"),
            "{error}"
        );
    }

    #[test]
    fn blob_field_option_promotes_binary_only_on_create() {
        let builder = || {
            let binary = DataType::VarBinary(crate::spec::VarBinaryType::new(128).unwrap());
            Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("payload", binary)
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
        };
        let schema = builder().option("blob-field", "payload").build().unwrap();
        assert!(matches!(schema.fields()[1].data_type(), DataType::Blob(_)));

        let table = TableSchema::new(0, &builder().build().unwrap());
        let set = crate::spec::SchemaChange::set_option("blob-field".into(), "payload".into());
        assert!(matches!(
            table.apply_changes(vec![set]),
            Err(crate::Error::ConfigInvalid { .. })
        ));
    }

    #[test]
    fn vector_comment_directive_preserves_dimension_and_description() {
        let array = DataType::Array(ArrayType::new(DataType::Float(FloatType::new())));
        let schema = Schema::builder()
            .field(
                DataField::new(0, "v".into(), array.clone())
                    .with_description(Some("__VECTOR_FIELD;3; original".into())),
            )
            .build()
            .unwrap();
        let table = TableSchema::new(0, &schema);
        assert!(matches!(table.fields()[0].data_type(), DataType::Vector(_)));
        assert_eq!(table.fields()[0].description(), Some("original"));
        let added = table
            .apply_changes(vec![crate::spec::SchemaChange::AddColumn {
                field_names: vec!["w".into()],
                data_type: array,
                comment: Some("__VECTOR_FIELD;5".into()),
                column_move: None,
            }])
            .unwrap();
        assert_eq!(added.options()["vector-field"], "v,w");
        assert!(added.fields()[1].description().is_none());
        let rename = crate::spec::SchemaChange::rename_column("v".into(), "embedding".into());
        assert!(matches!(
            added.apply_changes(vec![rename]),
            Err(crate::Error::ConfigInvalid { .. })
        ));
    }

    #[test]
    fn vector_field_prefers_literal_names_before_trimming() {
        let schema = Schema::builder()
            .column("v", vector_4f())
            .column("w", vector_4f())
            .column(" w", DataType::Int(IntType::new()))
            .option("vector-field", "v,  w")
            .build()
            .unwrap();
        assert_eq!(schema.options()["vector-field"], "v,w");
        let set = crate::spec::SchemaChange::set_option("vector-field".into(), "v, w".into());
        assert!(TableSchema::new(0, &schema)
            .apply_changes(vec![set])
            .is_err());
    }

    #[test]
    fn chained_aliases_cannot_leave_a_missing_primary_key() {
        use crate::spec::SchemaChange;
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .primary_key(vec!["id".to_string()])
            .option("bucket", "1")
            .build()
            .unwrap();
        let result = TableSchema::new(0, &schema).apply_changes(vec![
            SchemaChange::rename_column("id".into(), "tmp".into()),
            SchemaChange::rename_column("tmp".into(), "new_id".into()),
        ]);
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("should include all primary key"));
    }

    #[test]
    fn test_blob_comment_directive_promotes_column_and_strips_comment() {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column_with_description(
                "payload",
                DataType::VarBinary(
                    crate::spec::VarBinaryType::new(crate::spec::VarBinaryType::DEFAULT_LENGTH)
                        .unwrap(),
                ),
                Some("__BLOB_FIELD; payload bytes".to_string()),
            )
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true")
            .build()
            .unwrap();

        assert!(matches!(schema.fields()[1].data_type(), DataType::Blob(_)));
        assert_eq!(schema.fields()[1].description(), Some("payload bytes"));
        assert_eq!(
            schema.options().get("blob-field").map(String::as_str),
            Some("payload")
        );
    }

    #[test]
    fn test_blob_comment_directive_rejects_unknown_create_directive() {
        let err = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column_with_description(
                "payload",
                DataType::VarBinary(
                    crate::spec::VarBinaryType::new(crate::spec::VarBinaryType::DEFAULT_LENGTH)
                        .unwrap(),
                ),
                Some("__BLOB_FIEL; payload bytes".to_string()),
            )
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true")
            .build()
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::ConfigInvalid { message } if message.contains("Unsupported BLOB comment directive") && message.contains("__BLOB_FIEL")),
            "unknown __BLOB* comment directive should be rejected"
        );
    }

    #[test]
    fn test_blob_comment_directive_rejects_malformed_marker_separator() {
        let err = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column_with_description(
                "payload",
                DataType::VarBinary(
                    crate::spec::VarBinaryType::new(crate::spec::VarBinaryType::DEFAULT_LENGTH)
                        .unwrap(),
                ),
                Some("__BLOB_FIELD ; payload bytes".to_string()),
            )
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true")
            .build()
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::ConfigInvalid { message } if message.contains("Unsupported BLOB comment directive") && message.contains("__BLOB_FIELD ; payload bytes")),
            "BLOB directive marker should be followed immediately by ';'"
        );
    }

    #[test]
    fn test_blob_comment_directive_rejects_descriptor_view_conflict() {
        let err = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column_with_description(
                "preview",
                DataType::VarBinary(
                    crate::spec::VarBinaryType::new(crate::spec::VarBinaryType::DEFAULT_LENGTH)
                        .unwrap(),
                ),
                Some("__BLOB_VIEW_FIELD".to_string()),
            )
            .option("blob-descriptor-field", "preview")
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true")
            .build()
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::ConfigInvalid { message }
                if message.contains("preview")
                    && message.contains("blob-view-field")
                    && message.contains("blob-descriptor-field")),
            "field configured as both blob descriptor and blob view should be rejected"
        );
    }

    #[test]
    fn test_blob_comment_directive_add_column_updates_options() {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("thumb", DataType::Blob(BlobType::new()))
            .option("blob-descriptor-field", "thumb")
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true")
            .build()
            .unwrap();

        let schema = TableSchema::new(0, &schema)
            .apply_changes(vec![crate::spec::SchemaChange::AddColumn {
                field_names: vec!["preview".to_string()],
                data_type: DataType::VarBinary(
                    crate::spec::VarBinaryType::new(crate::spec::VarBinaryType::DEFAULT_LENGTH)
                        .unwrap(),
                ),
                comment: Some("__BLOB_DESCRIPTOR_FIELD; preview descriptor".to_string()),
                column_move: None,
            }])
            .unwrap();

        let preview = schema
            .fields()
            .iter()
            .find(|field| field.name() == "preview")
            .unwrap();
        assert!(matches!(preview.data_type(), DataType::Blob(_)));
        assert_eq!(preview.description(), Some("preview descriptor"));
        assert_eq!(
            schema
                .options()
                .get("blob-descriptor-field")
                .map(String::as_str),
            Some("thumb,preview")
        );
    }

    #[test]
    fn blob_descriptor_fallback_survives_column_directives_and_drop() {
        for canonical in [None, Some(""), Some("thumb")] {
            let mut builder = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("thumb", DataType::Blob(BlobType::new()))
                .option("blob.stored-descriptor-fields", "thumb")
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true");
            if let Some(value) = canonical {
                builder = builder.option("blob-descriptor-field", value);
            }
            let original = TableSchema::new(0, &builder.build().unwrap());
            let schema = original
                .apply_changes(vec![crate::spec::SchemaChange::AddColumn {
                    field_names: vec!["preview".into()],
                    data_type: DataType::Blob(BlobType::new()),
                    comment: Some("__BLOB_DESCRIPTOR_FIELD".into()),
                    column_move: None,
                }])
                .unwrap();
            assert_eq!(
                schema.core_options().blob_descriptor_fields(),
                HashSet::from(["thumb".into(), "preview".into()])
            );
            if canonical != Some("thumb") {
                assert!(!schema
                    .options()
                    .contains_key("blob.stored-descriptor-fields"));
            }
            let schema = schema
                .apply_changes(vec![crate::spec::SchemaChange::drop_column("thumb".into())])
                .unwrap();
            assert_eq!(
                schema.core_options().blob_descriptor_fields(),
                HashSet::from(["preview".into()])
            );
            assert!(!schema
                .options()
                .contains_key("blob.stored-descriptor-fields"));
            assert_eq!(original.fields()[1].name(), "thumb");
            assert_eq!(
                original
                    .options()
                    .get("blob.stored-descriptor-fields")
                    .unwrap(),
                "thumb"
            );
        }
    }

    #[test]
    fn blob_descriptor_fallback_promotes_binary_and_rejects_keys() {
        let builder = || {
            Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column(
                    "payload",
                    DataType::VarBinary(
                        crate::spec::VarBinaryType::new(crate::spec::VarBinaryType::DEFAULT_LENGTH)
                            .unwrap(),
                    ),
                )
                .option("blob.stored-descriptor-fields", "payload")
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
        };
        assert!(matches!(
            builder().build().unwrap().fields()[1].data_type(),
            DataType::Blob(_)
        ));
        let error = builder().partition_keys(["payload"]).build().unwrap_err();
        assert!(error.to_string().contains("partition keys"), "{error}");
    }

    #[test]
    fn dropping_unrelated_blob_keeps_empty_descriptor_override() {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("keep", DataType::Blob(BlobType::new()))
            .column("drop", DataType::Blob(BlobType::new()))
            .option("blob-descriptor-field", "")
            .option("blob.stored-descriptor-fields", "keep")
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true")
            .build()
            .unwrap();
        let changed = TableSchema::new(0, &schema)
            .apply_changes(vec![crate::spec::SchemaChange::drop_column("drop".into())])
            .unwrap();
        assert_eq!(changed.options().get("blob-descriptor-field").unwrap(), "");
        assert!(changed.core_options().blob_descriptor_fields().is_empty());
    }

    #[test]
    fn test_blob_comment_directive_rejects_unknown_add_column_directive() {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true")
            .build()
            .unwrap();

        let err = TableSchema::new(0, &schema)
            .apply_changes(vec![crate::spec::SchemaChange::AddColumn {
                field_names: vec!["preview".to_string()],
                data_type: DataType::VarBinary(
                    crate::spec::VarBinaryType::new(crate::spec::VarBinaryType::DEFAULT_LENGTH)
                        .unwrap(),
                ),
                comment: Some("__BLOB_UNKNOWN; preview descriptor".to_string()),
                column_move: None,
            }])
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::ConfigInvalid { message } if message.contains("Unsupported BLOB comment directive") && message.contains("__BLOB_UNKNOWN")),
            "unknown __BLOB* add-column directive should be rejected"
        );
    }

    #[test]
    fn test_blob_field_option_rejects_non_binary_column() {
        let err = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("payload", DataType::Int(IntType::new()))
            .option("blob-field", "payload")
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true")
            .build()
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::ConfigInvalid { message } if message.contains("non-binary column")),
            "blob-field on a non-binary column should be rejected"
        );
    }

    #[test]
    fn test_partial_update_schema_validation_rejects_unsupported_options() {
        for (key, value) in [
            ("fields.value.ignore-delete", "true"),
            ("fields.value.sequence-group", "g1"),
            ("fields.default-aggregate-function", "last_non_null"),
        ] {
            let err = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("merge-engine", "partial-update")
                .option(key, value)
                .build()
                .unwrap_err();

            assert!(
                matches!(err, crate::Error::ConfigInvalid { ref message } if message.contains(key)),
                "partial-update create-time validation should reject '{key}', got {err:?}"
            );
        }
    }

    #[test]
    fn test_partial_update_schema_validation_accepts_ignore_delete_options() {
        for (key, value) in [
            ("ignore-delete", "true"),
            ("ignore-delete", "false"),
            ("partial-update.ignore-delete", "true"),
            ("partial-update.ignore-delete", "false"),
        ] {
            let schema = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("merge-engine", "partial-update")
                .option(key, value)
                .build()
                .unwrap();

            assert_eq!(schema.options().get(key).map(String::as_str), Some(value));
        }
    }

    #[test]
    fn test_aggregation_schema_validation_accepts_basic_options() {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .column("tags", DataType::VarChar(VarCharType::string_type()))
            .primary_key(["id"])
            .option("merge-engine", "aggregation")
            .option("fields.value.aggregate-function", "sum")
            .option("fields.tags.aggregate-function", "listagg")
            .option("fields.tags.list-agg-delimiter", ";")
            .option("fields.default-aggregate-function", "last_non_null_value")
            .build()
            .unwrap();

        assert_eq!(schema.fields().len(), 3);
    }

    #[test]
    fn test_aggregation_schema_validation_rejects_unsupported_options() {
        for (key, value) in [
            ("aggregation.ignore-delete", "true"),
            ("fields.value.ignore-delete", "true"),
            ("fields.value.sequence-group", "g1"),
        ] {
            let err = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("merge-engine", "aggregation")
                .option(key, value)
                .build()
                .unwrap_err();

            assert!(
                matches!(err, crate::Error::ConfigInvalid { ref message } if message.contains(key)),
                "aggregation create-time validation should reject '{key}', got {err:?}"
            );
        }
    }

    #[test]
    fn test_aggregation_schema_validation_rejects_unknown_field() {
        let err = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("amount", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("merge-engine", "aggregation")
            // typo: `amout` instead of `amount`
            .option("fields.amout.aggregate-function", "sum")
            .build()
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("amout") && message.contains("amount")),
            "expected unknown-field rejection at CREATE TABLE, got {err:?}"
        );
    }

    #[test]
    fn test_aggregation_schema_validation_rejects_unknown_function() {
        let err = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("amount", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("merge-engine", "aggregation")
            .option("fields.amount.aggregate-function", "sume")
            .build()
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("sume")),
            "expected unknown-function rejection at CREATE TABLE, got {err:?}"
        );
    }

    #[test]
    fn test_aggregation_schema_validation_rejects_incompatible_function_type() {
        let err = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("tag", DataType::VarChar(VarCharType::new(255).unwrap()))
            .primary_key(["id"])
            .option("merge-engine", "aggregation")
            // sum on a VarChar column
            .option("fields.tag.aggregate-function", "sum")
            .build()
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("sum") && message.contains("tag")),
            "expected incompatible-type rejection at CREATE TABLE, got {err:?}"
        );
    }

    #[test]
    fn test_first_row_schema_validation_accepts_supported_changelog_producers() {
        for producer in ["none", "lookup"] {
            Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("merge-engine", "first-row")
                .option("changelog-producer", producer)
                .build()
                .unwrap();
        }
    }

    #[test]
    fn test_first_row_schema_validation_rejects_incompatible_changelog_producers() {
        for producer in ["input", "full-compaction"] {
            let err = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("merge-engine", "first-row")
                .option("changelog-producer", producer)
                .build()
                .unwrap_err();

            assert!(
                matches!(err, crate::Error::ConfigInvalid { ref message }
                    if message.contains("merge-engine=first-row")
                        && message.contains("changelog-producer")
                        && message.contains(producer)),
                "first-row should reject changelog-producer={producer}, got {err:?}"
            );
        }
    }

    #[test]
    fn test_first_row_apply_changes_rejects_incompatible_changelog_producers() {
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("merge-engine", "first-row")
                .option("changelog-producer", "lookup")
                .build()
                .unwrap(),
        );

        for producer in ["input", "full-compaction"] {
            let err = table_schema
                .apply_changes(vec![crate::spec::SchemaChange::set_option(
                    "changelog-producer".to_string(),
                    producer.to_string(),
                )])
                .unwrap_err();

            assert!(
                matches!(err, crate::Error::ConfigInvalid { ref message }
                    if message.contains("merge-engine=first-row")
                        && message.contains("changelog-producer")
                        && message.contains(producer)),
                "first-row alter should reject changelog-producer={producer}, got {err:?}"
            );
        }
    }

    #[test]
    fn test_first_row_apply_changes_validates_final_options() {
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("changelog-producer", "input")
                .build()
                .unwrap(),
        );

        let err = table_schema
            .apply_changes(vec![crate::spec::SchemaChange::set_option(
                "merge-engine".to_string(),
                "first-row".to_string(),
            )])
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("merge-engine=first-row")
                    && message.contains("changelog-producer")
                    && message.contains("input")),
            "first-row alter should reject incompatible final options, got {err:?}"
        );

        let new_schema = table_schema
            .apply_changes(vec![
                crate::spec::SchemaChange::set_option(
                    "merge-engine".to_string(),
                    "first-row".to_string(),
                ),
                crate::spec::SchemaChange::set_option(
                    "changelog-producer".to_string(),
                    "lookup".to_string(),
                ),
            ])
            .unwrap();

        assert_eq!(
            new_schema.options().get("merge-engine").map(String::as_str),
            Some("first-row")
        );
        assert_eq!(
            new_schema
                .options()
                .get("changelog-producer")
                .map(String::as_str),
            Some("lookup")
        );
    }

    #[test]
    fn test_deletion_vector_schema_validation_accepts_supported_changelog_producers() {
        for producer in ["none", "input", "lookup"] {
            Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("deletion-vectors.enabled", "true")
                .option("changelog-producer", producer)
                .build()
                .unwrap();
        }
    }

    fn pk_with_deletion_vectors() -> SchemaBuilder {
        Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("deletion-vectors.enabled", "true")
    }

    #[test]
    fn first_row_deletion_vectors_require_clustering_override() {
        let builder = || pk_with_deletion_vectors().option("merge-engine", "first-row");
        assert_config_invalid(builder().build(), "does not need deletion vectors");
        let clustered = || builder().option("pk-clustering-override", "true");
        assert_config_invalid(clustered().build(), "clustering.columns");
        let valid = || clustered().option("clustering.columns", "value");
        valid().build().unwrap();
        assert_config_invalid(
            valid().option("clustering.incremental", "true").build(),
            "incremental clustering",
        );
        for key in ["clustering.incremental", "deletion-vectors.enabled"] {
            assert_config_invalid(valid().option(key, "tru").build(), key);
        }
        for (key, value) in [
            ("changelog-producer", "lookup"),
            ("record-level.expire-time", "1 d"),
        ] {
            assert!(valid()
                .option(key, value)
                .build()
                .unwrap_err()
                .to_string()
                .contains("pk-clustering-override"));
        }
    }

    #[test]
    fn pk_clustering_legacy_columns_survive_add_column() {
        let builder = || {
            pk_with_deletion_vectors()
                .option("pk-clustering-override", "true")
                .option("sink.clustering.by-columns", "value")
        };
        let schema = builder().build().unwrap();
        let altered = TableSchema::new(0, &schema)
            .apply_changes(vec![crate::spec::SchemaChange::add_column(
                "extra".into(),
                DataType::Int(IntType::new()),
            )])
            .unwrap();
        assert_eq!(altered.options(), schema.options());

        assert_config_invalid(
            builder().option("pk-clustering-override", "1").build(),
            "pk-clustering-override",
        );
        for value in ["", ",,"] {
            assert_config_invalid(
                builder().option("clustering.columns", value).build(),
                "without 'clustering.columns'",
            );
        }
    }

    #[test]
    fn pk_clustering_override_checks_bucketed_incremental_clustering() {
        let builder = || {
            Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .option("merge-engine", "first-row")
                .option("pk-clustering-override", "true")
                .option("sink.clustering.by-columns", "id")
                .option("clustering.incremental", "true")
                .option("bucket", "2")
                .option("bucket-key", "id")
        };
        assert_config_invalid(builder().build(), "bucket-append-ordered");
        let unordered = || builder().option("bucket-append-ordered", "false");
        unordered().build().unwrap();
        assert_config_invalid(
            unordered()
                .option("deletion-vectors.enabled", "true")
                .build(),
            "deletion-vectors",
        );
    }

    #[test]
    fn pk_clustering_rejects_geospatial_columns() {
        use crate::spec::{GeographyType, GeometryType};

        let builder = || {
            let geography = DataType::Geography(GeographyType::default());
            pk_with_deletion_vectors()
                .column("g", DataType::Geometry(GeometryType::default()))
                .column("items", DataType::Array(ArrayType::new(geography)))
                .option("merge-engine", "first-row")
                .option("pk-clustering-override", "true")
        };
        for (key, columns) in [
            ("clustering.columns", "id, g,"),
            ("sink.clustering.by-columns", " items "),
        ] {
            assert_config_invalid(builder().option(key, columns).build(), "clustering columns");
        }
        builder()
            .option("clustering.columns", "id")
            .option("sink.clustering.by-columns", "g")
            .build()
            .unwrap();
    }

    #[test]
    fn test_deletion_vector_merge_on_read_is_ignored_without_deletion_vectors() {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("deletion-vectors.merge-on-read", "true")
            .build()
            .unwrap();
        assert_eq!(
            schema
                .options()
                .get("deletion-vectors.merge-on-read")
                .map(String::as_str),
            Some("true")
        );

        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .build()
                .unwrap(),
        );
        let changed = table_schema
            .apply_changes(vec![crate::spec::SchemaChange::set_option(
                "deletion-vectors.merge-on-read".to_string(),
                "true".to_string(),
            )])
            .unwrap();
        assert_eq!(
            changed
                .options()
                .get("deletion-vectors.merge-on-read")
                .map(String::as_str),
            Some("true")
        );
    }

    #[test]
    fn test_deletion_vector_schema_validation_rejects_incompatible_changelog_producers() {
        for (producer, expected_message) in [
            ("full-compaction", "NONE/INPUT/LOOKUP"),
            ("unknown", "Unsupported changelog-producer"),
        ] {
            assert_config_invalid(
                Schema::builder()
                    .column("id", DataType::Int(IntType::new()))
                    .column("value", DataType::Int(IntType::new()))
                    .primary_key(["id"])
                    .option("deletion-vectors.enabled", "true")
                    .option("changelog-producer", producer)
                    .build(),
                expected_message,
            );
        }
    }

    #[test]
    fn test_deletion_vector_apply_changes_rejects_incompatible_changelog_producers() {
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("deletion-vectors.enabled", "true")
                .build()
                .unwrap(),
        );

        for (producer, expected_message) in [
            ("full-compaction", "NONE/INPUT/LOOKUP"),
            ("unknown", "Unsupported changelog-producer"),
        ] {
            assert_config_invalid(
                table_schema.apply_changes(vec![crate::spec::SchemaChange::set_option(
                    "changelog-producer".to_string(),
                    producer.to_string(),
                )]),
                expected_message,
            );
        }
    }

    #[test]
    fn test_create_schema_rejects_changelog_producer_without_primary_keys() {
        // Java `validateTableSchema` rejects any non-NONE producer on an append
        // table: there is no merge step, so no changelog can ever be produced.
        for producer in ["input", "full-compaction", "lookup"] {
            assert_config_invalid(
                Schema::builder()
                    .column("id", DataType::Int(IntType::new()))
                    .column("value", DataType::Int(IntType::new()))
                    .option("changelog-producer", producer)
                    .build(),
                "on table without primary keys",
            );
        }
    }

    #[test]
    fn test_create_schema_accepts_changelog_producer_none_without_primary_keys() {
        // Only a non-NONE producer is rejected; an append table may still spell
        // the default out explicitly.
        for producer in ["none", "NONE"] {
            Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .option("changelog-producer", producer)
                .build()
                .unwrap();
        }
    }

    #[test]
    fn test_alter_set_changelog_producer_without_primary_keys_rejected() {
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .build()
                .unwrap(),
        );

        assert_config_invalid(
            table_schema.apply_changes(vec![crate::spec::SchemaChange::set_option(
                "changelog-producer".to_string(),
                "input".to_string(),
            )]),
            "on table without primary keys",
        );
    }

    #[test]
    fn test_create_schema_rejects_read_sequence_number_without_primary_keys() {
        // Java `validateChangelogReadSequenceNumber`: the sequence number lives in
        // the merge key, so an append table has no such column to project.
        for value in ["true", "TRUE"] {
            assert_config_invalid(
                Schema::builder()
                    .column("id", DataType::Int(IntType::new()))
                    .column("value", DataType::Int(IntType::new()))
                    .option("table-read.sequence-number.enabled", value)
                    .build(),
                "non-primary-key table",
            );
        }
    }

    #[test]
    fn test_create_schema_accepts_read_sequence_number_with_primary_keys() {
        // Guard against over-rejecting: a primary-key table may enable it, and an
        // append table may still spell the default out explicitly.
        Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("table-read.sequence-number.enabled", "true")
            .build()
            .unwrap();

        Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .option("table-read.sequence-number.enabled", "false")
            .build()
            .unwrap();
    }

    #[test]
    fn test_alter_set_read_sequence_number_without_primary_keys_rejected() {
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .build()
                .unwrap(),
        );

        assert_config_invalid(
            table_schema.apply_changes(vec![crate::spec::SchemaChange::set_option(
                "table-read.sequence-number.enabled".to_string(),
                "true".to_string(),
            )]),
            "non-primary-key table",
        );
    }

    fn cast_test_schema(options: &[(&str, &str)]) -> TableSchema {
        let mut builder = Schema::builder()
            .column("a", DataType::Int(IntType::new()))
            .column("b", DataType::BigInt(crate::spec::BigIntType::new()))
            .column(
                "d",
                DataType::Timestamp(crate::spec::TimestampType::new(3).unwrap()),
            );
        for (key, value) in options {
            builder = builder.option(*key, *value);
        }
        TableSchema::new(0, &builder.build().unwrap())
    }

    #[test]
    fn alter_collection_types_cannot_replace_row_ids_or_change_time_precision() {
        use crate::spec::{SchemaChange, TimeType};

        let rows = |id| {
            DataType::Array(ArrayType::new(DataType::Row(RowType::new(vec![
                DataField::new(id, "x".into(), DataType::Int(IntType::new())),
            ]))))
        };
        let times = |precision| {
            DataType::Map(MapType::new(
                DataType::Int(IntType::new()),
                DataType::Time(TimeType::new(precision).unwrap()),
            ))
        };
        let schema = Schema::builder()
            .column("rows", rows(1))
            .column("times", times(0))
            .build()
            .unwrap();
        let table = TableSchema::new(0, &schema);
        for (name, target) in [("rows", rows(9)), ("times", times(3))] {
            let change = SchemaChange::update_column_type(name.into(), target);
            assert!(
                matches!(
                    table.apply_changes(vec![change]),
                    Err(crate::Error::Unsupported { .. })
                ),
                "{name}"
            );
        }
    }

    #[test]
    fn nested_alter_matches_java_scalar_cast_matrix() {
        // SchemaManager.generateTableSchema for v.n with explicit casting
        // enabled and disabled. Targets follow the same order as the sources.
        // i = implicit, e = explicit only, - = no conversion.
        let cases = [
            ("BOOLEAN", "-eeeeeeeeee---------"),
            ("TINYINT", "eiiiiiiieee---------"),
            ("SMALLINT", "eeiiiiiieee---------"),
            ("INT", "eeeiiiiieee-----eeee"),
            ("BIGINT", "eeeeiiiieee-----eeee"),
            ("FLOAT", "-eeeeiiieee---------"),
            ("DOUBLE", "-eeeeeiieee---------"),
            ("DECIMAL(12,3)", "-eeeeiiieee---------"),
            ("STRING", "eeeeeeeeieieeeeeeeee"),
            ("CHAR(8)", "eeeeeeeeiiieeeeeeeee"),
            ("VARCHAR(8)", "eeeeeeeeieieeeeeeeee"),
            ("BINARY(8)", "--------eeeiii------"),
            ("VARBINARY(32)", "--------eeeeii------"),
            ("BYTES", "--------eeeeii------"),
            ("DATE", "--------eee-----eeee"),
            ("TIME(3)", "--------eee-----eeee"),
            ("TIMESTAMP(3)", "---ee---eee---iiiiii"),
            ("TIMESTAMP(6)", "---ee---eee---iiiiii"),
            ("TIMESTAMP(3) WITH LOCAL TIME ZONE", "---ee---eee---eeiiii"),
            ("TIMESTAMP(6) WITH LOCAL TIME ZONE", "---ee---eee---eeiiii"),
        ];
        let types = cases
            .map(|(name, _)| serde_json::from_value::<DataType>(serde_json::json!(name)).unwrap());
        for (from, (_, expected)) in types.iter().zip(cases) {
            assert_eq!(expected.len(), types.len());
            for disabled in [false, true] {
                let row = DataType::Row(RowType::new(vec![DataField::new(
                    1,
                    "n".into(),
                    from.clone(),
                )]));
                let schema = Schema::builder()
                    .column("v", row)
                    .option(
                        "disable-explicit-type-casting",
                        if disabled { "TRUE" } else { "false" },
                    )
                    .build()
                    .unwrap();
                let table = TableSchema::new(0, &schema);
                for (to, rule) in types.iter().zip(expected.bytes()) {
                    let change = crate::spec::SchemaChange::UpdateColumnType {
                        field_names: vec!["v".into(), "n".into()],
                        new_data_type: to.clone(),
                        keep_nullability: false,
                    };
                    let result = table.apply_changes(vec![change]);
                    assert_eq!(
                        result.is_ok(),
                        rule == b'i' || !disabled && rule == b'e',
                        "{from} -> {to}, disable-explicit-type-casting={disabled}: {result:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn test_apply_changes_update_column_type_cast_compatibility() {
        let mut table_schema = cast_test_schema(&[]);
        table_schema.fields[0] = table_schema.fields[0]
            .clone()
            .with_description(Some("stored value".into()))
            .with_default_value(Some("7".into()));

        // Implicit widening.
        let new_schema = table_schema
            .apply_changes(vec![crate::spec::SchemaChange::update_column_type(
                "a".to_string(),
                DataType::BigInt(crate::spec::BigIntType::new()),
            )])
            .unwrap();
        assert!(matches!(
            new_schema.fields()[0].data_type(),
            DataType::BigInt(_)
        ));
        assert_eq!(new_schema.fields()[0].description(), Some("stored value"));
        assert_eq!(new_schema.fields()[0].default_value(), Some("7"));

        // Narrowing is an explicit cast, allowed by default.
        let new_schema = table_schema
            .apply_changes(vec![crate::spec::SchemaChange::update_column_type(
                "b".to_string(),
                DataType::Int(IntType::new()),
            )])
            .unwrap();
        assert!(matches!(
            new_schema.fields()[1].data_type(),
            DataType::Int(_)
        ));

        // Unsupported conversions are rejected before committing the schema.
        for new_type in [
            DataType::Array(ArrayType::new(DataType::Int(IntType::new()))),
            DataType::Boolean(crate::spec::BooleanType::new()),
        ] {
            let err = table_schema
                .apply_changes(vec![crate::spec::SchemaChange::update_column_type(
                    "d".to_string(),
                    new_type,
                )])
                .unwrap_err();
            assert!(
                matches!(err, crate::Error::Unsupported { ref message }
                    if message.contains("cannot be converted") && message.contains('d')),
                "expected cast rejection, got {err:?}"
            );
        }
    }

    #[test]
    fn test_apply_changes_update_column_type_respects_disable_explicit_casting() {
        let table_schema = cast_test_schema(&[("disable-explicit-type-casting", "true")]);

        let err = table_schema
            .apply_changes(vec![crate::spec::SchemaChange::update_column_type(
                "b".to_string(),
                DataType::Int(IntType::new()),
            )])
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::Unsupported { ref message }
                if message.contains("cannot be converted")),
            "narrowing should be rejected when explicit casting is disabled, got {err:?}"
        );

        // Implicit widening is still allowed.
        table_schema
            .apply_changes(vec![crate::spec::SchemaChange::update_column_type(
                "a".to_string(),
                DataType::BigInt(crate::spec::BigIntType::new()),
            )])
            .unwrap();
    }

    #[test]
    fn test_apply_changes_update_column_type_rejects_blob() {
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("payload", DataType::Blob(BlobType::new()))
                .column(
                    "payloads",
                    DataType::Array(ArrayType::new(DataType::Blob(BlobType::new()))),
                )
                .column(
                    "by_id",
                    DataType::Map(MapType::new(
                        DataType::Int(IntType::new()),
                        DataType::Blob(BlobType::new()),
                    )),
                )
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap(),
        );

        for (column, new_type) in [
            (
                "payload",
                DataType::VarChar(crate::spec::VarCharType::new(10).unwrap()),
            ),
            ("id", DataType::Blob(BlobType::new())),
            (
                "payloads",
                DataType::Array(ArrayType::new(DataType::VarBinary(
                    crate::spec::VarBinaryType::new(10).unwrap(),
                ))),
            ),
            (
                "id",
                DataType::Array(ArrayType::new(DataType::Blob(BlobType::new()))),
            ),
        ] {
            let err = table_schema
                .apply_changes(vec![crate::spec::SchemaChange::update_column_type(
                    column.to_string(),
                    new_type,
                )])
                .unwrap_err();
            assert!(
                matches!(err, crate::Error::Unsupported { ref message }
                    if message.contains("involving BLOB") && message.contains(column)),
                "expected BLOB type-change rejection for {column}, got {err:?}"
            );
        }
        for (column, step) in [("payloads", "element"), ("by_id", "value")] {
            let change = crate::spec::SchemaChange::UpdateColumnType {
                field_names: vec![column.into(), step.into()],
                new_data_type: DataType::VarChar(VarCharType::string_type()),
                keep_nullability: false,
            };
            assert!(matches!(table_schema.apply_changes(vec![change]),
                Err(crate::Error::Unsupported { message }) if message.contains(&format!("{column}.{step}"))
            ));
        }
    }

    #[test]
    fn test_apply_changes_rejects_blob_column_rename() {
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("payload", DataType::Blob(BlobType::new()))
                .column(
                    "payloads",
                    DataType::Array(ArrayType::new(DataType::Blob(BlobType::new()))),
                )
                .option("data-evolution.enabled", "true")
                .option("row-tracking.enabled", "true")
                .build()
                .unwrap(),
        );

        for column in ["payload", "payloads"] {
            let err = table_schema
                .apply_changes(vec![crate::spec::SchemaChange::rename_column(
                    column.to_string(),
                    format!("renamed_{column}"),
                )])
                .unwrap_err();
            assert!(
                matches!(err, crate::Error::Unsupported { ref message }
                    if message == &format!("Cannot rename BLOB column: [{column}]")),
                "expected BLOB rename rejection for {column}, got {err:?}"
            );
        }
    }

    #[test]
    fn test_apply_changes_nullable_to_not_null_guard() {
        let table_schema = cast_test_schema(&[]);
        let not_null_int = DataType::Int(IntType::new())
            .copy_with_nullable(false)
            .unwrap();

        // Both nullability change paths are rejected by default.
        let changes: Vec<crate::spec::SchemaChange> = vec![
            crate::spec::SchemaChange::update_column_nullability("a".to_string(), false),
            crate::spec::SchemaChange::update_column_type("a".to_string(), not_null_int.clone()),
        ];
        for change in changes {
            let err = table_schema.apply_changes(vec![change]).unwrap_err();
            assert!(
                matches!(err, crate::Error::Unsupported { ref message }
                    if message.contains("nullable to non nullable")),
                "expected null-to-not-null rejection, got {err:?}"
            );
        }

        // Allowed when explicitly enabled via table option.
        let table_schema = cast_test_schema(&[("alter-column-null-to-not-null.disabled", "false")]);
        let new_schema = table_schema
            .apply_changes(vec![crate::spec::SchemaChange::update_column_nullability(
                "a".to_string(),
                false,
            )])
            .unwrap();
        assert!(!new_schema.fields()[0].data_type().is_nullable());
        let new_schema = table_schema
            .apply_changes(vec![crate::spec::SchemaChange::update_column_type(
                "a".to_string(),
                not_null_int,
            )])
            .unwrap();
        assert!(!new_schema.fields()[0].data_type().is_nullable());
    }

    #[test]
    fn test_apply_changes_revalidates_blob_fields() {
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .build()
                .unwrap(),
        );

        let err = table_schema
            .apply_changes(vec![crate::spec::SchemaChange::add_column(
                "payload".to_string(),
                DataType::Blob(BlobType::new()),
            )])
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("Data evolution config must enabled")),
            "adding a BLOB column without data-evolution.enabled should fail, got {err:?}"
        );

        // Enabling data evolution in the same alter makes the final schema valid.
        let new_schema = table_schema
            .apply_changes(vec![
                crate::spec::SchemaChange::set_option(
                    "data-evolution.enabled".to_string(),
                    "true".to_string(),
                ),
                crate::spec::SchemaChange::set_option(
                    "row-tracking.enabled".to_string(),
                    "true".to_string(),
                ),
                crate::spec::SchemaChange::add_column(
                    "payload".to_string(),
                    DataType::Blob(BlobType::new()),
                ),
            ])
            .unwrap();
        assert_eq!(new_schema.fields().len(), 2);
    }

    fn vector_4f() -> DataType {
        DataType::Vector(VectorType::try_new(true, 4, DataType::Float(FloatType::new())).unwrap())
    }

    // Build a raw TableSchema without going through Schema::build validation,
    // so we can exercise validate_resolved_structure against malformed input.
    fn raw_table_schema(
        fields: Vec<DataField>,
        partition_keys: Vec<String>,
        primary_keys: Vec<String>,
    ) -> TableSchema {
        let highest_field_id = TableSchema::current_highest_field_id(&fields);
        TableSchema {
            version: TableSchema::CURRENT_VERSION,
            id: 0,
            fields,
            highest_field_id,
            partition_keys,
            primary_keys,
            options: HashMap::new(),
            comment: None,
            time_millis: 0,
        }
    }

    #[test]
    fn test_validate_resolved_structure_accepts_valid_schema() {
        let schema = raw_table_schema(
            vec![
                DataField::new(0, "id".to_string(), DataType::Int(IntType::new())),
                DataField::new(1, "name".to_string(), DataType::Int(IntType::new())),
            ],
            vec![],
            vec!["id".to_string()],
        );
        assert!(schema.validate_resolved_structure().is_ok());
    }

    #[test]
    fn test_validate_resolved_structure_rejects_missing_primary_key() {
        let schema = raw_table_schema(
            vec![DataField::new(
                0,
                "id".to_string(),
                DataType::Int(IntType::new()),
            )],
            vec![],
            vec!["missing".to_string()],
        );
        let err = schema.validate_resolved_structure().unwrap_err();
        assert!(
            matches!(err, crate::Error::ConfigInvalid { .. }),
            "missing PK column should be rejected, got {err:?}"
        );
    }

    #[test]
    fn test_validate_resolved_structure_rejects_missing_partition_key() {
        let schema = raw_table_schema(
            vec![DataField::new(
                0,
                "id".to_string(),
                DataType::Int(IntType::new()),
            )],
            vec!["missing".to_string()],
            vec![],
        );
        let err = schema.validate_resolved_structure().unwrap_err();
        assert!(
            matches!(err, crate::Error::ConfigInvalid { .. }),
            "missing partition column should be rejected, got {err:?}"
        );
    }

    #[test]
    fn test_validate_resolved_structure_rejects_duplicate_field_names() {
        let schema = raw_table_schema(
            vec![
                DataField::new(0, "id".to_string(), DataType::Int(IntType::new())),
                DataField::new(1, "id".to_string(), DataType::Int(IntType::new())),
            ],
            vec![],
            vec![],
        );
        let err = schema.validate_resolved_structure().unwrap_err();
        assert!(
            matches!(err, crate::Error::ConfigInvalid { .. }),
            "duplicate field names should be rejected, got {err:?}"
        );
    }

    #[test]
    fn test_validate_resolved_structure_rejects_duplicate_field_ids() {
        let schema = raw_table_schema(
            vec![
                DataField::new(0, "id".to_string(), DataType::Int(IntType::new())),
                DataField::new(0, "name".to_string(), DataType::Int(IntType::new())),
            ],
            vec![],
            vec![],
        );
        let err = schema.validate_resolved_structure().unwrap_err();
        assert!(
            matches!(err, crate::Error::DataInvalid { .. }),
            "duplicate field ids should be rejected, got {err:?}"
        );
    }

    #[test]
    fn test_validate_resolved_structure_rejects_partition_only_primary_key() {
        // PK == partition columns: the read path selects the KV/merge path from
        // the raw primary keys but feeds the reader the trimmed keys (empty),
        // which panics on a zero-column key. Must be rejected up front.
        let schema = raw_table_schema(
            vec![
                DataField::new(0, "p".to_string(), DataType::Int(IntType::new())),
                DataField::new(1, "v".to_string(), DataType::Int(IntType::new())),
            ],
            vec!["p".to_string()],
            vec!["p".to_string()],
        );
        let err = schema.validate_resolved_structure().unwrap_err();
        assert!(
            matches!(err, crate::Error::ConfigInvalid { .. }),
            "partition-only primary key should be rejected, got {err:?}"
        );
    }

    #[test]
    fn test_validate_resolved_structure_rejects_reserved_field_name() {
        for reserved in [
            "_ROW_ID",
            "_SEQUENCE_NUMBER",
            "_VALUE_KIND",
            "_LEVEL",
            "_KEY_x",
        ] {
            let schema = raw_table_schema(
                vec![
                    DataField::new(0, "id".to_string(), DataType::Int(IntType::new())),
                    DataField::new(1, reserved.to_string(), DataType::Int(IntType::new())),
                ],
                vec![],
                vec![],
            );
            let err = schema.validate_resolved_structure().unwrap_err();
            assert!(
                matches!(err, crate::Error::ConfigInvalid { .. }),
                "reserved field name {reserved:?} should be rejected, got {err:?}"
            );
        }
    }

    #[test]
    fn test_validate_resolved_structure_rejects_reserved_field_id() {
        let schema = raw_table_schema(
            vec![DataField::new(
                i32::MAX / 2,
                "id".to_string(),
                DataType::Int(IntType::new()),
            )],
            vec![],
            vec![],
        );
        let err = schema.validate_resolved_structure().unwrap_err();
        assert!(
            matches!(err, crate::Error::DataInvalid { .. }),
            "reserved system field id should be rejected, got {err:?}"
        );
    }

    #[test]
    fn test_vector_rejected_as_primary_key() {
        let err = Schema::builder()
            .column("id", vector_4f())
            .column("name", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .build()
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("primary key") && message.contains("VECTOR")),
            "VECTOR primary key should be rejected, got {err:?}"
        );
    }

    #[test]
    fn test_vector_rejected_as_explicit_bucket_key() {
        let err = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("embedding", vector_4f())
            .option(BUCKET_KEY_OPTION, "embedding")
            .build()
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("bucket key") && message.contains("VECTOR")),
            "VECTOR explicit bucket key should be rejected, got {err:?}"
        );
    }

    #[test]
    fn test_vector_allowed_as_non_key_column() {
        // A VECTOR column that is not a key (no pk, no explicit bucket-key) must
        // build fine — the implicit "all non-partition fields" bucket-key fallback
        // must NOT reject it.
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("embedding", vector_4f())
            .build()
            .unwrap();
        assert_eq!(schema.fields().len(), 2);
    }

    #[test]
    fn test_vector_store_requires_data_evolution_and_row_tracking() {
        let err = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("embedding", vector_4f())
            .option("vector.file.format", "vortex")
            .build()
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("Data evolution config must enabled")),
            "dedicated VECTOR storage should require data-evolution.enabled, got {err:?}"
        );

        let err = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("embedding", vector_4f())
            .option("vector.file.format", "vortex")
            .option("data-evolution.enabled", "true")
            .build()
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("row-tracking.enabled")),
            "dedicated VECTOR storage should require row-tracking.enabled, got {err:?}"
        );
    }

    #[test]
    fn test_vector_store_rejects_vector_only_table() {
        let err = Schema::builder()
            .column("embedding", vector_4f())
            .option("vector.file.format", "vortex")
            .option("data-evolution.enabled", "true")
            .option("row-tracking.enabled", "true")
            .build()
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("must have other normal columns")),
            "dedicated VECTOR storage should require a normal anchor file, got {err:?}"
        );
    }

    #[test]
    fn test_apply_changes_revalidates_vector_bucket_key() {
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("embedding", vector_4f())
                .build()
                .unwrap(),
        );

        let err = table_schema
            .apply_changes(vec![crate::spec::SchemaChange::set_option(
                BUCKET_KEY_OPTION.to_string(),
                "embedding".to_string(),
            )])
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("bucket key") && message.contains("VECTOR")),
            "altering to a VECTOR bucket key should fail, got {err:?}"
        );
    }

    #[test]
    fn test_apply_changes_revalidates_partial_update_options() {
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("merge-engine", "partial-update")
                .build()
                .unwrap(),
        );

        let err = table_schema
            .apply_changes(vec![crate::spec::SchemaChange::set_option(
                "fields.value.sequence-group".to_string(),
                "missing".to_string(),
            )])
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("sequence-group") && message.contains("missing")),
            "invalid partial-update field should be rejected on alter, got {err:?}"
        );
    }

    #[test]
    fn test_aggregation_apply_changes_rejects_unknown_field() {
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("merge-engine", "aggregation")
                .option("fields.value.aggregate-function", "sum")
                .build()
                .unwrap(),
        );

        let err = table_schema
            .apply_changes(vec![crate::spec::SchemaChange::set_option(
                "fields.valuee.aggregate-function".to_string(),
                "sum".to_string(),
            )])
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("is not declared")
                    && message.contains("valuee")),
            "aggregation alter should reject typo'd column, got {err:?}"
        );
    }

    #[test]
    fn test_partial_update_apply_changes_accepts_ignore_delete_option() {
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("merge-engine", "partial-update")
                .build()
                .unwrap(),
        );

        let new_schema = table_schema
            .apply_changes(vec![crate::spec::SchemaChange::set_option(
                "ignore-delete".to_string(),
                "true".to_string(),
            )])
            .unwrap();

        assert_eq!(
            new_schema
                .options()
                .get("ignore-delete")
                .map(String::as_str),
            Some("true")
        );
    }

    #[test]
    fn test_partial_update_apply_changes_rejects_disabling_ignore_delete() {
        for (existing_options, change) in [
            (
                vec![("ignore-delete", "true")],
                crate::spec::SchemaChange::set_option(
                    "ignore-delete".to_string(),
                    "false".to_string(),
                ),
            ),
            (
                vec![("ignore-delete", "true")],
                crate::spec::SchemaChange::remove_option("ignore-delete".to_string()),
            ),
            (
                vec![("partial-update.ignore-delete", "true")],
                crate::spec::SchemaChange::set_option(
                    "ignore-delete".to_string(),
                    "false".to_string(),
                ),
            ),
            (
                vec![("partial-update.ignore-delete", "true")],
                crate::spec::SchemaChange::remove_option(
                    "partial-update.ignore-delete".to_string(),
                ),
            ),
        ] {
            let mut builder = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("merge-engine", "partial-update");
            for (key, value) in existing_options {
                builder = builder.option(key, value);
            }
            let table_schema = TableSchema::new(0, &builder.build().unwrap());

            let err = table_schema.apply_changes(vec![change]).unwrap_err();

            assert!(
                matches!(err, crate::Error::Unsupported { ref message }
                    if message.contains("Cannot change ignore-delete from true to false")),
                "got {err:?}"
            );
        }
    }

    #[test]
    fn test_aggregation_apply_changes_accepts_valid_option() {
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("merge-engine", "aggregation")
                .option("fields.value.aggregate-function", "sum")
                .build()
                .unwrap(),
        );

        let new_schema = table_schema
            .apply_changes(vec![crate::spec::SchemaChange::set_option(
                "fields.value.aggregate-function".to_string(),
                "max".to_string(),
            )])
            .unwrap();

        assert_eq!(
            new_schema
                .options()
                .get("fields.value.aggregate-function")
                .map(String::as_str),
            Some("max")
        );
    }

    #[test]
    fn test_aggregation_apply_changes_rejects_sequence_field_function() {
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("seq", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("merge-engine", "aggregation")
                .option("sequence.field", "seq")
                .option("fields.value.aggregate-function", "sum")
                .build()
                .unwrap(),
        );

        let err = table_schema
            .apply_changes(vec![crate::spec::SchemaChange::set_option(
                "fields.seq.aggregate-function".to_string(),
                "sum".to_string(),
            )])
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("sequence field") && message.contains("seq")),
            "aggregation alter should reject sequence-field aggregate function, got {err:?}"
        );
    }

    #[test]
    fn test_rename_column_rewrites_field_scoped_agg_options() {
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("tag", DataType::VarChar(VarCharType::string_type()))
                .primary_key(["id"])
                .option("merge-engine", "aggregation")
                .option("fields.tag.aggregate-function", "listagg")
                .option("fields.tag.list-agg-delimiter", ";")
                .build()
                .unwrap(),
        );

        let new_schema = table_schema
            .apply_changes(vec![crate::spec::SchemaChange::rename_column(
                "tag".to_string(),
                "label".to_string(),
            )])
            .unwrap();

        // Field-scoped option keys follow the column to its new name.
        assert_eq!(
            new_schema
                .options()
                .get("fields.label.aggregate-function")
                .map(String::as_str),
            Some("listagg")
        );
        assert_eq!(
            new_schema
                .options()
                .get("fields.label.list-agg-delimiter")
                .map(String::as_str),
            Some(";")
        );
        // The old keys are gone.
        assert_eq!(
            new_schema.options().get("fields.tag.aggregate-function"),
            None
        );
        assert_eq!(
            new_schema.options().get("fields.tag.list-agg-delimiter"),
            None
        );
    }

    #[test]
    fn test_rename_column_rewrites_sequence_group_options() {
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("version", DataType::Int(IntType::new()))
                .column("source_order", DataType::Int(IntType::new()))
                .column("price", DataType::Int(IntType::new()))
                .column("quantity", DataType::Int(IntType::new()))
                .column("descending", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("merge-engine", "partial-update")
                .option(
                    "fields.version,source_order.sequence-group",
                    "price,quantity",
                )
                .option(
                    "fields.version,source_order.sequence-group.sort-order",
                    "descending",
                )
                .build()
                .unwrap(),
        );

        // Rename a sequence field (key side) and a protected field (value side).
        let new_schema = table_schema
            .apply_changes(vec![
                crate::spec::SchemaChange::rename_column(
                    "source_order".to_string(),
                    "order_seq".to_string(),
                ),
                crate::spec::SchemaChange::rename_column("price".to_string(), "amount".to_string()),
                // The direction is a literal, even if a column shares its name.
                crate::spec::SchemaChange::rename_column(
                    "descending".to_string(),
                    "direction".to_string(),
                ),
            ])
            .unwrap();

        assert_eq!(
            new_schema
                .options()
                .get("fields.version,order_seq.sequence-group")
                .map(String::as_str),
            Some("amount,quantity")
        );
        assert_eq!(
            new_schema
                .options()
                .get("fields.version,source_order.sequence-group"),
            None
        );
        assert_eq!(
            new_schema
                .options()
                .get("fields.version,order_seq.sequence-group.sort-order")
                .map(String::as_str),
            Some("descending")
        );
        assert!(!new_schema
            .options()
            .contains_key("fields.version,source_order.sequence-group.sort-order"));
    }

    #[test]
    fn rename_sequence_field_with_trailing_separators() {
        let table = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("ts", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option(SEQUENCE_FIELD_OPTION, "ts,,")
                .build()
                .unwrap(),
        );
        let renamed = table
            .apply_changes(vec![crate::spec::SchemaChange::rename_column(
                "ts".into(),
                "stamp".into(),
            )])
            .unwrap();
        assert_eq!(renamed.options()[SEQUENCE_FIELD_OPTION], "stamp");
    }

    #[test]
    fn test_sequence_field_rename_through_temporary_names() {
        use crate::spec::SchemaChange;

        let table = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("t0", DataType::Int(IntType::new()))
                .column("ts", DataType::Int(IntType::new()))
                .column("other_ts", DataType::Int(IntType::new()))
                .column("amount", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option(SEQUENCE_FIELD_OPTION, "t0, ts")
                .build()
                .unwrap(),
        );

        for temporary in [" other_ts ", "other_ts,amount"] {
            let rename = SchemaChange::rename_column("ts".into(), temporary.into());
            let error = table.apply_changes(vec![rename.clone()]).unwrap_err();
            assert!(matches!(error, crate::Error::ConfigInvalid { message }
                if message == format!("Cannot represent column '{temporary}' in '{SEQUENCE_FIELD_OPTION}'.")));

            let updated = table
                .apply_changes(vec![
                    rename.clone(),
                    SchemaChange::rename_column(temporary.into(), "stamp".into()),
                    SchemaChange::rename_column("other_ts".into(), "ts".into()),
                ])
                .unwrap();
            assert_eq!(updated.options()[SEQUENCE_FIELD_OPTION], "t0,stamp");

            let drop = SchemaChange::drop_column(temporary.into());
            let error = table
                .apply_changes(vec![rename.clone(), drop.clone()])
                .unwrap_err();
            assert!(error.to_string().contains("referenced by 'sequence.field'"));

            let replaced = table
                .apply_changes(vec![
                    rename.clone(),
                    SchemaChange::set_option(SEQUENCE_FIELD_OPTION.into(), "t0, other_ts".into()),
                    drop.clone(),
                ])
                .unwrap();
            assert_eq!(replaced.options()[SEQUENCE_FIELD_OPTION], "t0, other_ts");

            let reset = table
                .apply_changes(vec![
                    rename,
                    SchemaChange::remove_option(SEQUENCE_FIELD_OPTION.into()),
                    drop,
                ])
                .unwrap();
            assert!(!reset.options().contains_key(SEQUENCE_FIELD_OPTION));
        }
    }

    #[test]
    fn test_rename_sequence_fields_with_different_java_spellings() {
        use crate::spec::SchemaChange;

        let table = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("\u{a0}ts", DataType::Int(IntType::new()))
                .column("ts", DataType::Int(IntType::new()))
                .column("\u{1c}version", DataType::Int(IntType::new()))
                .column("version", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option(SEQUENCE_FIELD_OPTION, "\u{a0}ts,\u{1c}version")
                .build()
                .unwrap(),
        );
        let renamed = table
            .apply_changes(vec![
                SchemaChange::rename_column("\u{a0}ts".into(), "\u{a0}stamp".into()),
                SchemaChange::rename_column("ts".into(), "stamp".into()),
                SchemaChange::rename_column("\u{1c}version".into(), "\u{1c}ordering".into()),
                SchemaChange::rename_column("version".into(), "ordering".into()),
            ])
            .unwrap();
        assert_eq!(
            renamed.options()[SEQUENCE_FIELD_OPTION],
            "\u{a0}stamp,\u{1c}ordering"
        );
    }

    #[test]
    fn renaming_plain_column_does_not_rebind_nbsp_sequence_field() {
        use crate::spec::SchemaChange;
        let table = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("\u{a0}ts", DataType::Int(IntType::new()))
                .column("ts", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option(SEQUENCE_FIELD_OPTION, " \u{a0}ts")
                .build()
                .unwrap(),
        );
        let renamed = table
            .apply_changes(vec![SchemaChange::rename_column(
                "ts".into(),
                "stamp".into(),
            )])
            .unwrap();
        assert_eq!(renamed.core_options().sequence_fields(), ["\u{a0}ts"]);
    }

    #[test]
    fn test_sequence_field_rename_preserves_untouched_spelling() {
        use crate::spec::SchemaChange;

        let java_name = "\u{a0}version";
        let table = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("ts", DataType::Int(IntType::new()))
                .column(java_name, DataType::Int(IntType::new()))
                .column("version\u{1c}", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option(SEQUENCE_FIELD_OPTION, "ts,\u{a0}version\u{1c}")
                .build()
                .unwrap(),
        );
        let rename_ts = SchemaChange::rename_column("ts".into(), "stamp".into());

        // If Java's column was renamed, the second entry needs a new spelling.
        let renamed = table
            .apply_changes(vec![
                rename_ts.clone(),
                SchemaChange::rename_column(java_name.into(), "version".into()),
            ])
            .unwrap();
        assert_eq!(renamed.options()[SEQUENCE_FIELD_OPTION], "stamp,version");

        // Preserve the raw spelling of the untouched second entry.
        let renamed = table.apply_changes(vec![rename_ts]).unwrap();
        assert_eq!(
            renamed.options()[SEQUENCE_FIELD_OPTION],
            "stamp,\u{a0}version\u{1c}"
        );
    }

    #[test]
    fn test_sequence_field_rename_preserves_shared_token() {
        use crate::spec::SchemaChange;

        let raw = "\u{a0}version\u{1c}";
        let renamed_raw = "\u{a0}stamp\u{1d}";
        let table = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column(raw, DataType::Int(IntType::new()))
                .column("version\u{1c}", DataType::Int(IntType::new()))
                .column("\u{a0}version", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option(SEQUENCE_FIELD_OPTION, raw)
                .build()
                .unwrap(),
        );

        let renamed = table
            .apply_changes(vec![
                SchemaChange::rename_column(raw.into(), renamed_raw.into()),
                SchemaChange::rename_column("version\u{1c}".into(), "stamp\u{1d}".into()),
                SchemaChange::rename_column("\u{a0}version".into(), "\u{a0}stamp".into()),
            ])
            .unwrap();
        let value = &renamed.options()[SEQUENCE_FIELD_OPTION];
        assert_eq!(value, renamed_raw);
        assert_eq!(renamed.core_options().sequence_fields(), ["\u{a0}stamp"]);
    }

    #[test]
    fn test_rename_legacy_sequence_field() {
        use crate::spec::SchemaChange;

        // Rust can read the empty name in the first schema. Java can read the
        // NBSP-prefixed name in the second one.
        for (name, option) in [("", "t0,"), ("\u{a0}ts", "t0,\u{a0}ts")] {
            let table = TableSchema::new(
                0,
                &Schema::builder()
                    .column("id", DataType::Int(IntType::new()))
                    .column("t0", DataType::Int(IntType::new()))
                    .column("ts", DataType::Int(IntType::new()))
                    .primary_key(["id"])
                    .build()
                    .unwrap(),
            );
            // Load a stored schema: CREATE rejects the legacy empty field name.
            let mut json = serde_json::to_value(table).unwrap();
            json["fields"][2]["name"] = name.into();
            json["options"][SEQUENCE_FIELD_OPTION] = option.into();
            let table: TableSchema = serde_json::from_value(json).unwrap();
            table.validate_resolved_structure().unwrap();

            let rename = SchemaChange::rename_column(name.into(), "stamp".into());
            let updated = table.apply_changes(vec![rename.clone()]).unwrap();
            assert_eq!(updated.options()[SEQUENCE_FIELD_OPTION], "t0,stamp");
            assert_eq!(updated.fields()[2].id(), table.fields()[2].id());

            let rename_t0 = SchemaChange::rename_column("t0".into(), "t1".into());
            for changes in [
                vec![rename_t0.clone(), rename.clone()],
                vec![rename, rename_t0],
            ] {
                let updated = table.apply_changes(changes).unwrap();
                assert_eq!(updated.options()[SEQUENCE_FIELD_OPTION], "t1,stamp");
            }
        }
    }

    #[test]
    fn test_rename_column_rewrites_nested_key_options() {
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("profile", DataType::Int(IntType::new()))
                .column("region", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("fields.profile.nested-key", "region")
                .build()
                .unwrap(),
        );

        let new_schema = table_schema
            .apply_changes(vec![
                crate::spec::SchemaChange::rename_column("profile".to_string(), "info".to_string()),
                crate::spec::SchemaChange::rename_column("region".to_string(), "area".to_string()),
            ])
            .unwrap();

        assert_eq!(
            new_schema
                .options()
                .get("fields.info.nested-key")
                .map(String::as_str),
            Some("region")
        );
        assert_eq!(new_schema.options().get("fields.profile.nested-key"), None);
    }

    #[test]
    fn test_rename_column_rewrites_remaining_case2_suffixes() {
        // Carry field-scoped aggregation and map-shredding options as schema
        // metadata so renaming keeps every option attached to its column.
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("price", DataType::Int(IntType::new()))
                .column(
                    "props",
                    DataType::Map(MapType::new(
                        DataType::VarChar(VarCharType::string_type())
                            .copy_with_nullable(false)
                            .unwrap(),
                        DataType::Int(IntType::new()),
                    )),
                )
                .primary_key(["id"])
                .option("fields.price.ignore-retract", "true")
                .option("fields.price.distinct", "true")
                .option("fields.props.map.storage-layout", "shared-shredding")
                .option("fields.props.map.shared-shredding.max-columns", "64")
                .build()
                .unwrap(),
        );

        let new_schema = table_schema
            .apply_changes(vec![
                crate::spec::SchemaChange::rename_column("price".to_string(), "amount".to_string()),
                crate::spec::SchemaChange::rename_column(
                    "props".to_string(),
                    "properties".to_string(),
                ),
            ])
            .unwrap();

        for (key, value) in [
            ("fields.amount.ignore-retract", "true"),
            ("fields.amount.distinct", "true"),
            ("fields.properties.map.storage-layout", "shared-shredding"),
            ("fields.properties.map.shared-shredding.max-columns", "64"),
        ] {
            assert_eq!(
                new_schema.options().get(key).map(String::as_str),
                Some(value),
                "expected {key} to follow the rename"
            );
        }
        for old_key in [
            "fields.price.ignore-retract",
            "fields.price.distinct",
            "fields.props.map.storage-layout",
            "fields.props.map.shared-shredding.max-columns",
        ] {
            assert_eq!(new_schema.options().get(old_key), None);
        }
    }

    #[test]
    fn test_rename_column_field_scoped_options_match_whole_names_only() {
        // `price2` merely starts with `price`: its keys must not move when
        // `price` is renamed, while a value-side exact reference to `price`
        // still gets rewritten (Java `applyNotNestedColumnRename` semantics).
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("price", DataType::Int(IntType::new()))
                .column("price2", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("fields.price2.sequence-group", "price")
                .option("fields.price2.aggregate-function", "sum")
                .build()
                .unwrap(),
        );

        let new_schema = table_schema
            .apply_changes(vec![crate::spec::SchemaChange::rename_column(
                "price".to_string(),
                "amount".to_string(),
            )])
            .unwrap();

        assert_eq!(
            new_schema
                .options()
                .get("fields.price2.sequence-group")
                .map(String::as_str),
            Some("amount")
        );
        assert_eq!(
            new_schema
                .options()
                .get("fields.price2.aggregate-function")
                .map(String::as_str),
            Some("sum")
        );
        assert_eq!(
            new_schema.options().get("fields.amount.sequence-group"),
            None
        );
    }

    #[test]
    fn test_create_schema_validates_primary_key_vector_index() {
        for vector_type in [
            vector_4f(),
            DataType::Array(ArrayType::new(DataType::Float(FloatType::new()))),
        ] {
            build_vector_index_test_schema(vector_type, &["id"], |_| {}).unwrap();
        }

        build_vector_index_test_schema(vector_4f(), &["id"], |options| {
            options.insert("bucket".to_string(), "-2".to_string());
            options.insert("merge-engine".to_string(), "first-row".to_string());
            options.remove("deletion-vectors.enabled");
        })
        .unwrap();

        assert_config_invalid(
            build_vector_index_test_schema(vector_4f(), &["id"], |options| {
                options.insert("merge-engine".to_string(), "first-row".to_string());
            }),
            "does not need deletion vectors",
        );

        assert_config_invalid(
            build_vector_index_test_schema(vector_4f(), &[], |_| {}),
            "primary-key table",
        );
        assert_config_invalid(
            build_vector_index_test_schema(vector_4f(), &["id"], |options| {
                options.insert("pk-vector.index.columns".to_string(), " ".to_string());
            }),
            "non-empty column",
        );
        for columns in ["embedding,", ",embedding", "embedding,,", "embedding,other"] {
            assert_config_invalid(
                build_vector_index_test_schema(vector_4f(), &["id"], |options| {
                    options.insert("pk-vector.index.columns".to_string(), columns.to_string());
                }),
                "exactly one",
            );
        }
        assert_config_invalid(
            build_vector_index_test_schema(vector_4f(), &["id"], |options| {
                options.insert("pk-vector.index.columns".to_string(), "missing".to_string());
                options.insert(
                    "fields.missing.pk-vector.index.type".to_string(),
                    "ivf-flat".to_string(),
                );
            }),
            "existing column",
        );
        assert_config_invalid(
            build_vector_index_test_schema(
                DataType::Array(ArrayType::new(DataType::Int(IntType::new()))),
                &["id"],
                |_| {},
            ),
            "ARRAY<FLOAT> or VECTOR<FLOAT>",
        );
        assert_config_invalid(
            build_vector_index_test_schema(vector_4f(), &["id"], |options| {
                options.remove("fields.embedding.pk-vector.index.type");
            }),
            "Vector index implementation is not configured",
        );
        assert_config_invalid(
            build_vector_index_test_schema(vector_4f(), &["id"], |options| {
                options.insert(
                    "fields.embedding.pk-vector.distance.metric".to_string(),
                    "manhattan".to_string(),
                );
            }),
            "unsupported vector distance metric",
        );
        assert_config_invalid(
            build_vector_index_test_schema(vector_4f(), &["id"], |options| {
                options.insert("bucket".to_string(), "-1".to_string());
            }),
            "fixed or postpone bucket",
        );
        assert_config_invalid(
            build_vector_index_test_schema(vector_4f(), &["id"], |options| {
                options.remove("deletion-vectors.enabled");
            }),
            "deletion-vectors.enabled",
        );
        assert_config_invalid(
            build_vector_index_test_schema(vector_4f(), &["id"], |options| {
                options.insert(
                    "deletion-vectors.merge-on-read".to_string(),
                    "true".to_string(),
                );
            }),
            "merge-on-read = false",
        );
    }

    #[test]
    fn pk_vector_family_declaration_still_requires_an_implementation() {
        assert_config_invalid(
            build_vector_index_test_schema(vector_4f(), &["id"], |options| {
                options.remove("pk-vector.index.columns");
                options.insert(
                    "global-index.vector.index-columns".into(),
                    "embedding".into(),
                );
            }),
            "Vector index implementation is not configured",
        );
        for field_type in [None, Some("ivf-flat")] {
            let result = build_vector_index_test_schema(vector_4f(), &["id"], |options| {
                options.remove("pk-vector.index.columns");
                options.remove("fields.embedding.pk-vector.index.type");
                options.insert(
                    "global-index.vector.index-columns".into(),
                    "embedding".into(),
                );
                if let Some(kind) = field_type {
                    options.insert(
                        "fields.embedding.global-index.vector.index-type".into(),
                        kind.into(),
                    );
                }
            });
            if field_type.is_some() {
                result.unwrap();
            } else {
                assert_config_invalid(result, "Vector index implementation is not configured");
            }
        }
        build_vector_index_test_schema(vector_4f(), &["id"], |options| {
            options.remove("pk-vector.index.columns");
            options.remove("fields.embedding.pk-vector.index.type");
            options.insert(
                "global-index.ivf-flat.index-columns".into(),
                "embedding".into(),
            );
            // Preserve deferred parameter validation; creation checks schema shape.
            options.insert("fields.embedding.index-options".into(), "bad-json".into());
        })
        .unwrap();
    }

    #[test]
    fn test_apply_changes_validates_primary_key_vector_index() {
        let table_schema = TableSchema::new(
            0,
            &build_index_test_schema(
                vec![
                    ("id", DataType::Int(IntType::new())),
                    ("embedding", vector_4f()),
                ],
                &["id"],
                &[("bucket", "1")],
            )
            .unwrap(),
        );

        table_schema
            .apply_changes(vec![
                crate::spec::SchemaChange::set_option(
                    "deletion-vectors.enabled".to_string(),
                    "true".to_string(),
                ),
                crate::spec::SchemaChange::set_option(
                    "pk-vector.index.columns".to_string(),
                    "embedding".to_string(),
                ),
                crate::spec::SchemaChange::set_option(
                    "fields.embedding.pk-vector.index.type".to_string(),
                    "ivf-flat".to_string(),
                ),
            ])
            .unwrap();

        assert_config_invalid(
            table_schema.apply_changes(vec![
                crate::spec::SchemaChange::set_option(
                    "pk-vector.index.columns".to_string(),
                    "embedding".to_string(),
                ),
                crate::spec::SchemaChange::set_option(
                    "fields.embedding.pk-vector.index.type".to_string(),
                    "ivf-flat".to_string(),
                ),
            ]),
            "deletion-vectors.enabled",
        );

        assert_config_invalid(
            table_schema.apply_changes(vec![
                crate::spec::SchemaChange::set_option(
                    "merge-engine".to_string(),
                    "first-row".to_string(),
                ),
                crate::spec::SchemaChange::set_option(
                    "deletion-vectors.enabled".to_string(),
                    "true".to_string(),
                ),
                crate::spec::SchemaChange::set_option(
                    "pk-vector.index.columns".to_string(),
                    "embedding".to_string(),
                ),
                crate::spec::SchemaChange::set_option(
                    "fields.embedding.pk-vector.index.type".to_string(),
                    "ivf-flat".to_string(),
                ),
            ]),
            "does not need deletion vectors",
        );

        for (columns, expected_message) in [
            (" ", "non-empty column"),
            ("embedding,", "exactly one"),
            (",embedding", "exactly one"),
            ("embedding,,", "exactly one"),
        ] {
            assert_config_invalid(
                table_schema.apply_changes(vec![
                    crate::spec::SchemaChange::set_option(
                        "deletion-vectors.enabled".to_string(),
                        "true".to_string(),
                    ),
                    crate::spec::SchemaChange::set_option(
                        "pk-vector.index.columns".to_string(),
                        columns.to_string(),
                    ),
                    crate::spec::SchemaChange::set_option(
                        "fields.embedding.pk-vector.index.type".to_string(),
                        "ivf-flat".to_string(),
                    ),
                ]),
                expected_message,
            );
        }
    }

    #[test]
    fn test_create_schema_validates_primary_key_full_text_index() {
        for text_type in [
            DataType::Char(CharType::new(32).unwrap()),
            DataType::VarChar(VarCharType::string_type()),
        ] {
            build_full_text_index_test_schema(text_type, &["id"], |_| {}).unwrap();
        }

        build_full_text_index_test_schema(
            DataType::VarChar(VarCharType::string_type()),
            &["id"],
            |options| {
                options.insert("bucket".to_string(), "-2".to_string());
                options.insert("merge-engine".to_string(), "first-row".to_string());
                options.remove("deletion-vectors.enabled");
            },
        )
        .unwrap();

        assert_config_invalid(
            build_full_text_index_test_schema(
                DataType::VarChar(VarCharType::string_type()),
                &["id"],
                |options| {
                    options.insert("merge-engine".to_string(), "first-row".to_string());
                },
            ),
            "does not need deletion vectors",
        );

        assert_config_invalid(
            build_full_text_index_test_schema(
                DataType::VarChar(VarCharType::string_type()),
                &[],
                |_| {},
            ),
            "primary-key table",
        );
        assert_config_invalid(
            build_full_text_index_test_schema(
                DataType::VarChar(VarCharType::string_type()),
                &["id"],
                |options| {
                    options.insert("pk-full-text.index.columns".to_string(), " ".to_string());
                },
            ),
            "non-empty column",
        );
        assert_config_invalid(
            build_full_text_index_test_schema(
                DataType::VarChar(VarCharType::string_type()),
                &["id"],
                |options| {
                    options.insert(
                        "pk-full-text.index.columns".to_string(),
                        "content,other".to_string(),
                    );
                },
            ),
            "exactly one",
        );
        assert_config_invalid(
            build_full_text_index_test_schema(
                DataType::VarChar(VarCharType::string_type()),
                &["id"],
                |options| {
                    options.insert(
                        "pk-full-text.index.columns".to_string(),
                        "missing".to_string(),
                    );
                },
            ),
            "existing column",
        );
        assert_config_invalid(
            build_full_text_index_test_schema(DataType::Int(IntType::new()), &["id"], |_| {}),
            "CHAR or VARCHAR",
        );
        assert_config_invalid(
            build_full_text_index_test_schema(
                DataType::VarChar(VarCharType::string_type()),
                &["id"],
                |options| {
                    options.insert("bucket".to_string(), "-1".to_string());
                },
            ),
            "fixed or postpone bucket",
        );
        assert_config_invalid(
            build_full_text_index_test_schema(
                DataType::VarChar(VarCharType::string_type()),
                &["id"],
                |options| {
                    options.remove("deletion-vectors.enabled");
                },
            ),
            "deletion-vectors.enabled",
        );
        assert_config_invalid(
            build_full_text_index_test_schema(
                DataType::VarChar(VarCharType::string_type()),
                &["id"],
                |options| {
                    options.insert(
                        "deletion-vectors.merge-on-read".to_string(),
                        "true".to_string(),
                    );
                },
            ),
            "merge-on-read = false",
        );
        assert_config_invalid(
            build_index_test_schema(
                vec![
                    ("id", DataType::Int(IntType::new())),
                    (
                        "embedding",
                        DataType::Array(ArrayType::new(DataType::Float(FloatType::new()))),
                    ),
                ],
                &["id"],
                &[
                    ("bucket", "1"),
                    ("deletion-vectors.enabled", "true"),
                    ("pk-vector.index.columns", "embedding"),
                    ("fields.embedding.pk-vector.index.type", "ivf-flat"),
                    ("pk-full-text.index.columns", "embedding"),
                ],
            ),
            "cannot reference the same column",
        );
    }

    #[test]
    fn test_apply_changes_validates_primary_key_full_text_index() {
        let table_schema = TableSchema::new(
            0,
            &build_index_test_schema(
                vec![
                    ("id", DataType::Int(IntType::new())),
                    ("content", DataType::VarChar(VarCharType::string_type())),
                ],
                &["id"],
                &[("bucket", "1")],
            )
            .unwrap(),
        );

        table_schema
            .apply_changes(vec![
                crate::spec::SchemaChange::set_option(
                    "deletion-vectors.enabled".to_string(),
                    "true".to_string(),
                ),
                crate::spec::SchemaChange::set_option(
                    "pk-full-text.index.columns".to_string(),
                    "content".to_string(),
                ),
            ])
            .unwrap();

        assert_config_invalid(
            table_schema.apply_changes(vec![crate::spec::SchemaChange::set_option(
                "pk-full-text.index.columns".to_string(),
                "content".to_string(),
            )]),
            "deletion-vectors.enabled",
        );

        assert_config_invalid(
            table_schema.apply_changes(vec![
                crate::spec::SchemaChange::set_option(
                    "merge-engine".to_string(),
                    "first-row".to_string(),
                ),
                crate::spec::SchemaChange::set_option(
                    "deletion-vectors.enabled".to_string(),
                    "true".to_string(),
                ),
                crate::spec::SchemaChange::set_option(
                    "pk-full-text.index.columns".to_string(),
                    "content".to_string(),
                ),
            ]),
            "does not need deletion vectors",
        );
    }

    fn assert_primary_key_index_column_changes_rejected(
        table_schema: &TableSchema,
        column_name: &str,
        new_data_type: DataType,
    ) {
        let changes = [
            (
                crate::spec::SchemaChange::rename_column(
                    column_name.to_string(),
                    format!("renamed_{column_name}"),
                ),
                format!("Cannot rename primary-key index column: [{column_name}]"),
            ),
            (
                crate::spec::SchemaChange::drop_column(column_name.to_string()),
                format!("Cannot drop primary-key index column: [{column_name}]"),
            ),
            (
                crate::spec::SchemaChange::update_column_type(
                    column_name.to_string(),
                    new_data_type,
                ),
                format!("Cannot update type of primary-key index column: [{column_name}]"),
            ),
        ];

        for (change, expected_message) in changes {
            let err = table_schema.apply_changes(vec![change]).unwrap_err();
            assert!(
                matches!(err, crate::Error::Unsupported { ref message }
                    if message == &expected_message),
                "expected primary-key index guard, got {err:?}"
            );
        }
    }

    #[test]
    fn test_rejects_destructive_primary_key_scalar_index_column_changes() {
        for family in ["btree", "bitmap", "multivalue", "fm"] {
            let data_type = match family {
                "fm" => DataType::VarChar(VarCharType::string_type()),
                "multivalue" => DataType::Array(ArrayType::new(DataType::Int(IntType::new()))),
                _ => DataType::Int(IntType::new()),
            };
            let table_schema = TableSchema::new(
                0,
                &Schema::builder()
                    .column("id", DataType::Int(IntType::new()))
                    .column("value", data_type)
                    .primary_key(["id"])
                    .option("bucket", "1")
                    .option(format!("pk-{family}.index.columns"), "value")
                    .build()
                    .unwrap(),
            );
            assert_primary_key_index_column_changes_rejected(
                &table_schema,
                "value",
                DataType::BigInt(crate::spec::BigIntType::new()),
            );
            let error = table_schema
                .apply_changes(vec![
                    crate::spec::SchemaChange::remove_option(format!("pk-{family}.index.columns")),
                    crate::spec::SchemaChange::rename_column("value".into(), "renamed".into()),
                ])
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("Cannot rename primary-key index column"),
                "{error}"
            );
        }
    }

    #[test]
    fn test_rejects_destructive_primary_key_full_text_index_column_changes() {
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("content", DataType::VarChar(VarCharType::string_type()))
                .primary_key(["id"])
                .option("bucket", "1")
                .option("deletion-vectors.enabled", "true")
                .option("pk-full-text.index.columns", "content")
                .build()
                .unwrap(),
        );

        assert_primary_key_index_column_changes_rejected(
            &table_schema,
            "content",
            DataType::Int(IntType::new()),
        );

        let err = table_schema
            .apply_changes(vec![
                crate::spec::SchemaChange::remove_option("pk-full-text.index.columns".to_string()),
                crate::spec::SchemaChange::rename_column(
                    "content".to_string(),
                    "renamed_content".to_string(),
                ),
            ])
            .unwrap_err();
        assert!(matches!(
            err,
            crate::Error::Unsupported { ref message }
                if message == "Cannot rename primary-key index column: [content]"
        ));
    }

    #[test]
    fn test_rejects_destructive_primary_key_vector_index_column_changes() {
        let vector_type = DataType::Vector(
            VectorType::try_new(true, 3, DataType::Float(FloatType::new())).unwrap(),
        );
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("embedding", vector_type.clone())
                .primary_key(["id"])
                .option("bucket", "1")
                .option("deletion-vectors.enabled", "true")
                .option("pk-vector.index.columns", "embedding")
                .option("fields.embedding.pk-vector.index.type", "ivf-flat")
                .option("fields.embedding.pk-vector.distance.metric", "l2")
                .build()
                .unwrap(),
        );

        assert_primary_key_index_column_changes_rejected(&table_schema, "embedding", vector_type);

        let err = table_schema
            .apply_changes(vec![
                crate::spec::SchemaChange::remove_option("pk-vector.index.columns".to_string()),
                crate::spec::SchemaChange::rename_column(
                    "embedding".to_string(),
                    "renamed_embedding".to_string(),
                ),
            ])
            .unwrap_err();
        assert!(matches!(
            err,
            crate::Error::Unsupported { ref message }
                if message == "Cannot rename primary-key index column: [embedding]"
        ));
    }

    #[test]
    fn test_create_schema_rejects_aggregation_on_sequence_field_without_agg_engine() {
        // Java `validateSequenceField` checks `fieldAggFunc(field) == null` for
        // every merge engine, so the default (deduplicate) engine must reject
        // this too, not just `merge-engine=aggregation`.
        let err = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("ts", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("sequence.field", "ts")
            .option("fields.ts.aggregate-function", "sum")
            .build()
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("sequence field") && message.contains("ts")),
            "aggregation on a sequence field should be rejected on the default \
             merge engine, got {err:?}"
        );
    }

    #[test]
    fn test_alter_set_aggregation_on_sequence_field_rejected_without_agg_engine() {
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("ts", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("sequence.field", "ts")
                .build()
                .unwrap(),
        );

        let err = table_schema
            .apply_changes(vec![crate::spec::SchemaChange::set_option(
                "fields.ts.aggregate-function".to_string(),
                "sum".to_string(),
            )])
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("sequence field") && message.contains("ts")),
            "alter adding aggregation on a sequence field should be rejected, got {err:?}"
        );
    }

    #[test]
    fn test_create_schema_rejects_blank_field_names() {
        for name in ["", " \t", "\u{001c}"] {
            assert_config_invalid(
                Schema::builder()
                    .column(name, DataType::Int(IntType::new()))
                    .build(),
                "Field names must contain at least one non-whitespace character",
            );
        }

        let schema = Schema::builder()
            .column(" amount ", DataType::Int(IntType::new()))
            .column("\u{00a0}", DataType::Int(IntType::new()))
            .build()
            .unwrap();
        assert_eq!(schema.fields()[0].name(), " amount ");
        assert_eq!(schema.fields()[1].name(), "\u{00a0}");
    }

    #[test]
    fn test_create_schema_rejects_blank_nested_field_names() {
        let nested = DataType::Array(ArrayType::new(DataType::Row(RowType::new(vec![
            DataField::new(1, "".into(), DataType::Int(IntType::new())),
        ]))));
        assert_config_invalid(
            Schema::builder().column("payload", nested.clone()).build(),
            "Field names must contain at least one non-whitespace character",
        );

        let schema = Schema::builder()
            .column("payload", DataType::Int(IntType::new()))
            .build()
            .unwrap();
        let mut json = serde_json::to_value(schema).unwrap();
        json["fields"][0]["type"] = serde_json::to_value(nested).unwrap();
        let decoded: Schema = serde_json::from_value(json).unwrap();
        assert_config_invalid(
            decoded.validate_fields_for_create(),
            "Field names must contain at least one non-whitespace character",
        );
    }

    #[test]
    fn test_alter_schema_allows_unchanged_legacy_blank_nested_names() {
        use crate::spec::SchemaChange;

        let int = DataType::Int(IntType::new());
        let row = DataType::Row(RowType::new(vec![DataField::new(
            1,
            "".into(),
            int.clone(),
        )]));
        for nested in [
            row.clone(),
            DataType::Array(ArrayType::new(row.clone())),
            DataType::Multiset(MultisetType::new(row.clone())),
            DataType::Map(MapType::new(row.clone(), int.clone())),
            DataType::Map(MapType::new(int, row)),
        ] {
            let stored = raw_table_schema(
                vec![DataField::new(0, "payload".into(), nested.clone())],
                vec![],
                vec![],
            );
            let updated = stored
                .apply_changes(vec![SchemaChange::set_option(
                    "snapshot.num-retained.max".into(),
                    "123".into(),
                )])
                .unwrap();
            assert_eq!(updated.options()["snapshot.num-retained.max"], "123");
            assert_eq!(updated.fields(), stored.fields());

            let renamed = updated
                .apply_changes(vec![SchemaChange::rename_column(
                    "payload".into(),
                    "contents".into(),
                )])
                .unwrap();
            assert_eq!(
                renamed.fields()[0],
                updated.fields()[0].clone().with_name("contents".into())
            );

            assert_config_invalid(
                renamed.apply_changes(vec![SchemaChange::add_column("extra".into(), nested)]),
                "Field names must contain at least one non-whitespace character",
            );
        }
    }

    #[test]
    fn test_legacy_blank_field_name_can_be_renamed() {
        let mut json = schema_json_with_version(Some(3));
        json["fields"][0]["name"] = "".into();
        let stored: TableSchema = serde_json::from_value(json).unwrap();
        stored.validate_resolved_structure().unwrap();

        assert_config_invalid(
            stored.apply_changes(vec![crate::spec::SchemaChange::rename_column(
                "".into(),
                " ".into(),
            )]),
            "Field names must contain at least one non-whitespace character",
        );

        let updated = stored
            .apply_changes(vec![crate::spec::SchemaChange::rename_column(
                "".into(),
                "amount".into(),
            )])
            .unwrap();
        assert_eq!(updated.fields()[0].name(), "amount");
        assert_eq!(updated.fields()[0].id(), stored.fields()[0].id());
    }

    #[test]
    fn test_create_schema_rejects_reserved_field_names() {
        // Java `SpecialFields.SYSTEM_FIELD_NAMES` plus the `_KEY_` prefix. A
        // user column with one of these names is excluded from the physical
        // read and silently filled with the system value.
        for name in [
            "_SEQUENCE_NUMBER",
            "_VALUE_KIND",
            "_LEVEL",
            "rowkind",
            "_ROW_ID",
            "_KEY_id",
        ] {
            let err = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column(name, DataType::Int(IntType::new()))
                .build()
                .unwrap_err();

            assert!(
                matches!(err, crate::Error::ConfigInvalid { ref message }
                    if message.contains(name) && message.contains("reserved")),
                "reserved field name '{name}' should be rejected at create time, got {err:?}"
            );
        }
    }

    #[test]
    fn test_create_schema_accepts_names_that_only_look_reserved() {
        // Guard against over-rejecting: only exact system names and the
        // `_KEY_` prefix are reserved.
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("_sequence_number", DataType::Int(IntType::new()))
            .column("row_kind", DataType::Int(IntType::new()))
            .column("_KEY", DataType::Int(IntType::new()))
            .build();

        assert!(
            schema.is_ok(),
            "names that merely resemble system fields should be accepted, got {schema:?}"
        );
    }

    #[test]
    fn test_alter_add_reserved_field_name_rejected() {
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .build()
                .unwrap(),
        );

        let err = table_schema
            .apply_changes(vec![crate::spec::SchemaChange::add_column(
                "_ROW_ID".to_string(),
                DataType::Int(IntType::new()),
            )])
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("_ROW_ID") && message.contains("reserved")),
            "adding a reserved column name should be rejected, got {err:?}"
        );
    }

    #[test]
    fn test_alter_rename_to_reserved_field_name_rejected() {
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("v", DataType::Int(IntType::new()))
                .build()
                .unwrap(),
        );

        let err = table_schema
            .apply_changes(vec![crate::spec::SchemaChange::rename_column(
                "v".to_string(),
                "_VALUE_KIND".to_string(),
            )])
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("_VALUE_KIND") && message.contains("reserved")),
            "renaming a column to a reserved name should be rejected, got {err:?}"
        );
    }

    #[test]
    fn test_create_schema_rejects_unknown_bucket_key() {
        let err = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("name", DataType::VarChar(VarCharType::string_type()))
            .option("bucket", "4")
            // typo: `nmae` instead of `name`
            .option("bucket-key", "nmae")
            .build()
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("nmae") && message.contains("can not be found")),
            "bucket key missing from the schema should be rejected, got {err:?}"
        );
    }

    #[test]
    fn test_create_schema_rejects_repeated_bucket_key() {
        let err = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("name", DataType::VarChar(VarCharType::string_type()))
            .option("bucket", "4")
            .option("bucket-key", "name,name")
            .build()
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("name") && message.contains("repeatedly")),
            "repeated bucket key should be rejected, got {err:?}"
        );
    }

    #[test]
    fn test_create_schema_rejects_partitioned_bucket_key() {
        let err = Schema::builder()
            .column("pt", DataType::Int(IntType::new()))
            .column("id", DataType::Int(IntType::new()))
            .partition_keys(["pt"])
            .option("bucket", "4")
            .option("bucket-key", "pt")
            .build()
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("pt") && message.contains("partition")),
            "partition field used as bucket key should be rejected, got {err:?}"
        );
    }

    #[test]
    fn test_create_schema_rejects_bucket_key_outside_primary_key() {
        let err = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("name", DataType::VarChar(VarCharType::string_type()))
            .primary_key(["id"])
            .option("bucket", "4")
            .option("bucket-key", "name")
            .build()
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("name") && message.contains("primary key")),
            "non-primary-key bucket key on a PK table should be rejected, got {err:?}"
        );
    }

    #[test]
    fn test_create_schema_accepts_bucket_key_subset_of_primary_key() {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("name", DataType::VarChar(VarCharType::string_type()))
            .column("v", DataType::Int(IntType::new()))
            .primary_key(["id", "name"])
            .option("bucket", "4")
            .option("bucket-key", "id")
            .build();

        assert!(
            schema.is_ok(),
            "a bucket key that is a primary key field should be accepted, got {schema:?}"
        );
    }

    #[test]
    fn test_blank_bucket_key_falls_back_to_primary_keys() {
        // A blank option must not resolve to a `""` column: `TableWrite` would
        // find no field index for it and silently write every row to bucket 0.
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("name", DataType::VarChar(VarCharType::string_type()))
                .primary_key(["id"])
                .option("bucket", "4")
                .option("bucket-key", "  ")
                .build()
                .unwrap(),
        );

        assert_eq!(table_schema.bucket_keys(), vec!["id".to_string()]);
    }

    #[test]
    fn test_bucket_key_rename_matches_parsed_names_only() {
        use crate::spec::SchemaChange;

        let schema = Schema::builder()
            .column("a", DataType::Int(IntType::new()))
            .column("b", DataType::Int(IntType::new()))
            .column(" b", DataType::Int(IntType::new()))
            .option("bucket", "4")
            .option("bucket-key", " a , , b")
            .build()
            .unwrap();
        let table = TableSchema::new(0, &schema);
        let renamed = table
            .apply_changes(vec![SchemaChange::rename_column(
                " b".into(),
                "other".into(),
            )])
            .unwrap();
        assert_eq!(renamed.options()[BUCKET_KEY_OPTION], " a , , b");

        // A temporary name need not be representable in the final comma-separated option.
        let renamed = table
            .apply_changes(vec![
                SchemaChange::rename_column("b".into(), "tmp,x".into()),
                SchemaChange::rename_column("tmp,x".into(), "c".into()),
            ])
            .unwrap();
        assert_eq!(renamed.bucket_keys(), ["a", "c"]);
        assert_eq!(renamed.options()[BUCKET_KEY_OPTION], " a , ,c");
    }

    #[test]
    fn test_bucket_key_rename_cannot_bind_to_another_column() {
        use crate::spec::SchemaChange;

        let schema = Schema::builder()
            .column("b", DataType::Int(IntType::new()))
            .column("other", DataType::Int(IntType::new()))
            .option("bucket", "4")
            .option("bucket-key", "b")
            .build()
            .unwrap();
        let table = TableSchema::new(0, &schema);
        for name in [" other", "other,", "other "] {
            assert_config_invalid(
                table.apply_changes(vec![SchemaChange::rename_column("b".into(), name.into())]),
                "bucket-key",
            );
        }
    }

    #[test]
    fn test_bucket_key_rename_respects_option_changes() {
        use crate::spec::SchemaChange;

        let schema = Schema::builder()
            .column("a", DataType::Int(IntType::new()))
            .column("b", DataType::Int(IntType::new()))
            .option("bucket", "4")
            .option("bucket-key", "a")
            .build()
            .unwrap();
        let table = TableSchema::new(0, &schema);
        let updated = table
            .apply_changes(vec![
                SchemaChange::rename_column("a".into(), "x".into()),
                SchemaChange::set_option(BUCKET_KEY_OPTION.into(), " b ".into()),
                SchemaChange::rename_column("b".into(), "y".into()),
            ])
            .unwrap();
        assert_eq!(updated.bucket_keys(), ["y"]);

        let reset = table
            .apply_changes(vec![
                SchemaChange::rename_column("a".into(), "x".into()),
                SchemaChange::remove_option(BUCKET_KEY_OPTION.into()),
            ])
            .unwrap();
        assert!(!reset.options().contains_key(BUCKET_KEY_OPTION));
    }

    #[test]
    fn test_alter_set_unknown_bucket_key_rejected() {
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("name", DataType::VarChar(VarCharType::string_type()))
                .option("bucket", "4")
                .option("bucket-key", "name")
                .build()
                .unwrap(),
        );

        let err = table_schema
            .apply_changes(vec![crate::spec::SchemaChange::set_option(
                BUCKET_KEY_OPTION.to_string(),
                "nmae".to_string(),
            )])
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("nmae") && message.contains("can not be found")),
            "alter setting an unknown bucket key should be rejected, got {err:?}"
        );
    }

    #[test]
    fn test_drop_column_referenced_by_bucket_key_rejected() {
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("name", DataType::VarChar(VarCharType::string_type()))
                .option("bucket", "4")
                .option("bucket-key", "name")
                .build()
                .unwrap(),
        );

        let err = table_schema
            .apply_changes(vec![crate::spec::SchemaChange::drop_column(
                "name".to_string(),
            )])
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::Unsupported { ref message }
                if message.contains("bucket-key") && message.contains("name")),
            "drop of a bucket-key column should be rejected, got {err:?}"
        );
    }

    #[test]
    fn test_csv_format_table_rejects_dropping_non_trailing_column() {
        // A CSV format table reads files positionally; dropping a non-trailing
        // column shifts physical positions and would make the permissive reader
        // silently mis-decode old rows. The trailing column is safe to drop.
        let build = || {
            TableSchema::new(
                0,
                &Schema::builder()
                    .column("id", DataType::Int(IntType::new()))
                    .column("label", DataType::VarChar(VarCharType::string_type()))
                    .column("extra", DataType::VarChar(VarCharType::string_type()))
                    .option("type", "format-table")
                    .option("file.format", "csv")
                    .build()
                    .unwrap(),
            )
        };

        let err = build()
            .apply_changes(vec![crate::spec::SchemaChange::drop_column(
                "label".to_string(),
            )])
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::Unsupported { ref message }
                if message.contains("physical column positions") && message.contains("label")),
            "dropping a non-trailing CSV column should be rejected, got {err:?}"
        );

        // Dropping the trailing column keeps positions aligned and is allowed.
        build()
            .apply_changes(vec![crate::spec::SchemaChange::drop_column(
                "extra".to_string(),
            )])
            .unwrap();
    }

    #[test]
    fn test_csv_format_table_rejects_adding_non_trailing_column() {
        // Symmetric with the drop guard: a CSV format table reads files
        // positionally, so a new column that lands anywhere but last shifts the
        // physical positions of existing files. The permissive reader would then
        // mis-assign old rows (e.g. `(1,"old")` read as `(id, extra, label) =
        // (1,"old",NULL)`). Appending the column at the end is safe.
        let build = || {
            TableSchema::new(
                0,
                &Schema::builder()
                    .column("id", DataType::Int(IntType::new()))
                    .column("label", DataType::VarChar(VarCharType::string_type()))
                    .option("type", "format-table")
                    .option("file.format", "csv")
                    .build()
                    .unwrap(),
            )
        };
        let varchar = || DataType::VarChar(VarCharType::string_type());

        // Inserting after a non-last column, or first, shifts existing positions.
        for column_move in [
            crate::spec::ColumnMove::move_after("extra".to_string(), "id".to_string()),
            crate::spec::ColumnMove::move_first("extra".to_string()),
        ] {
            let err = build()
                .apply_changes(vec![
                    crate::spec::SchemaChange::add_column_with_description_and_column_move(
                        "extra".to_string(),
                        varchar(),
                        String::new(),
                        column_move,
                    ),
                ])
                .unwrap_err();
            assert!(
                matches!(err, crate::Error::Unsupported { ref message }
                    if message.contains("physical column positions") && message.contains("extra")),
                "adding a non-trailing CSV column should be rejected, got {err:?}"
            );
        }

        // Appending the new column (plain add, or an explicit move to last) keeps
        // existing positions, so old files just pad it with null.
        build()
            .apply_changes(vec![crate::spec::SchemaChange::add_column(
                "extra".to_string(),
                varchar(),
            )])
            .unwrap();
        build()
            .apply_changes(vec![
                crate::spec::SchemaChange::add_column_with_description_and_column_move(
                    "extra".to_string(),
                    varchar(),
                    String::new(),
                    crate::spec::ColumnMove::move_last("extra".to_string()),
                ),
            ])
            .unwrap();
    }

    #[test]
    fn test_csv_format_table_partition_columns_excluded_from_physical_shift() {
        // Partition columns are not part of the physical CSV, so the physical
        // layout of `(id, label, pt)` partitioned by `pt` is `(id, label)`.
        // Dropping `label` (last physical) and appending `extra` after it are
        // therefore safe trailing changes and must be accepted.
        let build = || {
            TableSchema::new(
                0,
                &Schema::builder()
                    .column("id", DataType::Int(IntType::new()))
                    .column("label", DataType::VarChar(VarCharType::string_type()))
                    .column("pt", DataType::VarChar(VarCharType::string_type()))
                    .partition_keys(vec!["pt".to_string()])
                    .option("type", "format-table")
                    .option("file.format", "csv")
                    .build()
                    .unwrap(),
            )
        };
        let varchar = || DataType::VarChar(VarCharType::string_type());

        // Dropping the last physical column (pt is partition-excluded) is safe.
        build()
            .apply_changes(vec![crate::spec::SchemaChange::drop_column(
                "label".to_string(),
            )])
            .unwrap();

        // Adding after the last physical column (before only `pt`) is safe.
        build()
            .apply_changes(vec![
                crate::spec::SchemaChange::add_column_with_description_and_column_move(
                    "extra".to_string(),
                    varchar(),
                    String::new(),
                    crate::spec::ColumnMove::move_after("extra".to_string(), "label".to_string()),
                ),
            ])
            .unwrap();

        // A genuine physical shift (dropping `id`, before `label`) is still rejected.
        let err = build()
            .apply_changes(vec![crate::spec::SchemaChange::drop_column(
                "id".to_string(),
            )])
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::Unsupported { ref message }
                if message.contains("physical column positions")),
            "{err:?}"
        );
    }

    #[test]
    fn orc_rejects_decimal256_on_create_and_alter() {
        let decimal =
            |precision| DataType::Decimal(crate::spec::DecimalType::new(precision, 2).unwrap());
        let nested = DataType::Array(ArrayType::new(decimal(39)));
        let schema = Schema::builder()
            .column("amounts", nested.clone())
            .build()
            .unwrap();
        let table = TableSchema::new(0, &schema);
        for (key, value) in [
            ("file.format", "ORC"),
            ("changelog-file.format", "orc"),
            ("file.format.per.level", "0:parquet,1:orc"),
            ("file.format.per.level.1", "orc"),
        ] {
            assert_config_invalid(
                Schema::builder()
                    .column("amounts", nested.clone())
                    .option(key, value)
                    .build(),
                "ORC does not support DECIMAL precision above 38",
            );
            assert_config_invalid(
                table.apply_changes(vec![crate::spec::SchemaChange::set_option(
                    key.into(),
                    value.into(),
                )]),
                "ORC does not support DECIMAL precision above 38",
            );
        }
        Schema::builder()
            .column("amount", decimal(38))
            .option("file.format", "orc")
            .build()
            .unwrap();
    }

    #[test]
    fn hive_bucket_keys_reject_decimal256() {
        for bucket in ["4", "-2"] {
            let ty = DataType::Decimal(crate::spec::DecimalType::new(39, 2).unwrap());
            assert!(Schema::builder()
                .column("k", ty)
                .primary_key(["k"])
                .option("bucket", bucket)
                .option("bucket-function.type", "hive")
                .build()
                .is_err());
        }
    }

    #[test]
    fn test_bucket_key_history_rejects_destructive_column_changes() {
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("bucket_col", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .option("bucket", "4")
                .option("bucket-key", "bucket_col")
                .build()
                .unwrap(),
        );

        for changes in [
            vec![crate::spec::SchemaChange::update_column_type(
                "bucket_col".to_string(),
                DataType::BigInt(crate::spec::BigIntType::new()),
            )],
            vec![
                crate::spec::SchemaChange::remove_option(BUCKET_KEY_OPTION.to_string()),
                crate::spec::SchemaChange::drop_column("bucket_col".to_string()),
            ],
            vec![
                crate::spec::SchemaChange::rename_column(
                    "bucket_col".to_string(),
                    "renamed_bucket_col".to_string(),
                ),
                crate::spec::SchemaChange::update_column_type(
                    "renamed_bucket_col".to_string(),
                    DataType::BigInt(crate::spec::BigIntType::new()),
                ),
            ],
        ] {
            let err = table_schema.apply_changes(changes).unwrap_err();
            assert!(
                matches!(err, crate::Error::Unsupported { ref message }
                    if message.contains("bucket-key column") && message.contains("bucket_col")),
                "expected historical bucket-key protection, got {err:?}"
            );
        }

        let updated = table_schema
            .apply_changes(vec![crate::spec::SchemaChange::update_column_type(
                "value".to_string(),
                DataType::BigInt(crate::spec::BigIntType::new()),
            )])
            .unwrap();
        assert!(matches!(
            updated.fields()[2].data_type(),
            DataType::BigInt(_)
        ));
    }

    #[test]
    fn test_create_schema_rejects_unknown_sequence_field() {
        let err = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("ts", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("sequence.field", "no_such_col")
            .build()
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("no_such_col") && message.contains("can not be found")),
            "sequence.field referencing a missing column should be rejected, got {err:?}"
        );
    }

    #[test]
    fn test_create_schema_rejects_repeated_sequence_field() {
        let err = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("ts", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("sequence.field", "ts,ts")
            .build()
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("ts") && message.contains("repeatedly")),
            "repeated sequence.field should be rejected, got {err:?}"
        );
    }

    #[test]
    fn test_create_schema_rejects_sequence_field_with_first_row() {
        let err = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("ts", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("merge-engine", "first-row")
            .option("sequence.field", "ts")
            .build()
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("FIRST_ROW")),
            "sequence.field with merge-engine=first-row should be rejected, got {err:?}"
        );
    }

    #[test]
    fn test_create_schema_rejects_snapshot_ordering_without_primary_keys() {
        assert_config_invalid(
            Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .option("sequence.snapshot-ordering", "true")
                .option("write-only", "true")
                .build(),
            "primary keys",
        );
    }

    #[test]
    fn test_create_schema_rejects_snapshot_ordering_with_sequence_field() {
        assert_config_invalid(
            Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("ts", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("sequence.snapshot-ordering", "true")
                .option("write-only", "true")
                .option("sequence.field", "ts")
                .build(),
            "sequence.field",
        );
    }

    #[test]
    fn test_create_schema_rejects_snapshot_ordering_without_write_only() {
        for write_only in [None, Some("false")] {
            let mut builder = Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("sequence.snapshot-ordering", "true");
            if let Some(write_only) = write_only {
                builder = builder.option("write-only", write_only);
            }
            assert_config_invalid(builder.build(), "write-only");
        }
    }

    #[test]
    fn test_create_schema_rejects_invalid_snapshot_ordering_boolean() {
        assert_config_invalid(
            Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("sequence.snapshot-ordering", "yes")
                .option("write-only", "true")
                .build(),
            "must be true or false",
        );
    }

    #[test]
    fn test_snapshot_ordering_accepts_pk_with_write_only_and_dynamic_override() {
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("sequence.snapshot-ordering", "true")
            .option("write-only", "true")
            .build()
            .unwrap();
        // Dynamic copies bypass schema validation, so compaction can still
        // override `write-only` at runtime.
        let copied = TableSchema::new(0, &schema).copy_with_options(HashMap::from([(
            "write-only".to_string(),
            "false".to_string(),
        )]));
        assert_eq!(
            copied.options().get("write-only").map(String::as_str),
            Some("false")
        );
        assert_eq!(
            copied
                .options()
                .get("sequence.snapshot-ordering")
                .map(String::as_str),
            Some("true")
        );
    }

    #[test]
    fn dynamic_options_preserve_snapshot_sequence_ordering() {
        // Normal table (unset) cannot dynamically enable snapshot ordering.
        let unset = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .build()
                .unwrap(),
        );
        let copied = unset.copy_with_options(HashMap::from([(
            SNAPSHOT_SEQUENCE_ORDERING_OPTION.into(),
            "true".into(),
        )]));
        assert!(!copied.core_options().snapshot_sequence_ordering().unwrap());
        assert_eq!(
            copied.options().get(SNAPSHOT_SEQUENCE_ORDERING_OPTION),
            None
        );

        // Explicitly false table cannot dynamically enable snapshot ordering.
        let explicit_false = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option(SNAPSHOT_SEQUENCE_ORDERING_OPTION, "false")
                .build()
                .unwrap(),
        );
        let copied = explicit_false.copy_with_options(HashMap::from([(
            SNAPSHOT_SEQUENCE_ORDERING_OPTION.into(),
            "true".into(),
        )]));
        assert!(!copied.core_options().snapshot_sequence_ordering().unwrap());
        assert_eq!(
            copied
                .options()
                .get(SNAPSHOT_SEQUENCE_ORDERING_OPTION)
                .map(String::as_str),
            Some("false")
        );

        // Snapshot-ordered table cannot dynamically disable or drop the option,
        // while mutable options like `write-only` remain overridable.
        let ordered = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option(SNAPSHOT_SEQUENCE_ORDERING_OPTION, "true")
                .option("write-only", "true")
                .build()
                .unwrap(),
        );
        let copied = ordered.copy_with_options(HashMap::from([
            (SNAPSHOT_SEQUENCE_ORDERING_OPTION.into(), "false".into()),
            ("write-only".into(), "false".into()),
        ]));
        assert!(copied.core_options().snapshot_sequence_ordering().unwrap());
        assert_eq!(
            copied.options().get("write-only").map(String::as_str),
            Some("false")
        );
        let replaced = ordered.copy_with_replaced_dynamic_options(HashMap::new());
        assert!(replaced
            .core_options()
            .snapshot_sequence_ordering()
            .unwrap());
    }

    #[test]
    fn test_alter_rejects_enabling_snapshot_ordering_without_primary_keys() {
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .option("write-only", "true")
                .build()
                .unwrap(),
        );
        let error = table_schema
            .apply_changes(vec![crate::spec::SchemaChange::set_option(
                "sequence.snapshot-ordering".to_string(),
                "true".to_string(),
            )])
            .unwrap_err();
        assert!(
            matches!(error, crate::Error::ConfigInvalid { ref message }
                if message.contains("primary keys")),
            "altering a non-PK table to snapshot ordering should be rejected, got {error:?}"
        );
    }

    #[test]
    fn test_alter_set_unknown_sequence_field_rejected() {
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("ts", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .build()
                .unwrap(),
        );

        let err = table_schema
            .apply_changes(vec![crate::spec::SchemaChange::set_option(
                "sequence.field".to_string(),
                "no_such_col".to_string(),
            )])
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("no_such_col") && message.contains("can not be found")),
            "alter setting sequence.field to a missing column should be rejected, got {err:?}"
        );
    }

    #[test]
    fn test_create_schema_rejects_sequence_field_with_cross_partition_update() {
        // PK (id) does not include the partition field (pt): cross-partition
        // update case, where user-defined sequence fields are not supported.
        let err = Schema::builder()
            .column("pt", DataType::Int(IntType::new()))
            .column("id", DataType::Int(IntType::new()))
            .column("ts", DataType::Int(IntType::new()))
            .partition_keys(["pt"])
            .primary_key(["id"])
            .option("sequence.field", "ts")
            .build()
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("cross partition update")),
            "sequence.field with cross-partition update should be rejected, got {err:?}"
        );
    }

    #[test]
    fn test_create_schema_accepts_sequence_field_when_pk_covers_partitions() {
        // PK includes the partition field: not a cross-partition update case.
        let schema = Schema::builder()
            .column("pt", DataType::Int(IntType::new()))
            .column("id", DataType::Int(IntType::new()))
            .column("ts", DataType::Int(IntType::new()))
            .partition_keys(["pt"])
            .primary_key(["pt", "id"])
            .option("sequence.field", "ts")
            .build();

        assert!(
            schema.is_ok(),
            "sequence.field with PK covering partition fields should be accepted, got {schema:?}"
        );
    }

    #[test]
    fn test_alter_set_sequence_field_with_cross_partition_update_rejected() {
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("pt", DataType::Int(IntType::new()))
                .column("id", DataType::Int(IntType::new()))
                .column("ts", DataType::Int(IntType::new()))
                .partition_keys(["pt"])
                .primary_key(["id"])
                .build()
                .unwrap(),
        );

        let err = table_schema
            .apply_changes(vec![crate::spec::SchemaChange::set_option(
                "sequence.field".to_string(),
                "ts".to_string(),
            )])
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("cross partition update")),
            "alter setting sequence.field on cross-partition update table should be rejected, got {err:?}"
        );
    }

    #[test]
    fn test_drop_column_referenced_by_sequence_field_rejected() {
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("ts", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .primary_key(["id"])
                .option("sequence.field", "ts")
                .build()
                .unwrap(),
        );

        let err = table_schema
            .apply_changes(vec![crate::spec::SchemaChange::drop_column(
                "ts".to_string(),
            )])
            .unwrap_err();

        assert!(
            matches!(err, crate::Error::Unsupported { ref message }
                if message.contains("sequence.field") && message.contains("ts")),
            "drop of a sequence.field column should be rejected, got {err:?}"
        );
    }

    #[test]
    fn test_drop_column_removes_field_scoped_agg_options() {
        let table_schema = TableSchema::new(
            0,
            &Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("value", DataType::Int(IntType::new()))
                .column("tag", DataType::VarChar(VarCharType::string_type()))
                .primary_key(["id"])
                .option("merge-engine", "aggregation")
                .option("fields.value.aggregate-function", "sum")
                .option("fields.tag.aggregate-function", "listagg")
                .option("fields.tag.list-agg-delimiter", ";")
                .build()
                .unwrap(),
        );

        let new_schema = table_schema
            .apply_changes(vec![crate::spec::SchemaChange::drop_column(
                "tag".to_string(),
            )])
            .unwrap();

        // The dropped column's field-scoped options are removed...
        assert_eq!(
            new_schema.options().get("fields.tag.aggregate-function"),
            None
        );
        assert_eq!(
            new_schema.options().get("fields.tag.list-agg-delimiter"),
            None
        );
        // ...while the surviving column's option is untouched.
        assert_eq!(
            new_schema
                .options()
                .get("fields.value.aggregate-function")
                .map(String::as_str),
            Some("sum")
        );
        assert!(new_schema.fields().iter().all(|f| f.name() != "tag"));
    }

    #[test]
    fn test_schema_builder_column_row_type() {
        let nested = DataField::new(42, "nested".into(), DataType::Int(IntType::new()))
            .with_description(Some("nested description".into()))
            .with_default_value(Some("7".into()));
        let row_type = RowType::new(vec![nested.clone()]);
        let payload = DataField::new(43, "payload".into(), DataType::Row(row_type))
            .with_description(Some("payload description".into()))
            .with_generation_expression(Some("future_row(id)".into()));
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .field(payload.clone())
            .build()
            .unwrap();

        assert_eq!(schema.fields().len(), 2);
        assert_eq!(schema.fields()[0].id(), 0);
        assert_eq!(schema.fields()[1].id(), 1);
        assert_eq!(
            schema.fields()[1].description(),
            Some("payload description")
        );
        assert_eq!(
            schema.fields()[1].generation_expression(),
            Some("future_row(id)")
        );
        if let DataType::Row(row) = schema.fields()[1].data_type() {
            assert_eq!(row.fields(), &[nested.clone().with_id(2)]);
        } else {
            panic!("expected Row type");
        }

        let changed = TableSchema::new(0, &schema)
            .apply_changes(vec![crate::spec::SchemaChange::add_column(
                "added".into(),
                payload.data_type().clone(),
            )])
            .unwrap();
        assert_eq!(changed.fields()[2].id(), 3);
        assert_eq!(changed.highest_field_id(), 4);
        if let DataType::Row(row) = changed.fields()[2].data_type() {
            assert_eq!(row.fields(), &[nested.with_id(4)]);
        } else {
            panic!("expected Row type");
        }
    }

    #[test]
    fn generated_column_schema_rejects_defaults_and_rowkind() {
        let generated = DataField::new(
            1,
            "generated".into(),
            DataType::VarChar(VarCharType::string_type()),
        )
        .with_generation_expression(Some("UPPER(source)".into()));
        let builder = |field| {
            Schema::builder()
                .column("source", DataType::VarChar(VarCharType::string_type()))
                .field(field)
        };
        for default in ["'value'", ""] {
            assert_config_invalid(
                builder(generated.clone().with_default_value(Some(default.into()))).build(),
                "cannot have a default value",
            );
        }
        assert_config_invalid(
            builder(generated.clone())
                .option("rowkind.field", "generated")
                .build(),
            "cannot be used as rowkind.field",
        );

        let stored = TableSchema::new(0, &builder(generated).build().unwrap());
        assert_config_invalid(
            stored.apply_changes(vec![crate::spec::SchemaChange::set_option(
                "rowkind.field".into(),
                "generated".into(),
            )]),
            "cannot be used as rowkind.field",
        );
        let changed = stored
            .apply_changes(vec![crate::spec::SchemaChange::set_option(
                "rowkind.field".into(),
                "source".into(),
            )])
            .unwrap();
        assert_eq!(changed.fields(), stored.fields());
        assert_eq!(changed.core_options().rowkind_field(), Some("source"));
    }

    #[test]
    fn generated_column_schema_rejects_nested_fields() {
        let nested = DataType::Row(RowType::new(vec![DataField::new(
            1,
            "generated".into(),
            DataType::Int(IntType::new()),
        )
        .with_generation_expression(Some("CAST(id AS INT)".into()))]));
        let string = DataType::VarChar(VarCharType::string_type());
        let schema = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .build()
            .unwrap();
        let stored = TableSchema::new(0, &schema);
        for data_type in [
            nested.clone(),
            DataType::Array(ArrayType::new(nested.clone())),
            DataType::Multiset(MultisetType::new(nested.clone())),
            DataType::Map(MapType::new(nested.clone(), string.clone())),
            DataType::Map(MapType::new(string.clone(), nested.clone())),
            DataType::Row(RowType::new(vec![DataField::new(
                2,
                "container".into(),
                DataType::Array(ArrayType::new(DataType::Map(MapType::new(
                    string,
                    DataType::Multiset(MultisetType::new(nested)),
                )))),
            )])),
        ] {
            assert_config_invalid(
                Schema::builder()
                    .column("id", DataType::Int(IntType::new()))
                    .column("nested", data_type.clone())
                    .build(),
                "Generated columns must be top-level columns",
            );
            let mut json = serde_json::to_value(&schema).unwrap();
            json["fields"][0]["type"] = serde_json::to_value(&data_type).unwrap();
            let decoded: Schema = serde_json::from_value(json).unwrap();
            assert_config_invalid(
                decoded.validate_fields_for_create(),
                "Generated columns must be top-level columns",
            );
            assert_config_invalid(
                stored.apply_changes(vec![crate::spec::SchemaChange::add_column(
                    "nested".into(),
                    data_type,
                )]),
                "Generated columns must be top-level columns",
            );
        }
    }

    #[test]
    fn rowkind_field_accepts_append_tables() {
        Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("op", DataType::VarChar(VarCharType::string_type()))
            .option("rowkind.field", "op")
            .build()
            .unwrap();
    }

    #[test]
    fn rowkind_field_accepts_supported_merge_engines() {
        for engine in ["deduplicate", "first-row", "partial-update", "aggregation"] {
            Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .column("op", DataType::VarChar(VarCharType::string_type()))
                .primary_key(["id"])
                .option("merge-engine", engine)
                .option("rowkind.field", "op")
                .build()
                .unwrap();
        }
    }

    #[test]
    fn bucket_zero_is_rejected() {
        // bucket='0' is taken verbatim and silently disables read-side bucket
        // pruning; Java rejects it as "needs to be greater than 0".
        let err = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .option("bucket", "0")
            .build()
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("greater than 0")),
            "got {err:?}"
        );
    }

    #[test]
    fn bucket_non_integer_is_rejected() {
        // A non-integer would silently fall back to dynamic (-1) rather than the
        // fixed bucketing the user intended.
        let err = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .option("bucket", "abc")
            .build()
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("must be an integer")),
            "got {err:?}"
        );
    }

    #[test]
    fn bucket_dynamic_and_fixed_values_are_accepted() {
        // -1 (dynamic), -2 (postpone) and any value >= 1 stay valid.
        for value in ["-1", "-2", "1", "16"] {
            Schema::builder()
                .column("id", DataType::Int(IntType::new()))
                .option("bucket", value)
                .build()
                .unwrap_or_else(|e| panic!("bucket={value} should be accepted, got {e:?}"));
        }
    }

    #[test]
    fn bucket_padded_value_is_rejected_matching_runtime() {
        // `CoreOptions::bucket()` parses the raw value without trimming and falls
        // back to -1, so a padded `" 4 "` silently runs as dynamic. Validation
        // must use the same grammar and reject it, not persist a value the runtime
        // reads as -1.
        let padded = HashMap::from([("bucket".to_string(), " 4 ".to_string())]);
        assert_eq!(
            CoreOptions::new(&padded).bucket(),
            -1,
            "runtime reads a padded bucket value as dynamic"
        );
        let err = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .option("bucket", " 4 ")
            .build()
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("must be an integer")),
            "got {err:?}"
        );
        // The accepted spelling runs as the fixed count the user asked for.
        let fixed = HashMap::from([("bucket".to_string(), "4".to_string())]);
        assert_eq!(CoreOptions::new(&fixed).bucket(), 4);
    }

    #[test]
    fn rowkind_field_accepts_changelog_producer_input() {
        Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("op", DataType::VarChar(VarCharType::string_type()))
            .primary_key(["id"])
            .option("changelog-producer", "input")
            .option("rowkind.field", "op")
            .build()
            .unwrap();
    }

    #[test]
    fn rowkind_field_rejects_non_string_field() {
        let err = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("op", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("rowkind.field", "op")
            .build()
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("STRING")),
            "got {err:?}"
        );
    }

    #[test]
    fn rowkind_field_rejects_missing_field() {
        let err = Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .primary_key(["id"])
            .option("rowkind.field", "op")
            .build()
            .unwrap_err();
        assert!(
            matches!(err, crate::Error::ConfigInvalid { ref message }
                if message.contains("can not be found")),
            "got {err:?}"
        );
    }

    #[test]
    fn rowkind_field_accepts_valid_deduplicate_table() {
        Schema::builder()
            .column("id", DataType::Int(IntType::new()))
            .column("value", DataType::Int(IntType::new()))
            .column("op", DataType::VarChar(VarCharType::string_type()))
            .primary_key(["id"])
            .option("rowkind.field", "op")
            .build()
            .unwrap();
    }

    #[test]
    fn table_schema_to_schema_round_trips_and_preserves_evolved_field_ids() {
        use crate::spec::SchemaChange;

        let original = Schema::builder()
            .column("pt", DataType::Int(IntType::new()))
            .column("id", DataType::Int(IntType::new()))
            .column_with_description(
                "drop_me",
                DataType::VarChar(VarCharType::string_type()),
                Some("transient".into()),
            )
            .field(
                DataField::new(
                    0,
                    "nested".into(),
                    DataType::Row(RowType::new(vec![DataField::new(
                        0,
                        "inner".into(),
                        DataType::Int(IntType::new()),
                    )])),
                )
                .with_description(Some("nested struct".into())),
            )
            .partition_keys(["pt"])
            .primary_key(["pt", "id"])
            .option("bucket", "4")
            .comment(Some("table comment".into()))
            .build()
            .unwrap();

        let table_schema = TableSchema::new(0, &original);
        assert_eq!(table_schema.to_schema(), original);

        // Evolve so field IDs are non-contiguous and include newly assigned nested IDs.
        let evolved = table_schema
            .apply_changes(vec![
                SchemaChange::drop_column("drop_me".into()),
                SchemaChange::add_column(
                    "added".into(),
                    DataType::Row(RowType::new(vec![DataField::new(
                        0,
                        "leaf".into(),
                        DataType::Int(IntType::new()),
                    )])),
                ),
                SchemaChange::update_comment(Some("updated comment".into())),
            ])
            .unwrap();

        let converted = evolved.to_schema();
        assert_eq!(converted.fields(), evolved.fields());
        assert_eq!(converted.partition_keys(), evolved.partition_keys());
        assert_eq!(converted.primary_keys(), evolved.primary_keys());
        assert_eq!(converted.options(), evolved.options());
        assert_eq!(converted.comment(), evolved.comment());

        // Matches wire-format projection from TableSchema JSON into Schema.
        let json_projected: Schema =
            serde_json::from_value(serde_json::to_value(&evolved).unwrap()).unwrap();
        assert_eq!(converted, json_projected);
    }

    #[test]
    fn table_schema_to_schema_preserves_legacy_stored_schema_verbatim() {
        let mut json = schema_json_with_version(Some(1));
        json["options"] = serde_json::json!({
            "merge-engine": "PARTIAL_UPDATE",
            "type": "iceberg-table",
        });
        let stored: TableSchema = serde_json::from_value(json).unwrap();
        let converted = stored.to_schema();
        assert_eq!(converted.fields(), stored.fields());
        assert_eq!(converted.options(), stored.options());
        assert_eq!(
            converted.options().get("merge-engine").map(String::as_str),
            Some("PARTIAL_UPDATE")
        );
        assert_eq!(
            converted.options().get("type").map(String::as_str),
            Some("iceberg-table")
        );
    }
}
