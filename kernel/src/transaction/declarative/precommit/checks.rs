use delta_kernel_derive::{ToSchema, TryFromStructData};

use super::{CheckResults, DV_UPDATE, StagedDataCheck, invalid_summary};
use crate::actions::{MAX_VALUES, MIN_VALUES, NULL_COUNT};
use crate::expressions::{ColumnName, Expression, Predicate, col, lit, null_lit};
use crate::schema::DataType;
use crate::transaction::stats_verifier::{self, column_types_for};
use crate::utils::require;
use crate::{KernelError, KernelResult};

// TODO: Return structured DeltaError conditions for validation failures instead of generic
// KernelError::InvalidTransactionState messages.

/// Requires every staged add to have a nonempty path, a non-negative size, and a modification time.
/// The materialized error contains `path`, `size`, and `modification_time` from a failing row,
/// including nulls for missing fields.
pub(in crate::transaction::declarative) struct AddFileFieldsCheck(
    pub(in crate::transaction::declarative) &'static str,
);

/// The file fields retained when an add fails validation.
#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct AddFileFieldsError {
    path: Option<String>,
    size: Option<i64>,
    modification_time: Option<i64>,
}

impl StagedDataCheck for AddFileFieldsCheck {
    type ErrorInfo = AddFileFieldsError;

    const NAME: &'static str = "addFields";

    fn slot(results: &CheckResults) -> Option<&Self::ErrorInfo> {
        results.add_fields.as_ref()
    }

    fn project_error(&self) -> Expression {
        let path = Expression::column([self.0, "path"]);
        let size = Expression::column([self.0, "size"]);
        let modified = Expression::column([self.0, "modificationTime"]);
        let is_failed = Predicate::and(
            Expression::column([self.0]).is_not_null(),
            Predicate::or_from([
                path.clone().is_null(),
                path.clone().eq(lit("")),
                size.clone().is_null(),
                size.clone().lt(lit(0i64)),
                modified.clone().is_null(),
            ]),
        );
        Expression::struct_with_nullability_from(
            [path, size, modified],
            Expression::from(is_failed),
        )
    }

    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError> {
        let context = file_context(sample.path.as_deref());
        let Some(path) = sample.path.as_deref() else {
            return Ok(KernelError::invalid_transaction_state(format!(
                "AddFile {context} is missing required field 'path'"
            )));
        };
        if path.is_empty() {
            return Ok(KernelError::invalid_transaction_state(format!(
                "AddFile {context} has an empty path"
            )));
        }
        let Some(size) = sample.size else {
            return Ok(KernelError::invalid_transaction_state(format!(
                "AddFile {context} is missing required field 'size'"
            )));
        };
        if size < 0 {
            return Ok(KernelError::invalid_transaction_state(format!(
                "AddFile {context} has negative size {size}; size must be non-negative"
            )));
        }
        if sample.modification_time.is_none() {
            return Ok(KernelError::invalid_transaction_state(format!(
                "AddFile {context} is missing required field 'modificationTime'"
            )));
        }
        Err(invalid_summary("Field sample satisfies its check"))
    }
}

/// Requires every staged remove to have a nonempty path and a non-negative size.
/// The materialized error contains `path` and `size` from a failing row, including nulls for
/// missing fields.
pub(in crate::transaction::declarative) struct RemoveFileFieldsCheck;

/// The file fields retained when a remove fails validation.
#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct RemoveFileFieldsError {
    path: Option<String>,
    size: Option<i64>,
}

impl StagedDataCheck for RemoveFileFieldsCheck {
    type ErrorInfo = RemoveFileFieldsError;

    const NAME: &'static str = "removeFields";

    fn slot(results: &CheckResults) -> Option<&Self::ErrorInfo> {
        results.remove_fields.as_ref()
    }

    fn project_error(&self) -> Expression {
        let is_failed = Predicate::and(
            col!("remove").is_not_null(),
            Predicate::or_from([
                Predicate::is_null(col!("remove.path")),
                Predicate::eq(col!("remove.path"), lit("")),
                Predicate::is_null(col!("remove.size")),
                Predicate::lt(col!("remove.size"), lit(0i64)),
            ]),
        );
        Expression::struct_with_nullability_from(
            [col!("remove.path"), col!("remove.size")],
            Expression::from(is_failed),
        )
    }

    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError> {
        let context = file_context(sample.path.as_deref());
        let Some(path) = sample.path.as_deref() else {
            return Ok(KernelError::invalid_transaction_state(format!(
                "RemoveFile {context} is missing required field 'path'"
            )));
        };
        if path.is_empty() {
            return Ok(KernelError::invalid_transaction_state(format!(
                "RemoveFile {context} has an empty path"
            )));
        }
        let Some(size) = sample.size else {
            return Ok(KernelError::invalid_transaction_state(format!(
                "RemoveFile {context} is missing required field 'size'"
            )));
        };
        if size < 0 {
            return Ok(KernelError::invalid_transaction_state(format!(
                "RemoveFile {context} has negative size {size}; size must be non-negative"
            )));
        }
        Err(invalid_summary("Field sample satisfies its check"))
    }
}

/// Rejects every staged remove when selected for an append-only, data-changing transaction.
/// The materialized error contains the remove `path`, which may be null.
pub(in crate::transaction::declarative) struct AppendOnlyCheck(
    pub(in crate::transaction::declarative) &'static str,
);

/// The removed file rejected by an append-only check.
#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct AppendOnlyError {
    path: Option<String>,
}

impl StagedDataCheck for AppendOnlyCheck {
    type ErrorInfo = AppendOnlyError;

    const NAME: &'static str = "appendOnly";

    fn slot(results: &CheckResults) -> Option<&Self::ErrorInfo> {
        results.append_only.as_ref()
    }

    fn project_error(&self) -> Expression {
        Expression::struct_with_nullability_from(
            [Expression::column([self.0, "path"])],
            Expression::from(Expression::column([self.0]).is_not_null()),
        )
    }

    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError> {
        Ok(KernelError::invalid_transaction_state(format!(
            "Append-only table cannot remove file {} when data_change is true",
            file_context(sample.path.as_deref())
        )))
    }
}

/// Requires every staged add to have a non-null, non-negative `stats.numRecords` value.
/// The materialized error contains the add `path` and the invalid `num_records` value.
pub(in crate::transaction::declarative) struct NumRecordsCheck(
    pub(in crate::transaction::declarative) &'static str,
);

/// The file and record count retained when record-count validation fails.
#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct NumRecordsError {
    path: Option<String>,
    num_records: Option<i64>,
}

impl StagedDataCheck for NumRecordsCheck {
    type ErrorInfo = NumRecordsError;

    const NAME: &'static str = "numRecords";

    fn slot(results: &CheckResults) -> Option<&Self::ErrorInfo> {
        results.num_records.as_ref()
    }

    fn project_error(&self) -> Expression {
        let count = Expression::column([self.0, "stats", "numRecords"]);
        let is_failed = Predicate::and(
            Expression::column([self.0]).is_not_null(),
            Predicate::or(count.clone().is_null(), count.clone().lt(lit(0i64))),
        );
        Expression::struct_with_nullability_from(
            [Expression::column([self.0, "path"]), count],
            Expression::from(is_failed),
        )
    }

    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError> {
        match sample.num_records {
            None => Ok(KernelError::invalid_transaction_state(format!(
                "AddFile {} is missing required statistics 'numRecords'",
                file_context(sample.path.as_deref())
            ))),
            Some(count) if count < 0 => Ok(KernelError::invalid_transaction_state(format!(
                "AddFile {} has negative numRecords {count}; numRecords must be non-negative",
                file_context(sample.path.as_deref())
            ))),
            Some(_) => Err(invalid_summary("Record count is non-negative")),
        }
    }
}

/// Requires `nullCount` for every physical clustering column on each staged add. When `numRecords`
/// is missing or differs from `nullCount`, it also requires both `minValues` and `maxValues`.
/// The error retains one failing file/column pair: `path`, `num_records`, the physical `column`
/// name, `null_count`, and `has_min` and `has_max` Booleans. It does not retain the bound values.
pub(in crate::transaction::declarative) struct ClusteringStatsCheck {
    action: &'static str,
    columns: Vec<ColumnName>,
}

/// The failing file and physical column, with counts and bound-presence flags.
#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct ClusteringStatsError {
    path: Option<String>,
    num_records: Option<i64>,
    column: String,
    null_count: Option<i64>,
    has_min: bool,
    has_max: bool,
}

impl ClusteringStatsCheck {
    /// Creates a check for physical columns and their types, rejecting unsupported stats types.
    pub(in crate::transaction::declarative) fn new(
        action: &'static str,
        columns: impl IntoIterator<Item = (ColumnName, DataType)>,
    ) -> KernelResult<Self> {
        let columns = columns
            .into_iter()
            .map(|(column, data_type)| {
                column_types_for(&data_type)?;
                Ok(column)
            })
            .collect::<KernelResult<Vec<_>>>()?;
        if columns.is_empty() {
            return Err(KernelError::internal_error(
                "Clustering statistics validation requires columns",
            ));
        }
        Ok(Self { action, columns })
    }

    fn project_column_error(&self, column: &ColumnName) -> Expression {
        let stat = |category| {
            let path = stats_verifier::build_stat_path(column, category);
            Expression::from(ColumnName::new([self.action]).join(&path))
        };
        let count = Expression::column([self.action, "stats", "numRecords"]);
        // A missing record count requires both bounds, just like unequal non-null counts.
        let needs_bounds =
            Predicate::or(count.clone().is_null(), count.clone().ne(stat(NULL_COUNT)));
        let missing_bounds = Predicate::or(
            Predicate::is_null(stat(MIN_VALUES)),
            Predicate::is_null(stat(MAX_VALUES)),
        );
        let is_failed = Predicate::and(
            Expression::column([self.action]).is_not_null(),
            Predicate::or(
                Predicate::is_null(stat(NULL_COUNT)),
                Predicate::and(needs_bounds, missing_bounds),
            ),
        );
        Expression::struct_with_nullability_from(
            [
                Expression::column([self.action, "path"]),
                count,
                lit(column.to_string()),
                stat(NULL_COUNT),
                Predicate::is_not_null(stat(MIN_VALUES)).into(),
                Predicate::is_not_null(stat(MAX_VALUES)).into(),
            ],
            Expression::from(is_failed),
        )
    }
}

impl StagedDataCheck for ClusteringStatsCheck {
    type ErrorInfo = ClusteringStatsError;

    const NAME: &'static str = "clusteringStats";

    fn slot(results: &CheckResults) -> Option<&Self::ErrorInfo> {
        results.clustering_stats.as_ref()
    }

    fn project_error(&self) -> Expression {
        // All columns share one fixed error shape, with the failing column carried as data.
        Expression::coalesce(
            self.columns
                .iter()
                .map(|column| self.project_column_error(column)),
        )
    }

    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError> {
        let nr = sample.num_records;
        let nc = sample.null_count;
        let column = &sample.column;
        let mut missing = Vec::new();
        if nc.is_none() {
            missing.push("nullCount");
        }
        let needs_bounds = nr.is_none() || nc.is_none() || nr != nc;
        if needs_bounds && !sample.has_min {
            missing.push("minValues");
        }
        if needs_bounds && !sample.has_max {
            missing.push("maxValues");
        }
        if missing.is_empty() {
            return Err(invalid_summary(
                "Clustering sample has all required statistics",
            ));
        }
        Ok(KernelError::invalid_transaction_state(format!(
            "AddFile {} is missing statistics [{}] for physical column '{}'",
            file_context(sample.path.as_deref()),
            missing.join(", "),
            column,
        )))
    }
}

/// Requires every staged add to have a non-null `partitionValues` map with the table's physical
/// partition columns as keys. A key with a NULL value still counts as present. The materialized
/// error contains the add `path` and the expected partition column names.
pub(in crate::transaction::declarative) struct PartitionValuesCheck {
    action: &'static str,
    columns: Vec<String>,
}

/// The rejected add's path and the expected physical partition column names.
#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct PartitionValuesError {
    path: Option<String>,
    expected_columns: Option<String>,
}

impl PartitionValuesCheck {
    /// Creates a check for the table's physical partition column names, which may be empty.
    pub(in crate::transaction::declarative) fn new(
        action: &'static str,
        columns: impl IntoIterator<Item = String>,
    ) -> KernelResult<Self> {
        let columns: Vec<String> = columns.into_iter().collect();
        require!(
            i32::try_from(columns.len()).is_ok(),
            KernelError::internal_error(
                "Too many partition columns for partition values validation"
            )
        );
        Ok(Self { action, columns })
    }

    fn mismatch(&self, values: Expression) -> Predicate {
        // `new` checks that the column count fits in an i32.
        let num_columns = self.columns.len() as i32;
        let mut mismatches = vec![
            // `MAP_LEN` and `MAP_HAS_KEY` return NULL for a NULL map.
            Predicate::is_null(values.clone()),
            Predicate::ne(values.clone().map_len(), lit(num_columns)),
        ];
        for column in &self.columns {
            mismatches.push(Predicate::not(Predicate::map_has_key(
                values.clone(),
                lit(column.as_str()),
            )));
        }
        Predicate::or_from(mismatches)
    }
}

impl StagedDataCheck for PartitionValuesCheck {
    type ErrorInfo = PartitionValuesError;

    const NAME: &'static str = "partitionValues";

    fn slot(results: &CheckResults) -> Option<&Self::ErrorInfo> {
        results.partition_values.as_ref()
    }

    /// Fails an add when its `partitionValues` map is NULL, has a different number of entries than
    /// the table has partition columns, or is missing one of the partition columns as a key:
    ///
    /// ```text
    /// action IS NOT NULL AND OR(
    ///     partitionValues IS NULL,
    ///     MAP_LEN(partitionValues) != N,
    ///     NOT MAP_HAS_KEY(partitionValues, column_1), ...)
    /// ```
    ///
    /// A map with exactly N entries that contains all N columns has no other keys, so this also
    /// rejects extra and duplicate keys.
    fn project_error(&self) -> Expression {
        let is_failed = Predicate::and(
            Expression::column([self.action]).is_not_null(),
            self.mismatch(Expression::column([self.action, "partitionValues"])),
        );
        Expression::struct_with_nullability_from(
            [
                Expression::column([self.action, "path"]),
                lit(self.columns.join(", ")),
            ],
            Expression::from(is_failed),
        )
    }

    fn build_error(sample: &PartitionValuesError) -> KernelResult<KernelError> {
        let context = file_context(sample.path.as_deref());
        let expected = sample.expected_columns.as_deref().unwrap_or("");
        Ok(KernelError::invalid_partition_values(format!(
            "AddFile {context} has partitionValues that do not match the table's physical \
             partition columns [{expected}]"
        )))
    }
}

/// Checks the matched scan row and the replacement descriptor before generating file actions.
pub(in crate::transaction::declarative) struct DvUpdateCheck {
    pub(in crate::transaction::declarative) row_tracking: bool,
    pub(in crate::transaction::declarative) dedup: bool,
}

#[derive(ToSchema, TryFromStructData)]
pub(in crate::transaction::declarative) struct DvIssue {
    message: String,
}

impl StagedDataCheck for DvUpdateCheck {
    type ErrorInfo = DvIssue;
    const NAME: &'static str = "dvIssue";

    fn project_error(&self) -> Expression {
        let storage_type = col!(DV_UPDATE, "newDeletionVector.storageType");
        let supported_types = [
            "i",
            "u",
            "p",
            #[cfg(feature = "adaptive-metadata-in-dev")]
            "r",
        ];
        let mut issues = vec![
            (
                col!(DV_UPDATE, "matchError").is_not_null(),
                col!(DV_UPDATE, "matchError"),
            ),
            (
                Predicate::or_from([
                    storage_type.clone().is_null(),
                    Predicate::and_from(
                        supported_types.map(|marker| storage_type.clone().ne(lit(marker))),
                    ),
                    col!(DV_UPDATE, "newDeletionVector.pathOrInlineDv").is_null(),
                    col!(DV_UPDATE, "newDeletionVector.sizeInBytes").is_null(),
                    col!(DV_UPDATE, "newDeletionVector.cardinality").is_null(),
                    col!(DV_UPDATE, "newDeletionVector.sizeInBytes").lt(lit(0i32)),
                    col!(DV_UPDATE, "newDeletionVector.cardinality").lt(lit(0i64)),
                    col!(DV_UPDATE, "newDeletionVector.offset").lt(lit(0i32)),
                    Predicate::and(
                        col!(DV_UPDATE, "newDeletionVector.storageType").eq(lit("i")),
                        col!(DV_UPDATE, "newDeletionVector.offset").is_not_null(),
                    ),
                ]),
                lit("Invalid deletion vector descriptor or path"),
            ),
        ];
        if self.row_tracking {
            issues.push((
                Predicate::or_from(
                    ["baseRowId", "defaultRowCommitVersion"]
                        .into_iter()
                        .flat_map(|name| {
                            let value = Expression::column([DV_UPDATE, name]);
                            [value.clone().is_null(), value.lt(lit(0i64))]
                        }),
                ),
                lit("Invalid row-tracking metadata for DV update"),
            ));
        }
        if self.dedup {
            let different = ["storageType", "pathOrInlineDv", "offset"].map(|field| {
                Expression::column([DV_UPDATE, "newDeletionVector", field])
                    .distinct(Expression::column([DV_UPDATE, "deletionVector", field]))
            });
            issues.push((
                Predicate::not(Predicate::or_from(different)),
                lit("Invalid unchanged deletion vector for DV update"),
            ));
        }
        let message = Expression::case_when(issues, null_lit(DataType::STRING));
        Expression::struct_with_nullability_from(
            [message.clone()],
            Expression::from(Predicate::and(
                col!(DV_UPDATE).is_not_null(),
                message.is_not_null(),
            )),
        )
    }

    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError> {
        Ok(KernelError::invalid_transaction_state(&sample.message))
    }

    fn slot(results: &CheckResults) -> Option<&Self::ErrorInfo> {
        results.dv_issue.as_ref()
    }
}

fn file_context(path: Option<&str>) -> String {
    path.map(|p| format!("for '{p}'"))
        .unwrap_or_else(|| "with missing path".to_owned())
}
