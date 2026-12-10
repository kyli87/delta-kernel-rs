//! Validates staged file actions for a declarative transaction.
//!
//! The main components of this module are:
//!
//! 1. A shared plan builder ([`build_plan`]) which unions staged inputs and feeds them to checks.
//! 2. Row-level checks ([`StagedDataCheck`]) which read the shared input schema and project errors
//!    into fixed result slots declared in [`CheckResults`].
//! 3. A shared validation function ([`validate_result`]) which interprets the typed summary using
//!    the selected checks.
//!
//! ## Core Plan Shape
//!
//! The pre-commit validation plan has the following shape:
//!
//! 1. Validate staged schemas and select common input fields plus the table's statistics subtree,
//!    then UNION adds, removes, and matched DV updates into a single input stream.
//! 2. PROJECT a nullable error struct for each check, using its `project_error` expression.
//!    Disabled checks retain their result slots with a null error struct.
//! 3. AGGREGATE into a single summary row, taking the FIRST_NON_NULL error struct for each check.
//!
//! The summary is decoded into [`CheckResults`]. A null error struct means the
//! check passed; a present error struct means it failed, even when all its fields are null.
//! [`validate_result`] examines the summary in selected-check order and returns the first failing
//! check's error.

mod checks;

use std::sync::Arc;

pub(super) use checks::{
    AddFileFieldsCheck, AppendOnlyCheck, ClusteringStatsCheck, DvUpdateCheck, NumRecordsCheck,
    PartitionValuesCheck, RemoveFileFieldsCheck,
};
use checks::{
    AddFileFieldsError, AppendOnlyError, ClusteringStatsError, DvIssue, NumRecordsError,
    PartitionValuesError, RemoveFileFieldsError,
};
use delta_kernel_derive::{ToSchema, TryFromStructData};

use super::one_hot_action;
use crate::actions::deletion_vector::DeletionVectorDescriptor;
use crate::actions::{ADD_NAME, REMOVE_NAME};
use crate::expressions::{
    ColumnName, Expression, Predicate, StructData, col, column_name, lit, null_lit,
};
use crate::plans::ir::nodes::{Agg, Aggregate};
use crate::plans::{Plan, PlanBuilder, PlanExecutor, PlanExecutorExt as _, RelationRef};
use crate::scan::log_replay::{SCAN_ROW_SCHEMA, STATS_PARSED_NAME};
use crate::schema::compare::SchemaComparison;
use crate::schema::{DataType, StructField, StructType, ToSchema, schema_ref};
use crate::{KernelError, KernelResult};

/// Checks selected from the transaction's effective configuration, in validation order.
pub(super) type CheckList = Vec<Box<dyn DynStagedDataCheck>>;

/// One optional failure per check; several checks may fail in the same summary.
#[derive(ToSchema, TryFromStructData)]
pub(super) struct CheckResults {
    dv_issue: Option<DvIssue>,
    pub(super) num_dv_updates: i64,
    add_fields: Option<AddFileFieldsError>,
    remove_fields: Option<RemoveFileFieldsError>,
    partition_values: Option<PartitionValuesError>,
    append_only: Option<AppendOnlyError>,
    num_records: Option<NumRecordsError>,
    clustering_stats: Option<ClusteringStatsError>,
}

/// Defines a row-level pre-commit rule over the shared input schema.
///
/// Each check projects a null error struct if the check passed, or a present error struct if the
/// check failed, even when all error fields are null.
///
/// A check's inputs must be present in the shared input from [`build_input`]. Its
/// [`NAME`](Self::NAME) must match its camelCase schema field in [`CheckResults`].
pub(super) trait StagedDataCheck {
    /// Typed details from a failing row, with conversion and schema derived from its fields.
    type ErrorInfo: TryFrom<StructData, Error = KernelError> + ToSchema;

    /// The camelCase schema field name in [`CheckResults`].
    const NAME: &'static str;
    /// Returns a null error struct for a passing row or a present error struct for a failing row.
    fn project_error(&self) -> Expression;
    /// Constructs an error from this check's typed failure payload.
    fn build_error(sample: &Self::ErrorInfo) -> KernelResult<KernelError>;
    /// Selects this check's typed failure payload.
    fn slot(results: &CheckResults) -> Option<&Self::ErrorInfo>;
}

/// Provides a dyn-compatible interface for selecting and projecting typed checks.
pub(super) trait DynStagedDataCheck {
    /// Returns this check's camelCase schema field name in [`CheckResults`].
    fn name(&self) -> &'static str;
    /// Returns an expression which projects a null error struct if the check passed, or a present
    /// error struct if the check failed.
    fn project_error(&self) -> Expression;
    /// Builds an error from this check's selected payload.
    fn error(&self, results: &CheckResults) -> KernelResult<Option<KernelError>>;
}

impl<C: StagedDataCheck> DynStagedDataCheck for C {
    fn name(&self) -> &'static str {
        C::NAME
    }

    fn project_error(&self) -> Expression {
        StagedDataCheck::project_error(self)
    }

    fn error(&self, results: &CheckResults) -> KernelResult<Option<KernelError>> {
        C::slot(results).map(C::build_error).transpose()
    }
}

/// Builds the summary for the selected checks.
/// `stats_schema` comes from the transaction's table configuration, independently of the checks.
pub(super) fn build_plan(
    adds: &[RelationRef],
    removes: &[RelationRef],
    checks: &[Box<dyn DynStagedDataCheck>],
    stats_schema: &StructType,
    dv_updates: Option<&RelationRef>,
    dedup: bool,
) -> KernelResult<Plan> {
    if checks.is_empty() {
        return Err(KernelError::internal_error(
            "Pre-commit validation requires checks",
        ));
    }
    let input = build_input(adds, removes, stats_schema, dv_updates)?;
    let input = if dedup && dv_updates.is_some() {
        PlanBuilder::union_all([input.clone(), duplicate_actions(input)?])?
    } else {
        input
    };

    let schema = CheckResults::schema_ref();
    for check in checks {
        schema
            .field_at(&ColumnName::new([check.name()]))
            .map_err(|_| invalid_summary(format!("Unknown check: {:?}", check.name())))?;
    }
    let expressions = schema.fields().map(|field| {
        if field.name() == "numDvUpdates" {
            return Expression::case_when(
                [(col!(DV_UPDATE).is_not_null(), lit(1i64))],
                null_lit(DataType::LONG),
            );
        }
        checks
            .iter()
            .filter(|check| check.name() == field.name())
            .map(|check| check.project_error())
            .reduce(|a, b| Expression::coalesce([a, b]))
            .unwrap_or_else(|| null_lit(field.data_type().clone()))
    });
    let project_schema = crate::schema::SchemaStructPatchBuilder::new()
        .replace(
            "numDvUpdates",
            StructField::nullable("numDvUpdates", DataType::LONG),
        )
        .build(schema)?;
    let input = input.project(
        Expression::struct_from(expressions),
        Arc::new(project_schema),
    )?;

    let mut aggregate = Aggregate::ungrouped(input.schema().clone());
    for field in schema.fields() {
        let name = field.name();
        let column = ColumnName::new([name]);
        let agg = if name == "numDvUpdates" {
            Agg::count(column)
        } else {
            Agg::first_non_null(column)
        };
        aggregate = aggregate.aggregate_as(agg, name);
    }
    input.aggregate(aggregate)?.build()
}

pub(super) fn execute_checks(
    executor: &dyn PlanExecutor,
    plan: Plan,
    checks: &CheckList,
) -> KernelResult<u64> {
    let summary: CheckResults = executor.execute_plan_into(plan)?;
    let count = summary.num_dv_updates;
    validate_result(summary, checks)?;
    u64::try_from(count).map_err(|_| KernelError::internal_error("Negative DV update count"))
}

/// Returns the first failing check in selection order.
pub(super) fn validate_result(
    result: CheckResults,
    checks: &[Box<dyn DynStagedDataCheck>],
) -> KernelResult<()> {
    for check in checks {
        if let Some(error) = check.error(&result)? {
            return Err(error);
        }
    }
    Ok(())
}

pub(super) const DV_UPDATE: &str = "dvUpdate";

fn build_input(
    adds: &[RelationRef],
    removes: &[RelationRef],
    stats_schema: &StructType,
    dv_updates: Option<&RelationRef>,
) -> KernelResult<PlanBuilder> {
    let add = schema_ref! {
        nullable "path": STRING,
        nullable "partitionValues": { STRING => nullable STRING },
        nullable "size": LONG,
        nullable "modificationTime": LONG,
        nullable "stats": (stats_schema.clone()),
    };
    let remove = SCAN_ROW_SCHEMA.project(&["path", "size", "deletionVector"])?;
    let dv_update = schema_ref! {
        ..(add.fields()),
        nullable "deletionVector": (DeletionVectorDescriptor::to_schema()),
        nullable "newDeletionVector": (DeletionVectorDescriptor::to_schema()),
        nullable "baseRowId": LONG,
        nullable "defaultRowCommitVersion": LONG,
        nullable "matchError": STRING,
    };
    let schema = schema_ref! {
        nullable ADD_NAME: (add.clone()),
        nullable REMOVE_NAME: (remove.clone()),
        nullable DV_UPDATE: (dv_update.clone()),
    };
    let mut inputs = Vec::new();
    for (action, relations, fields) in [(ADD_NAME, adds, add), (REMOVE_NAME, removes, remove)] {
        let required = fields.leaves(None);
        let (columns, types) = required.as_ref();
        let row =
            Expression::struct_from(fields.field_names().map(|name| Expression::column([name])));
        let row = one_hot_action(&schema, action, row);
        for relation in relations {
            for (column, expected) in columns.iter().zip(types) {
                let actual = relation.schema().field_at(column)?.data_type();
                // Accept non-nullable map values where the input expects nullable values.
                if actual.can_read_as_without_type_widening(expected).is_err() {
                    return Err(KernelError::schema(format!(
                        "Unexpected input type at {column}; expected {expected}, got {actual}"
                    )));
                }
            }
            inputs.push(
                PlanBuilder::relation_source(relation.clone())
                    .project(row.clone(), schema.clone())?,
            );
        }
    }
    if let Some(updates) = dv_updates {
        let stats = updates
            .schema()
            .field_at(&column_name!(STATS_PARSED_NAME))?;
        let row =
            Expression::struct_from(dv_update.fields().map(|field| match field.name().as_str() {
                "stats" => validation_stats(
                    column_name!(STATS_PARSED_NAME),
                    Some(stats.data_type()),
                    field.data_type(),
                ),
                name @ ("partitionValues" | "baseRowId" | "defaultRowCommitVersion") => {
                    Expression::column(["fileConstantValues", name])
                }
                name => Expression::column([name]),
            }));
        inputs.push(
            PlanBuilder::relation_source(updates.clone())
                .project(one_hot_action(&schema, DV_UPDATE, row), schema.clone())?,
        );
    }
    if inputs.is_empty() {
        PlanBuilder::values(schema, vec![])
    } else {
        PlanBuilder::union_all(inputs)
    }
}

fn duplicate_actions(input: PlanBuilder) -> KernelResult<PlanBuilder> {
    let schema = input.schema().clone();
    let marker =
        |predicate| Expression::case_when([(predicate, lit(1i64))], null_lit(DataType::LONG));
    let markers = schema_ref! {
        nullable "path": STRING,
        nullable "add": LONG,
        nullable "remove": LONG,
        nullable "withoutDv": LONG,
    };
    let counts = input
        .filter(col!(DV_UPDATE, "matchError").is_null())?
        .project(
            Expression::struct_from([
                Expression::coalesce([
                    col!("add.path"),
                    col!("remove.path"),
                    col!(DV_UPDATE, "path"),
                ]),
                marker(Predicate::or(
                    col!("add").is_not_null(),
                    col!(DV_UPDATE).is_not_null(),
                )),
                marker(Predicate::or(
                    col!("remove").is_not_null(),
                    col!(DV_UPDATE).is_not_null(),
                )),
                marker(Predicate::and(
                    col!(DV_UPDATE).is_null(),
                    col!("remove.deletionVector").is_null(),
                )),
            ]),
            markers,
        )?
        .aggregate_by([column_name!("path")], |agg| {
            agg.aggregate_as(Agg::count(column_name!("add")), "adds")
                .aggregate_as(Agg::count(column_name!("remove")), "removes")
                .aggregate_as(Agg::count(column_name!("withoutDv")), "withoutDv")
        })?;
    let duplicate = Predicate::or_from(
        ["adds", "removes", "withoutDv"].map(|name| Expression::column([name]).gt(lit(1i64))),
    );
    let DataType::Struct(fields) = schema.field_at(&column_name!(DV_UPDATE))?.data_type() else {
        return Err(KernelError::internal_error("Expected a DV update struct"));
    };
    let error = Expression::struct_from(fields.fields().map(|field| match field.name().as_str() {
        "path" => col!("path"),
        "matchError" => lit("Duplicate file action in deletion vector transaction"),
        _ => null_lit(field.data_type().clone()),
    }));
    counts
        .filter(duplicate)?
        .project(one_hot_action(&schema, DV_UPDATE, error), schema)
}

// A scan may omit table statistics or supply extra fields. Only the checks use the table's layout.
fn validation_stats(path: ColumnName, source: Option<&DataType>, target: &DataType) -> Expression {
    match (source, target) {
        (Some(DataType::Struct(source)), DataType::Struct(target)) => {
            let fields = target.fields().map(|field| {
                let child = path.join(&ColumnName::new([field.name()]));
                validation_stats(
                    child,
                    source.field(field.name()).map(StructField::data_type),
                    field.data_type(),
                )
            });
            Expression::struct_with_nullability_from(
                fields,
                Expression::from(Predicate::is_not_null(path.clone())),
            )
        }
        (Some(source), target) if source == target => Expression::from(path),
        _ => null_lit(target.clone()),
    }
}

fn invalid_summary(message: impl AsRef<str>) -> KernelError {
    KernelError::internal_error(format!(
        "Invalid pre-commit validation result: {}",
        message.as_ref()
    ))
}

#[cfg(test)]
mod tests;
