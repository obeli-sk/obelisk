//! SQL rendering of [`ExecutionStateFilter`], shared by the sqlite and postgres DAOs
//! so that `list_executions` filtering stays consistent with the deployment summary
//! buckets in both implementations.

use concepts::ComponentType;
use concepts::storage::{
    ExecutionStateFilter, LIFECYCLE_ACTIVE, LIFECYCLE_CANCELLING, LIFECYCLE_PAUSED,
    RESULT_KIND_JSON_ERROR, RESULT_KIND_JSON_OK, STATE_BLOCKED_BY_JOIN_SET, STATE_FINISHED,
    STATE_LOCKED, STATE_PENDING_AT,
};
use jiff::Timestamp;

/// Render one filter as a parenthesized SQL condition.
///
/// `now_placeholder` is the SQL placeholder substituted for the timestamp carried by
/// [`ExecutionStateFilter::Pending`] / [`ExecutionStateFilter::Scheduled`].
/// `jsonb_cast` is appended to JSON literals (`"::jsonb"` on postgres, `""` on sqlite).
#[must_use]
pub fn state_filter_to_sql(
    filter: &ExecutionStateFilter,
    now_placeholder: &str,
    jsonb_cast: &str,
) -> String {
    match filter {
        // The active buckets require `lifecycle = 'active'`, which excludes both
        // paused and cancelling rows (mirroring the deployment-summary aggregates).
        ExecutionStateFilter::Locked => {
            format!("(state = '{STATE_LOCKED}' AND lifecycle = '{LIFECYCLE_ACTIVE}')")
        }
        ExecutionStateFilter::Pending { .. } => format!(
            "(state = '{STATE_PENDING_AT}' AND lifecycle = '{LIFECYCLE_ACTIVE}' \
            AND pending_expires_finished <= {now_placeholder})"
        ),
        ExecutionStateFilter::Scheduled { .. } => format!(
            "(state = '{STATE_PENDING_AT}' AND lifecycle = '{LIFECYCLE_ACTIVE}' \
            AND pending_expires_finished > {now_placeholder})"
        ),
        ExecutionStateFilter::Blocked => {
            format!("(state = '{STATE_BLOCKED_BY_JOIN_SET}' AND lifecycle = '{LIFECYCLE_ACTIVE}')")
        }
        ExecutionStateFilter::Paused => format!("(lifecycle = '{LIFECYCLE_PAUSED}')"),
        ExecutionStateFilter::Cancelling => format!("(lifecycle = '{LIFECYCLE_CANCELLING}')"),
        ExecutionStateFilter::Finished => format!("(state = '{STATE_FINISHED}')"),
        ExecutionStateFilter::FinishedOk => format!(
            "(state = '{STATE_FINISHED}' AND result_kind = '{RESULT_KIND_JSON_OK}'{jsonb_cast})"
        ),
        ExecutionStateFilter::FinishedError => format!(
            "(state = '{STATE_FINISHED}' AND result_kind = '{RESULT_KIND_JSON_ERROR}'{jsonb_cast})"
        ),
        ExecutionStateFilter::FinishedExecutionFailure => format!(
            "(state = '{STATE_FINISHED}' AND result_kind IS NOT NULL \
            AND result_kind NOT IN \
            ('{RESULT_KIND_JSON_OK}'{jsonb_cast}, '{RESULT_KIND_JSON_ERROR}'{jsonb_cast}))"
        ),
    }
}

/// Extract the `now` timestamp carried by `Pending`/`Scheduled` filters, if any.
/// All entries must carry the same `now`, see
/// [`concepts::storage::ListExecutionsFilter::state_filters`].
#[must_use]
pub fn state_filters_now(filters: &[ExecutionStateFilter]) -> Option<Timestamp> {
    filters.iter().find_map(|filter| match filter {
        ExecutionStateFilter::Pending { now } | ExecutionStateFilter::Scheduled { now } => {
            Some(*now)
        }
        _ => None,
    })
}

/// Unfinished execution of `t` whose component is not part of the active deployment.
/// Matches nothing while no deployment is active.
#[must_use]
pub fn outdated_predicate(t: &str) -> String {
    format!(
        "({t}.state <> '{STATE_FINISHED}' AND EXISTS (SELECT 1 FROM t_deployment ad \
        WHERE ad.status = 'active' AND NOT EXISTS (SELECT 1 FROM t_deployment_component adc \
        WHERE adc.deployment_id = ad.deployment_id AND adc.component_digest = {t}.component_id_input_digest)))"
    )
}

/// Unfinished execution of `t` that auto-upgrade polling skips: its upgrade to a component of
/// the active deployment failed.
#[must_use]
pub fn upgrade_failed_predicate(t: &str) -> String {
    format!(
        "({t}.state <> '{STATE_FINISHED}' AND {t}.incompatible_digest IS NOT NULL AND EXISTS \
        (SELECT 1 FROM t_deployment ad JOIN t_deployment_component adc ON adc.deployment_id = ad.deployment_id \
        WHERE ad.status = 'active' AND adc.component_digest = {t}.incompatible_digest))"
    )
}

/// `NOT IN` condition excluding the given component types, `None` when empty.
#[must_use]
pub fn exclude_component_types_sql(t: &str, types: &[ComponentType]) -> Option<String> {
    if types.is_empty() {
        return None;
    }
    let list = types
        .iter()
        .map(|ty| format!("'{ty}'"))
        .collect::<Vec<_>>()
        .join(", ");
    Some(format!("{t}.component_type NOT IN ({list})"))
}
