use concepts::component_id::{COMPONENT_DIGEST_DUMMY, ComponentDigest};
use concepts::storage::{
    Created, ExecutionEvent, ExecutionLog, ExecutionRequest, JoinSetResponseEventOuter, Locked,
    PendingState, Version,
};
use concepts::{
    ExecutionFailureKind, ExecutionId, FinishedExecutionFailure, SupportedFunctionReturnValue,
};
use rand::rngs::StdRng;
use rand::{Rng as _, SeedableRng as _};
use serde::Serialize;
use serde_json::Value;
use std::str::FromStr;
use std::{env::VarError, fmt};
use tracing::{Event, Subscriber};
use tracing_error::ErrorLayer;
use tracing_subscriber::fmt::{
    FmtContext, FormattedFields,
    format::{self, FormatEvent, FormatFields},
};
use tracing_subscriber::registry::LookupSpan;

pub mod arbitrary;
pub mod manual_sleep;
pub mod sim_clock;

// Fixed ports shared by tests that each bind to their own loopback address.
pub const API_PORT: u16 = 9080;
pub const WEBHOOK_PORT: u16 = 9081;

/// Assign a loopback address in `127.1.0.0/16` by default, or in the given subnet.
///
/// Each address exports a symbol that rejects reuse within a test binary. Test
/// binaries that run in parallel should use different subnets.
#[macro_export]
macro_rules! test_addr {
    ($id:literal) => {
        $crate::test_addr!(1, $id)
    };
    ($subnet:literal, $id:literal) => {{
        #[used]
        #[unsafe(export_name = concat!("__obelisk_it_addr_", $subnet, "_", $id))]
        static ADDRESS: () = ();

        let subnet: u8 = $subnet;
        let id: u16 = $id;
        format!("127.{subnet}.{}.{}", id / 256, id % 256)
    }};
}

static INIT: std::sync::Once = std::sync::Once::new();

struct MessageFirstFormatter;

impl<S, N> FormatEvent<S, N> for MessageFirstFormatter
where
    S: Subscriber + for<'a> LookupSpan<'a>,
    N: for<'a> FormatFields<'a> + 'static,
{
    fn format_event(
        &self,
        ctx: &FmtContext<'_, S, N>,
        mut writer: format::Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        // Format values from the event's's metadata:
        let metadata = event.metadata();
        let timestamp = jiff::Timestamp::now();
        write!(
            &mut writer,
            "{ts} {level: <5} ",
            ts = timestamp.strftime(":%M:%S%.3f"),
            level = metadata.level(),
        )?;

        // file:line
        ctx.field_format().format_fields(writer.by_ref(), event)?;
        if let Some(file) = metadata.file()
            && let Some(line) = metadata.line()
        {
            write!(&mut writer, " {file}:{line} ")?;
        }

        // target
        write!(&mut writer, " Target({}) ", metadata.target())?;

        // Format all the spans in the event's span context.
        if let Some(scope) = ctx.event_scope() {
            for span in scope.from_root() {
                write!(writer, "{}", span.name())?;

                // `FormattedFields` is a formatted representation of the span's
                // fields, which is stored in its extensions by the `fmt` layer's
                // `new_span` method. The fields will have been formatted
                // by the same field formatter that's provided to the event
                // formatter in the `FmtContext`.
                let ext = span.extensions();
                let fields = &ext
                    .get::<FormattedFields<N>>()
                    .expect("will never be `None`");

                // Skip formatting the fields if the span had no fields.
                if !fields.is_empty() {
                    write!(writer, "{{{fields}}}")?;
                }
                write!(writer, ": ")?;
            }
        }
        writeln!(writer)
    }
}

pub fn set_up() {
    INIT.call_once(|| {
        use tracing_subscriber::layer::SubscriberExt;
        use tracing_subscriber::util::SubscriberInitExt;

        std::panic::set_hook(Box::new(utils::panic_hook::tracing_panic_hook));

        // rustls 0.23.48 deprecated the ring provider (no post-quantum kx); we keep ring deliberately.
        #[expect(deprecated)]
        rustls::crypto::ring::default_provider()
            .install_default()
            .expect("default tls provider must be installed");

        let fmt_layer = tracing_subscriber::fmt::layer().event_format(MessageFirstFormatter);

        let builder = tracing_subscriber::registry()
            .with(ErrorLayer::default())
            .with(fmt_layer)
            .with(tracing_subscriber::EnvFilter::from_default_env());

        builder.init();
    });
}

pub fn env_or_default<T: FromStr>(env_var: &str, default: T) -> T {
    std::env::var(env_var)
        .ok()
        .and_then(|val| str::parse(&val).ok())
        .unwrap_or(default)
}

pub fn get_seed() -> Box<dyn Iterator<Item = u64>> {
    match std::env::var("TEST_SEED") {
        Ok(seed) => Box::new(std::iter::once(seed.parse().unwrap())),
        Err(VarError::NotPresent) => {
            let count = env_or_default("TEST_SEED_NUM", 1);
            let mut vec = Vec::with_capacity(count);
            for _ in 0..count {
                let seed = StdRng::from_rng(&mut rand::rng()).random();
                vec.push(seed);
            }
            Box::new(vec.into_iter().inspect(|&seed| {
                println!("\n\n\nTEST_SEED={seed}");
            }))
        }
        _ => unreachable!(),
    }
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct ExecutionLogSanitized {
    pub execution_id: ExecutionId,
    pub events: Vec<ExecutionEvent>,
    pub responses: Vec<JoinSetResponseEventOuter>,
    pub next_version: Version,
    pub pending_state: PendingState,
    pub component_digest: ComponentDigest,
}
impl From<ExecutionLog> for ExecutionLogSanitized {
    fn from(mut value: ExecutionLog) -> Self {
        for event in value.events.as_mut_slice() {
            match &mut event.event {
                ExecutionRequest::Created(Created { component_id, .. })
                | ExecutionRequest::Locked(Locked { component_id, .. }) => {
                    component_id.component_digest = COMPONENT_DIGEST_DUMMY;
                }
                ExecutionRequest::ComponentUpgradeFinished {
                    component_digest, ..
                } => {
                    *component_digest = COMPONENT_DIGEST_DUMMY;
                }
                ExecutionRequest::Finished {
                    retval:
                        SupportedFunctionReturnValue::ExecutionFailure(FinishedExecutionFailure {
                            kind: ExecutionFailureKind::Uncategorized,
                            reason: _,
                            detail,
                        }),
                    ..
                } => {
                    // `execution_error`'s detail (backtrace) removed
                    *detail = None;
                }
                _ => {}
            }
        }

        ExecutionLogSanitized {
            execution_id: value.execution_id,
            events: value.events,
            responses: value.responses.into_iter().map(|resp| resp.event).collect(), // `created_at`, `cursor` removed
            next_version: value.next_version,
            pending_state: value.pending_state,
            component_digest: COMPONENT_DIGEST_DUMMY,
        }
    }
}

pub fn redact_component_digest(value: Value) -> Value {
    match value {
        Value::Array(items) => {
            Value::Array(items.into_iter().map(redact_component_digest).collect())
        }
        Value::Object(map) => Value::Object(
            map.into_iter()
                .map(|(key, value)| {
                    if key == "component_digest" && value.is_string() {
                        (key, Value::String("sha256:<REDACTED>".to_string()))
                    } else {
                        (key, redact_component_digest(value))
                    }
                })
                .collect(),
        ),
        other => other,
    }
}

/// Sanitize dynamic fields in a JSON value for snapshot testing.
pub fn sanitize_json(value: &Value) -> Value {
    match value {
        Value::String(s) => {
            if s.starts_with("E_") && s.len() > 4 {
                Value::String("E_<REDACTED>".to_string())
            } else if s.starts_with("Dep_") && s.len() > 6 {
                Value::String("Dep_<REDACTED>".to_string())
            } else if s.starts_with("R_") && s.len() > 4 {
                Value::String("R_<REDACTED>".to_string())
            } else if s.starts_with("Run_") && s.len() > 6 {
                Value::String("Run_<REDACTED>".to_string())
            } else if s.starts_with("Exr_") && s.len() > 6 {
                Value::String("Exr_<REDACTED>".to_string())
            } else if s.starts_with("sha256:") {
                Value::String("sha256:<REDACTED>".to_string())
            } else if s.parse::<jiff::Timestamp>().is_ok() {
                Value::String("<TIMESTAMP>".to_string())
            } else {
                value.clone()
            }
        }
        Value::Array(arr) => Value::Array(arr.iter().map(sanitize_json).collect()),
        Value::Object(map) => {
            let mut new_map = serde_json::Map::new();
            for (k, v) in map {
                new_map.insert(k.clone(), sanitize_json(v));
            }
            Value::Object(new_map)
        }
        _ => value.clone(),
    }
}
