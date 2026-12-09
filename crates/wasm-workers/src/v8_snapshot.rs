//! The V8 startup snapshot every native V8 isolate is created from.

use deno_core::{JsRuntimeForSnapshot, RuntimeOptions};
use std::sync::OnceLock;

/// Built once per process: a build-time snapshot carries the build host's architecture and crashes cross-compiled binaries.
/// Holds only `deno_core`'s JS bootstrap; Obelisk ops are registered on every isolate.
pub(crate) fn startup_snapshot() -> &'static [u8] {
    static SNAPSHOT: OnceLock<&'static [u8]> = OnceLock::new();
    SNAPSHOT.get_or_init(|| {
        // Own thread and tokio context, as in a build script, away from the caller's isolate thread.
        std::thread::Builder::new()
            .name("obelisk-v8-snapshot".to_string())
            .spawn(|| {
                let tokio = tokio::runtime::Builder::new_current_thread()
                    .enable_time()
                    .build()
                    .expect("snapshot tokio runtime must be created");
                let _guard = tokio.enter();
                &*Box::leak(JsRuntimeForSnapshot::new(RuntimeOptions::default()).snapshot())
            })
            .expect("V8 snapshot thread must be spawned")
            .join()
            .expect("V8 startup snapshot must be created")
    })
}
