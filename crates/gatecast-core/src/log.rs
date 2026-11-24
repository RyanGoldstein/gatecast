//! The proxy's console — TypeScript's `console.log` / `warn` / `error`, and the
//! hook its `overrideConsole` hangs off.
//!
//! [`dp_info!`], [`dp_warn!`] and [`dp_error!`] print exactly what the
//! `println!`/`eprintln!` they replace printed (info to stdout, the rest to
//! stderr), then hand the line to the installed [`Sink`], if any. A host that
//! wants log records sets one — `gatecast_proxy::log::override_console` turns each
//! line into an OpenTelemetry log record, as TypeScript's `overrideConsole`
//! does — and nothing is installed by default: printing is all that happens.
//!
//! Prefixed names, so a host crate's `log`/`tracing` macros never collide.

use std::sync::{Arc, RwLock};

/// TypeScript's three console methods.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Level {
    /// `console.log` — stdout, `INFO`.
    Info,
    /// `console.warn` — stderr, `WARN`.
    Warn,
    /// `console.error` — stderr, `ERROR`.
    Error,
}

/// Receives every line after it is printed.
pub type Sink = Arc<dyn Fn(Level, &str) + Send + Sync>;

static SINK: RwLock<Option<Sink>> = RwLock::new(None);

/// Install (or, with `None`, remove) the sink. Returns the previous one.
pub fn set_sink(sink: Option<Sink>) -> Option<Sink> {
    std::mem::replace(&mut *SINK.write().unwrap_or_else(|e| e.into_inner()), sink)
}

/// Print `message` at `level`, then pass it to the sink.
pub fn emit(level: Level, message: &str) {
    match level {
        Level::Info => println!("{message}"),
        Level::Warn | Level::Error => eprintln!("{message}"),
    }
    let sink = SINK.read().unwrap_or_else(|e| e.into_inner()).clone();
    if let Some(sink) = sink {
        sink(level, message);
    }
}

/// `console.log`.
#[macro_export]
macro_rules! dp_info {
    ($($arg:tt)*) => { $crate::log::emit($crate::log::Level::Info, &format!($($arg)*)) };
}

/// `console.warn`.
#[macro_export]
macro_rules! dp_warn {
    ($($arg:tt)*) => { $crate::log::emit($crate::log::Level::Warn, &format!($($arg)*)) };
}

/// `console.error`.
#[macro_export]
macro_rules! dp_error {
    ($($arg:tt)*) => { $crate::log::emit($crate::log::Level::Error, &format!($($arg)*)) };
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    #[test]
    fn every_line_reaches_the_sink_with_its_level_and_none_after_removal() {
        let seen: Arc<Mutex<Vec<(Level, String)>>> = Arc::default();
        let sink = Arc::clone(&seen);
        let before = set_sink(Some(Arc::new(move |level, line: &str| sink.lock().unwrap().push((level, line.to_string())))));
        crate::dp_info!("a {}", 1);
        crate::dp_warn!("b");
        crate::dp_error!("c");
        set_sink(before);
        crate::dp_error!("after");
        let seen = seen.lock().unwrap().clone();
        // Other tests may log concurrently; ours arrive in order.
        let ours: Vec<_> = seen.into_iter().filter(|(_, l)| ["a 1", "b", "c", "after"].contains(&l.as_str())).collect();
        assert_eq!(ours, vec![(Level::Info, "a 1".into()), (Level::Warn, "b".into()), (Level::Error, "c".into())]);
    }
}
