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

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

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

/// Takes the place of printing: a host that logs structured lines (JSON)
/// hands gatecast's own lines to its logger. ⇄ TypeScript `ServerOptions.logger`.
pub type Logger = Arc<dyn Fn(Level, &str) + Send + Sync>;

static LOGGER: RwLock<Option<Logger>> = RwLock::new(None);

/// Install (or, with `None`, remove) the logger. Returns the previous one.
pub fn set_logger(logger: Option<Logger>) -> Option<Logger> {
    std::mem::replace(&mut *LOGGER.write().unwrap_or_else(|e| e.into_inner()), logger)
}

static TIMESTAMPS: AtomicBool = AtomicBool::new(false);

/// Start each printed line with the time, ISO 8601 in UTC
/// (`2026-12-09T21:30:00.123Z `), so gatecast's lines can be lined up with a
/// backend's. Off by default. Lines handed to a [`Logger`] are not stamped (it
/// keeps its own time), nor is what the [`Sink`] receives.
/// ⇄ TypeScript `setLogTimestamps` (`ServerOptions.logTimestamps`).
pub fn set_timestamps(on: bool) {
    TIMESTAMPS.store(on, Ordering::Relaxed);
}

/// `new Date(ms).toISOString()` — `YYYY-MM-DDTHH:MM:SS.mmmZ`, for `ms` since
/// the Unix epoch.
pub fn iso_utc(ms: u64) -> String {
    let secs = ms / 1000;
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    // Howard Hinnant's civil_from_days.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!("{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z", rem / 3600, (rem % 3600) / 60, rem % 60, ms % 1000)
}

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

/// Print `message` at `level` — or hand it to the logger, when one is
/// installed — then pass it to the sink.
pub fn emit(level: Level, message: &str) {
    let logger = LOGGER.read().unwrap_or_else(|e| e.into_inner()).clone();
    let stamp = if TIMESTAMPS.load(Ordering::Relaxed) { format!("{} ", iso_utc(now_ms())) } else { String::new() };
    match (logger, level) {
        (Some(logger), level) => logger(level, message),
        (None, Level::Info) => println!("{stamp}{message}"),
        (None, Level::Warn | Level::Error) => eprintln!("{stamp}{message}"),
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

    /// The sink and logger are process-wide: the tests that swap them take turns.
    static SWAPPING: Mutex<()> = Mutex::new(());

    #[test]
    fn every_line_reaches_the_sink_with_its_level_and_none_after_removal() {
        let _turn = SWAPPING.lock().unwrap_or_else(|e| e.into_inner());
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

    #[test]
    fn iso_utc_is_javascripts_to_iso_string() {
        assert_eq!(iso_utc(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(iso_utc(1_796_851_800_123), "2026-12-09T21:30:00.123Z");
        assert_eq!(iso_utc(951_782_400_000), "2000-02-29T00:00:00.000Z");
    }

    #[test]
    fn a_logger_takes_the_place_of_printing_and_the_sink_still_sees_each_line() {
        let _turn = SWAPPING.lock().unwrap_or_else(|e| e.into_inner());
        let logged: Arc<Mutex<Vec<(Level, String)>>> = Arc::default();
        let into = Arc::clone(&logged);
        let seen: Arc<Mutex<Vec<(Level, String)>>> = Arc::default();
        let sink = Arc::clone(&seen);
        let before_sink = set_sink(Some(Arc::new(move |level, line: &str| sink.lock().unwrap().push((level, line.to_string())))));
        let before = set_logger(Some(Arc::new(move |level, line: &str| into.lock().unwrap().push((level, line.to_string())))));
        crate::dp_warn!("logged {}", 3);
        set_logger(before);
        set_sink(before_sink);
        let mine = |v: &Arc<Mutex<Vec<(Level, String)>>>| v.lock().unwrap().iter().filter(|(_, l)| l == "logged 3").cloned().collect::<Vec<_>>();
        assert_eq!(mine(&logged), vec![(Level::Warn, "logged 3".to_string())]);
        assert_eq!(mine(&seen), vec![(Level::Warn, "logged 3".to_string())]);
    }
}
