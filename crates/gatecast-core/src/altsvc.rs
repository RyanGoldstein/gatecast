//! Learning that a BACKEND speaks HTTP/3, from its `Alt-Svc` header.
//!
//! ⚠ A port of `gatecast/src/alt-svc.ts`, and it must stay behaviourally
//! identical. A proxy that upgraded a backend on one engine and not the other
//! would make "is HTTP/3 in use?" depend on which listener happened to be
//! configured — and the symptom appears at the BACKEND, far from the setting.
//! `tests/altsvc_conformance.rs` pins the cases both must agree on.
//!
//! The restrictions are the same, for the same reasons: a header from elsewhere
//! is choosing our data path.
//!
//!  - **Per backend, never global.** A header from the APM server says nothing
//!    about Prometheus.
//!  - **`h3` only.** The draft tokens name wire formats we do not implement.
//!  - **`ma` is a MAXIMUM we clamp**, not a value we trust.
//!  - **Opt-out per backend**, changeable at runtime, because the blast radius
//!    of a bad QUIC path is "that backend is down" and someone has to be able
//!    to say no without a release.

use std::collections::{HashMap, HashSet};

/// How long an advertisement may live, whatever the backend asked for.
pub const MAX_LIFETIME_SECS: u64 = 24 * 60 * 60;

/// RFC 7838's default when `ma` is absent.
const DEFAULT_MA_SECS: u64 = 86_400;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Advertisement {
    /// The alt-authority, e.g. `:443` or `h3.example.com:443`.
    pub authority: String,
    /// Unix seconds after which this must not be used.
    pub expires_at: u64,
}

/// What a header said.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Parsed {
    /// An HTTP/3 advertisement.
    Advertised(Advertisement),
    /// RFC 7838's `clear`: forget everything known about this origin.
    ///
    /// ⚠ Distinct from "no h3 here" — one invalidates what we hold, the other
    /// leaves it alone, and folding them together would make a backend unable
    /// to retract an advertisement.
    Clear,
    /// Nothing relevant.
    None,
}

/// Parse an `Alt-Svc` value.
pub fn parse(value: &str, now: u64) -> Parsed {
    let trimmed = value.trim();
    if trimmed.eq_ignore_ascii_case("clear") {
        return Parsed::Clear;
    }

    for entry in split_top_level(trimmed, ',') {
        let parts: Vec<&str> = split_top_level(entry.trim(), ';')
            .into_iter()
            .map(str::trim)
            .filter(|p| !p.is_empty())
            .collect();
        let Some(first) = parts.first() else { continue };

        let Some((protocol, authority)) = first.split_once('=') else { continue };
        // ⚠ EXACTLY `h3`. `h3-29` is a draft with a different wire format and
        // `h3c` is not h3 at all — a prefix match would accept both.
        if protocol.trim() != "h3" {
            continue;
        }
        let authority = unquote(authority.trim());
        if authority.is_empty() {
            continue;
        }

        let mut max_age = DEFAULT_MA_SECS;
        for param in &parts[1..] {
            let Some((key, raw)) = param.split_once('=') else { continue };
            if !key.trim().eq_ignore_ascii_case("ma") {
                continue;
            }
            // ⚠ A malformed or non-positive `ma` falls back to the default
            // rather than being read as 0. `ma=abc` is a broken header, not an
            // instruction to expire immediately, and treating it as expired
            // would make a backend's typo indistinguishable from silence.
            if let Ok(parsed) = unquote(raw.trim()).parse::<u64>() {
                if parsed > 0 {
                    max_age = parsed;
                }
            }
        }

        return Parsed::Advertised(Advertisement {
            authority,
            expires_at: now + max_age.min(MAX_LIFETIME_SECS),
        });
    }
    Parsed::None
}

/// Split on a separator, ignoring separators inside double quotes.
fn split_top_level(value: &str, separator: char) -> Vec<&str> {
    let mut out = Vec::new();
    let mut start = 0;
    let mut in_quotes = false;
    let bytes = value.as_bytes();
    for (index, ch) in value.char_indices() {
        if ch == '"' && (index == 0 || bytes[index - 1] != b'\\') {
            in_quotes = !in_quotes;
        }
        if ch == separator && !in_quotes {
            out.push(&value[start..index]);
            start = index + ch.len_utf8();
        }
    }
    out.push(&value[start..]);
    out
}

fn unquote(value: &str) -> String {
    if value.len() >= 2 && value.starts_with('"') && value.ends_with('"') {
        value[1..value.len() - 1].to_string()
    } else {
        value.to_string()
    }
}

/// What the proxy has learned about its backends, keyed by backend NAME.
///
/// ⚠ By name rather than resolved address: a backend that re-resolves is still
/// the same configured upstream, and losing the advertisement on every DNS
/// change would mean never using it.
#[derive(Debug, Default)]
pub struct UpstreamAltSvc {
    known: HashMap<String, Advertisement>,
    opted_out: HashSet<String>,
}

impl UpstreamAltSvc {
    pub fn new<I, S>(opt_out: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        UpstreamAltSvc {
            known: HashMap::new(),
            opted_out: opt_out.into_iter().map(Into::into).collect(),
        }
    }

    /// Record what a backend response said. Returns true when this CHANGED what
    /// we know — an unchanged header on every response is not news.
    pub fn record(&mut self, backend: &str, header: Option<&str>, now: u64) -> bool {
        if self.opted_out.contains(backend) {
            return false;
        }
        let Some(header) = header else { return false };

        match parse(header, now) {
            Parsed::Clear => self.known.remove(backend).is_some(),
            Parsed::None => false,
            Parsed::Advertised(advertisement) => {
                let changed = self
                    .known
                    .get(backend)
                    .is_none_or(|existing| existing.authority != advertisement.authority);
                self.known.insert(backend.to_string(), advertisement);
                changed
            }
        }
    }

    /// The live HTTP/3 authority for a backend, if any.
    ///
    /// ⚠ Does NOT re-check the opt-out: the invariant is enforced on the two
    /// WRITE paths (`record` refuses, `opt_out` forgets), so an opted-out
    /// backend cannot be in `known`. A read-side check was removed from the
    /// TypeScript twin as unreachable — mutation testing deleted it twice and
    /// every test still passed. If a third way to populate `known` appears, it
    /// checks `opted_out`; here is the note saying so.
    pub fn h3_for(&mut self, backend: &str, now: u64) -> Option<&str> {
        if self.known.get(backend).is_some_and(|a| a.expires_at <= now) {
            // Dropped on READ rather than swept on a timer: a backend we stopped
            // talking to should not keep a timer alive.
            self.known.remove(backend);
        }
        self.known.get(backend).map(|a| a.authority.as_str())
    }

    /// Stop using HTTP/3 for a backend, now, without a restart.
    ///
    /// Forgetting is deliberate: if the opt-out is lifted the backend must
    /// advertise again rather than resuming from a decision taken before
    /// whatever went wrong.
    pub fn opt_out(&mut self, backend: &str) {
        self.opted_out.insert(backend.to_string());
        self.known.remove(backend);
    }

    pub fn allow(&mut self, backend: &str) {
        self.opted_out.remove(backend);
    }

    pub fn is_opted_out(&self, backend: &str) -> bool {
        self.opted_out.contains(backend)
    }

    /// Every backend currently known to speak HTTP/3.
    pub fn live_backends(&mut self, now: u64) -> Vec<String> {
        let names: Vec<String> = self.known.keys().cloned().collect();
        let mut live: Vec<String> = names
            .into_iter()
            .filter(|name| self.h3_for(name, now).is_some())
            .collect();
        live.sort();
        live
    }
}
