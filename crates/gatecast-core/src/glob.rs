//! Glob matching, byte-compatible with `globToRegex` in `gatecast/src/router.ts`.
//!
//! Semantics:
//!   `**` matches any sequence, `/` included
//!   `*`  matches any sequence NOT containing `/`
//!   everything else is a literal, regex metacharacters included
//!   the match is anchored at both ends
//!
//! **Deliberately a different algorithm from the TypeScript one.** That compiles
//! the pattern to a regex; this backtracks over tokens. Porting the regex
//! translation would reproduce any bug it has, and the conformance suite would
//! then agree on the wrong answer — which is worse than having one
//! implementation, because it looks like evidence.

/// One unit of a compiled pattern.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Token {
    /// A literal character.
    Char(char),
    /// `*` — any run of characters, stopping at `/`.
    Star,
    /// `**` — any run of characters, `/` included.
    DoubleStar,
}

/// A pattern compiled once, matchable many times.
///
/// Carries its own separator set, because paths and topics do not share one.
/// Paths separate on `/` and treat `.` as an ordinary character; topics here are
/// dot-delimited, so a `*` that did not stop at `.` made `user.*` match
/// `user.42.private` — over-delivery, which is a privacy bug and a silent one.
#[derive(Debug, Clone)]
pub struct Pattern {
    tokens: Vec<Token>,
    separators: &'static str,
}

impl Pattern {
    /// Tokenise, mirroring the TypeScript scanner exactly.
    ///
    /// The subtle case is a run of three or more stars. The TS loop sees `*`,
    /// looks ahead, finds a second, emits `.*` and advances TWO; the third star
    /// is then a lone `*` and emits `[^/]*`. So `***` is `DoubleStar, Star` —
    /// which is semantically just `DoubleStar`, but tokenising it any other way
    /// would drift from the implementation this has to agree with.
    pub fn compile(pattern: &str) -> Self {
        Self::compile_with(pattern, PATH_SEPARATORS)
    }

    /// Compile with topic semantics: `*` stops at `.` as well as `/`.
    pub fn compile_topic(pattern: &str) -> Self {
        Self::compile_with(pattern, TOPIC_SEPARATORS)
    }

    /// Compile with an explicit separator set.
    ///
    /// Public because host matching needs `.` alone: a host has no `/`, and
    /// including one would only give `*` somewhere extra to stop.
    pub fn compile_with_separators(pattern: &str, separators: &'static str) -> Self {
        Self::compile_with(pattern, separators)
    }

    fn compile_with(pattern: &str, separators: &'static str) -> Self {
        let chars: Vec<char> = pattern.chars().collect();
        let mut tokens = Vec::with_capacity(chars.len());
        let mut i = 0;
        while i < chars.len() {
            if chars[i] == '*' {
                if i + 1 < chars.len() && chars[i + 1] == '*' {
                    tokens.push(Token::DoubleStar);
                    i += 2;
                } else {
                    tokens.push(Token::Star);
                    i += 1;
                }
            } else {
                tokens.push(Token::Char(chars[i]));
                i += 1;
            }
        }
        Pattern { tokens, separators }
    }

    /// The pattern as written — rebuilt from the tokens, which keep every
    /// character (`*` and `**` included), so it round-trips exactly. For the
    /// startup summary.
    pub fn source(&self) -> String {
        self.tokens
            .iter()
            .map(|token| match token {
                Token::Char(c) => c.to_string(),
                Token::Star => "*".to_string(),
                Token::DoubleStar => "**".to_string(),
            })
            .collect()
    }

    /// True when `value` matches the whole pattern.
    pub fn matches(&self, value: &str) -> bool {
        let input: Vec<char> = value.chars().collect();
        // Memoised on (token index, input index). Without it a pattern like
        // `*a*a*a*a*b` against a long run of `a` backtracks exponentially —
        // which, for patterns that arrive as configuration, is a denial of
        // service rather than merely slow.
        let mut seen = vec![false; (self.tokens.len() + 1) * (input.len() + 1)];
        self.walk(0, 0, &input, &mut seen)
    }

    fn walk(&self, t: usize, v: usize, input: &[char], seen: &mut [bool]) -> bool {
        let width = input.len() + 1;
        let key = t * width + v;
        if seen[key] {
            return false; // this state already failed
        }

        if t == self.tokens.len() {
            return v == input.len();
        }

        let result = match self.tokens[t] {
            Token::Char(c) => {
                v < input.len() && input[v] == c && self.walk(t + 1, v + 1, input, seen)
            }
            Token::Star => {
                let mut end = v;
                loop {
                    if self.walk(t + 1, end, input, seen) {
                        break true;
                    }
                    // `*` may not consume a separator.
                    if end >= input.len() || self.separators.contains(input[end]) {
                        break false;
                    }
                    end += 1;
                }
            }
            Token::DoubleStar => {
                let mut end = v;
                loop {
                    if self.walk(t + 1, end, input, seen) {
                        break true;
                    }
                    if end >= input.len() {
                        break false;
                    }
                    end += 1;
                }
            }
        };

        if !result {
            seen[key] = true;
        }
        result
    }
}

/// Separators for PATH patterns — `ALLOW_PATHS`, `DENY_PATHS`, route matching.
const PATH_SEPARATORS: &str = "/";

/// Separators for TOPIC patterns.
///
/// Both, because both conventions are in use: the host application publishes `user.42` and
/// the server-messaging docs use `chat/room1`. A single-segment wildcard that
/// stopped at only one would behave differently depending on which convention a
/// topic happened to follow.
const TOPIC_SEPARATORS: &str = "./";

/// Match a pattern against a value, compiling it on the spot.
pub fn glob_match(pattern: &str, value: &str) -> bool {
    Pattern::compile(pattern).matches(value)
}

/// Topic matching, mirroring `createMatcher` in `topics.ts`.
///
/// A pattern containing no `*` is strict equality, NOT a glob — `.` stays a
/// literal on both branches, so `user.42` never matches `userX42`.
pub fn topic_match(pattern: &str, topic: &str) -> bool {
    if pattern.contains('*') {
        Pattern::compile_topic(pattern).matches(topic)
    } else {
        pattern == topic
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn literals_are_anchored() {
        assert!(glob_match("/api", "/api"));
        assert!(!glob_match("/api", "/api/users"));
        assert!(!glob_match("/api", "x/api"));
        assert!(glob_match("", ""));
        assert!(!glob_match("", "a"));
    }

    #[test]
    fn single_star_stops_at_a_slash() {
        assert!(glob_match("/api/*", "/api/users"));
        assert!(!glob_match("/api/*", "/api/users/1"));
        assert!(glob_match("*", "abc"));
        assert!(!glob_match("*", "a/b"));
        assert!(glob_match("*.json", "config.json"));
        assert!(!glob_match("*.json", "a/config.json"));
    }

    #[test]
    fn double_star_crosses_slashes() {
        assert!(glob_match("/api/**", "/api/users/1"));
        assert!(glob_match("**", "a/b"));
        assert!(glob_match("**/x", "a/b/x"));
        assert!(glob_match("**/x", "/x"));
        assert!(glob_match("x**", "xabc/d"));
    }

    #[test]
    fn regex_metacharacters_stay_literal() {
        // The classic escaping bug: a translator that forgets `.` matches "abc".
        assert!(!glob_match("a.c", "abc"));
        assert!(glob_match("a.c", "a.c"));
        assert!(!glob_match("a+", "aaa"));
        assert!(glob_match("a+", "a+"));
        assert!(glob_match("a[b]", "a[b]"));
        assert!(glob_match("a$", "a$"));
        assert!(glob_match("a|b", "a|b"));
        assert!(glob_match("a(b)", "a(b)"));
        assert!(glob_match("a\\b", "a\\b"));
    }

    #[test]
    fn three_stars_behave_like_two() {
        assert!(glob_match("***", "a/b"));
        assert!(glob_match("a***b", "a/x/b"));
    }

    #[test]
    fn topics_without_a_star_are_exact() {
        assert!(topic_match("user.42", "user.42"));
        assert!(!topic_match("user.42", "user.4X"));
        assert!(!topic_match("user.42", "userX42"));
        assert!(topic_match("user.*", "user.42"));
    }

    #[test]
    fn topic_star_stops_at_a_dot() {
        // The whole point of the separate separator set. `user.*` used to match
        // `user.42.private`, which is over-delivery nobody asked for.
        assert!(topic_match("user.*", "user.42"));
        assert!(!topic_match("user.*", "user.42.private"));
        assert!(topic_match("user.**", "user.42.private"));
        assert!(topic_match("user.**", "user.42"));
        assert!(topic_match("script.*.updated", "script.9.updated"));
        assert!(!topic_match("script.*.updated", "script.9.x.updated"));
    }

    #[test]
    fn topic_star_also_stops_at_a_slash() {
        assert!(topic_match("chat/*", "chat/room1"));
        assert!(!topic_match("chat/*", "chat/room1/x"));
        assert!(!topic_match("user.*", "user.42/sub"));
    }

    #[test]
    fn path_matching_is_unaffected_by_the_topic_rules() {
        // Paths keep `/` as the only separator; `.` stays ordinary. Changing this
        // would change ALLOW_PATHS, DENY_PATHS and route matching.
        assert!(glob_match("/static/*", "/static/config.json"));
        assert!(!glob_match("/static/*", "/static/a/b"));
    }

    #[test]
    fn pathological_pattern_terminates() {
        // Without memoisation this backtracks exponentially. Patterns arrive as
        // configuration, so that is a denial of service, not just slowness.
        let value = "a".repeat(40);
        assert!(!glob_match("*a*a*a*a*a*a*a*b", &value));
    }
}
