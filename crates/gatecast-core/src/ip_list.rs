//! IP allow and deny lists (`docs/LIMITS.md` §6), checked against the client
//! address (`client_address`). ⇄ TypeScript `ip-list.ts`.

use crate::net::{matches_any, normalize_address};

/// `allowCidrs` / `denyCidrs`: deny is checked first; with an allow list, an
/// address must be on it (and a request with no address is refused).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IpList {
    pub allow: Vec<String>,
    pub deny: Vec<String>,
}

impl IpList {
    /// Checked (IPv4 addresses or CIDRs, IPv6 addresses, `private`; ⚠ `*` is
    /// refused: an allow-all list says nothing, a deny-all one is a typo) and
    /// expanded. `None` when both are empty.
    pub fn new(allow: &[String], deny: &[String], what: &str) -> Result<Option<Self>, String> {
        let check = |rules: &[String], field: &str| -> Result<Vec<String>, String> {
            crate::client_address::check_trusted_proxies(rules)
                .map_err(|e| e.replacen("trustedProxies", &format!("{what}.{field}"), 1))?;
            Ok(crate::net::expand_rules(&rules.iter().map(|r| r.trim().to_string()).collect::<Vec<_>>()))
        };
        let list = IpList { allow: check(allow, "allowCidrs")?, deny: check(deny, "denyCidrs")? };
        Ok((!list.allow.is_empty() || !list.deny.is_empty()).then_some(list))
    }

    /// Whether a request from `address` may proceed.
    pub fn permits(&self, address: Option<&str>) -> bool {
        let address = address.map(normalize_address);
        if matches_any(address.as_deref(), &self.deny) {
            return false;
        }
        self.allow.is_empty() || matches_any(address.as_deref(), &self.allow)
    }

    /// From a JSON object's `allowCidrs` / `denyCidrs` (lists of strings).
    pub fn from_json(object: &serde_json::Map<String, serde_json::Value>, what: &str) -> Result<Option<Self>, String> {
        let list = |field: &str| -> Result<Vec<String>, String> {
            match object.get(field) {
                None => Ok(Vec::new()),
                Some(v) => v
                    .as_array()
                    .and_then(|a| a.iter().map(|s| s.as_str().map(str::to_string)).collect::<Option<Vec<_>>>())
                    .ok_or_else(|| format!("{what}.{field} must be a list of strings")),
            }
        };
        IpList::new(&list("allowCidrs")?, &list("denyCidrs")?, what)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn list(allow: &[&str], deny: &[&str]) -> IpList {
        let s = |v: &[&str]| v.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        IpList::new(&s(allow), &s(deny), "t").unwrap().unwrap()
    }

    #[test]
    fn deny_first_then_allow() {
        let l = list(&["198.51.100.0/24"], &["198.51.100.66"]);
        assert!(l.permits(Some("198.51.100.7")));
        assert!(l.permits(Some("::ffff:198.51.100.7")));
        assert!(!l.permits(Some("198.51.100.66")));
        assert!(!l.permits(Some("203.0.113.1")));
        assert!(!l.permits(None), "an allow list refuses a request with no address");
        let deny_only = list(&[], &["203.0.113.0/24"]);
        assert!(deny_only.permits(Some("198.51.100.7")));
        assert!(deny_only.permits(None));
        assert!(!deny_only.permits(Some("203.0.113.9")));
    }

    #[test]
    fn checked_and_expanded() {
        assert_eq!(IpList::new(&[], &[], "t").unwrap(), None);
        assert!(IpList::new(&["*".into()], &[], "t").unwrap_err().contains("t.allowCidrs"));
        assert!(IpList::new(&[], &["10.0.0/8".into()], "t").unwrap_err().contains("t.denyCidrs"));
        assert!(list(&["private"], &[]).permits(Some("10.1.2.3")));
    }

    #[test]
    fn a_route_carries_its_lists() {
        let routes = crate::config::parse_routes(r#"[{"name":"o","path":"/o","allowCidrs":["198.51.100.0/24"],"denyCidrs":["198.51.100.66"]}]"#).unwrap();
        let ip = routes[0].ip.as_ref().unwrap();
        assert!(ip.permits(Some("198.51.100.7")) && !ip.permits(Some("198.51.100.66")));
        assert!(crate::config::parse_routes(r#"[{"name":"o","path":"/o","allowCidrs":["*"]}]"#).is_err());
        assert!(crate::config::parse_routes(r#"[{"name":"o","path":"/o"}]"#).unwrap()[0].ip.is_none());
    }
}
