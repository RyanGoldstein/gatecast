//! The browser bundles (`<prefix>/client.js`, `worker.js`, `client.d.ts`,
//! `yjs.js`): finding gatecast's prebuilt `dist/served` files and wrapping
//! them exactly as TypeScript serves them (`wrapServed`: the control prefix,
//! the connection path, the client naming its worker by hash, unminified),
//! so `client.<hash>.js` is the same URL in both runtimes.
//!
//! The Rust control plane serves the bundles only when GIVEN them
//! ([`ControlPlane::with_browser_bundles`](crate::control::ControlPlane)),
//! and answers 404 without them. These are static files handed to browsers;
//! nothing here runs JavaScript. ⇄ TypeScript `browser-bundle.ts`.
//!
//! Where [`find`] looks, in order (the first with `client.js` and
//! `worker.js` wins):
//!   1. `<dir>/served` — an image that carries the files beside the binary;
//!   2. `node_modules/gatecast/dist/served` in `dir` or the nearest parent
//!      that has one — where Node would resolve the package.

use std::path::{Path, PathBuf};

/// The candidate directories for `dir`, in order.
pub fn candidates(dir: &Path) -> Vec<PathBuf> {
    let mut out = vec![dir.join("served")];
    out.extend(dir.ancestors().map(|d| d.join("node_modules").join("gatecast").join("dist").join("served")));
    out
}

/// The first candidate holding both bundles.
pub fn find(dir: &Path) -> Option<PathBuf> {
    candidates(dir).into_iter().find(|d| d.join("client.js").is_file() && d.join("worker.js").is_file())
}

/// The bundles, wrapped for one listener.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BrowserBundles {
    pub client: String,
    pub worker: String,
    /// `client.d.ts`, when present.
    pub types: Option<Vec<u8>>,
    /// `yjs.js`, when present.
    pub yjs: Option<Vec<u8>>,
}

/// Wrap a client and a worker as TypeScript does: the worker first, because
/// the client names it by its hash (`workerHash`).
pub fn wrap(client_js: &str, worker_js: &str, prefix: &str, connection_path: &str) -> (String, String) {
    let worker = gatecast_core::surfaces::wrap_served(worker_js, prefix, connection_path);
    let worker_hash = gatecast_core::surfaces::bundle_hash(worker.as_bytes());
    let client = gatecast_core::surfaces::wrap_served_client(client_js, prefix, connection_path, Some(&worker_hash));
    (client, worker)
}

/// The bundles in `served` (`client.js`, `worker.js`; `client.d.ts` and
/// `yjs.js` if there), wrapped for `prefix` and `connection_path` — ⇄
/// TypeScript's `buildBrowserBundles({ minify: false })`.
pub fn load(served: &Path, prefix: &str, connection_path: &str) -> Result<BrowserBundles, String> {
    let read = |name: &str| std::fs::read_to_string(served.join(name)).map_err(|e| format!("{}: {e}", served.join(name).display()));
    let (client, worker) = wrap(&read("client.js")?, &read("worker.js")?, prefix, connection_path);
    Ok(BrowserBundles { client, worker, types: std::fs::read(served.join("client.d.ts")).ok(), yjs: std::fs::read(served.join("yjs.js")).ok() })
}

/// `plane` serving `bundles`.
pub fn attach(plane: crate::control::ControlPlane, bundles: BrowserBundles) -> crate::control::ControlPlane {
    let mut plane = plane.with_browser_bundles(bundles.client, bundles.worker);
    if let Some(types) = bundles.types {
        plane = plane.with_client_types(types);
    }
    if let Some(yjs) = bundles.yjs {
        plane = plane.with_yjs_bundle(yjs);
    }
    plane
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_and_wraps_as_typescripts_wrap_served() {
        let dir = std::env::temp_dir().join(format!("gatecast-served-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("served")).unwrap();
        std::fs::write(dir.join("served/client.js"), "C").unwrap();
        std::fs::write(dir.join("served/worker.js"), "W").unwrap();
        assert_eq!(find(&dir), Some(dir.join("served")));
        let bundles = load(&dir.join("served"), "/_", "/").unwrap();
        assert_eq!(bundles.worker, "(function (__gatecastServed) {\nW\n})({\"controlPrefix\":\"/_\",\"connectionPath\":\"/\"});\n");
        // The client names the worker it loads by the hash of the WRAPPED worker (⇄ TypeScript).
        let hash = gatecast_core::surfaces::bundle_hash(bundles.worker.as_bytes());
        assert_eq!(bundles.client, format!("(function (__gatecastServed) {{\nC\n}})({{\"controlPrefix\":\"/_\",\"connectionPath\":\"/\",\"workerHash\":\"{hash}\"}});\n"));
        assert_eq!(bundles.types, None);
        assert_eq!(find(&dir.join("nothing")), None);
        // A parent's node_modules, as Node resolves it.
        let pkg = dir.join("node_modules/gatecast/dist/served");
        std::fs::create_dir_all(&pkg).unwrap();
        std::fs::write(pkg.join("client.js"), "C").unwrap();
        std::fs::write(pkg.join("worker.js"), "W").unwrap();
        std::fs::create_dir_all(dir.join("rust")).unwrap();
        assert_eq!(find(&dir.join("rust")), Some(pkg));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
