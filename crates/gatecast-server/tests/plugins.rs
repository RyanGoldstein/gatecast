//! The plugins folder at startup (`docs/PLUGINS.md`): what gatecast-server
//! refuses, naming why — never serving a route without a plugin it names.
//! Serving through a plugin is the cross-runtime suite's
//! (`packages/gatecast/test/cross-runtime/plugins.parity.test.ts`).

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

fn run(command: &mut Command) -> (Option<i32>, String) {
    use std::io::Read;
    let mut child = command.stdout(Stdio::null()).stderr(Stdio::piped()).spawn().unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    let code = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status.code();
        }
        if std::time::Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            break None;
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
    };
    let mut stderr = String::new();
    let _ = child.stderr.take().unwrap().read_to_string(&mut stderr);
    (code, stderr)
}

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("gatecast-plugins-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("plugins")).unwrap();
    dir
}

fn start(dir: &Path, routes: serde_json::Value, plugins_dir: Option<&Path>) -> (Option<i32>, String) {
    let mut config = serde_json::json!({ "port": 0, "backend": "127.0.0.1:9", "routes": routes });
    if let Some(plugins) = plugins_dir {
        config["pluginsDir"] = serde_json::Value::String(plugins.display().to_string());
    }
    let path = dir.join("proxy.json");
    std::fs::write(&path, config.to_string()).unwrap();
    run(Command::new(env!("CARGO_BIN_EXE_gatecast-server")).arg("--config").arg(&path))
}

const SANDBOX: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../gatecast-components/tests/fixtures/sandbox.wasm");

#[test]
fn a_javascript_plugin_is_refused_with_the_command_that_compiles_it() {
    let dir = scratch("js");
    std::fs::write(dir.join("plugins/tenant.js"), "export default {}").unwrap();
    let (code, stderr) = start(&dir, serde_json::json!([]), Some(&dir.join("plugins")));
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(
        stderr.contains("gatecast-server: invalid configuration — plugin tenant.js is JavaScript, which runs only when gatecast runs under Node — compile it to a component with `gatecast compile tenant.js -o tenant.wasm`"),
        "{stderr}"
    );
}

#[test]
fn a_route_naming_a_missing_plugin_is_refused() {
    let dir = scratch("missing");
    std::fs::copy(SANDBOX, dir.join("plugins/sandbox.wasm")).unwrap();
    let routes = serde_json::json!([{ "name": "api", "path": "/api/**", "plugins": ["tenant"] }]);
    let (code, stderr) = start(&dir, routes, Some(&dir.join("plugins")));
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(
        stderr.contains("route \"api\" names plugin \"tenant\", which the plugins folder does not have (it has sandbox)"),
        "{stderr}"
    );
}

#[test]
fn a_route_naming_plugins_without_a_folder_is_refused() {
    let dir = scratch("nofolder");
    let routes = serde_json::json!([{ "name": "api", "path": "/api/**", "plugins": ["sandbox"] }]);
    let (code, stderr) = start(&dir, routes, None);
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(stderr.contains("route \"api\" names plugins, but no plugins folder is configured (pluginsDir)"), "{stderr}");
}

#[test]
fn a_malformed_component_is_refused_at_startup() {
    let dir = scratch("malformed");
    std::fs::write(dir.join("plugins/broken.wasm"), b"\0asm\x0d\0\x01\0garbage").unwrap();
    let (code, stderr) = start(&dir, serde_json::json!([]), Some(&dir.join("plugins")));
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(stderr.contains("broken.wasm is not a WebAssembly component"), "{stderr}");
}

#[test]
fn the_environment_names_the_folder_too() {
    let dir = scratch("env");
    std::fs::write(dir.join("plugins/tenant.mjs"), "export default {}").unwrap();
    let (code, stderr) = run(
        Command::new(env!("CARGO_BIN_EXE_gatecast-server"))
            .env("PORT", "0")
            .env("BACKEND", "127.0.0.1:9")
            .env("PLUGINS_DIR", dir.join("plugins")),
    );
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(stderr.contains("plugin tenant.mjs is JavaScript"), "{stderr}");
}
