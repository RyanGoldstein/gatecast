//! `gatecast_core::aws` held to `packages/gatecast/test/fixtures/aws.json`:
//! SigV4 signed by the AWS SDK's own signer (scripts/gen-aws-fixture.mjs),
//! and the credential chain's, STS's and KMS's decisions. TypeScript's
//! `gatecast/aws` is held to the same file (test/aws.test.ts).
#![cfg(feature = "aws")]

use gatecast_core::aws::{self, CredentialSource, Credentials};
use serde_json::Value;

fn fixture() -> Value {
    serde_json::from_str(include_str!("../../../packages/gatecast/test/fixtures/aws.json")).unwrap()
}

fn credentials(value: &Value) -> Credentials {
    Credentials {
        access_key_id: value["accessKeyId"].as_str().unwrap().into(),
        secret_access_key: value["secretAccessKey"].as_str().unwrap().into(),
        session_token: value["sessionToken"].as_str().map(str::to_string),
        expires_at: value["expiresAt"].as_u64(),
    }
}

fn env(value: &Value) -> impl Fn(&str) -> Option<String> + '_ {
    move |name: &str| value.get(name).and_then(Value::as_str).map(str::to_string)
}

#[test]
fn sigv4_matches_the_aws_sdk() {
    for case in fixture()["sigv4"].as_array().unwrap() {
        let headers: Vec<(String, String)> = case["headers"].as_object().unwrap().iter().map(|(k, v)| (k.clone(), v.as_str().unwrap().to_string())).collect();
        let body = case["body"].as_str().unwrap_or("");
        let signed = aws::sign(
            &aws::SignInput {
                method: case["method"].as_str().unwrap(),
                url: case["url"].as_str().unwrap(),
                headers: &headers,
                body: body.as_bytes(),
                region: case["region"].as_str().unwrap(),
                service: case["service"].as_str().unwrap(),
                unix_secs: case["unixSeconds"].as_u64().unwrap(),
            },
            &credentials(&case["credentials"]),
        )
        .unwrap();
        let got: serde_json::Map<String, Value> = signed.into_iter().map(|(k, v)| (k, Value::String(v))).collect();
        assert_eq!(Value::Object(got), case["expect"], "{}", case["name"]);
    }
}

#[test]
fn the_region_of_a_host() {
    for pair in fixture()["regionOfHost"].as_array().unwrap() {
        let host = pair[0].as_str().unwrap();
        assert_eq!(aws::region_of_host(host).as_deref(), pair[1].as_str(), "{host}");
    }
}

#[test]
fn the_credential_chain_source() {
    for case in fixture()["credentialSource"].as_array().unwrap() {
        let source = CredentialSource::from_env(&env(&case["env"]), case["sessionName"].as_str());
        let shown = match source {
            CredentialSource::Static(_) => serde_json::json!({ "kind": "static" }),
            CredentialSource::WebIdentity { token_file, role_arn, session_name, sts_url } => {
                serde_json::json!({ "kind": "web-identity", "roleArn": role_arn, "tokenFile": token_file, "sessionName": session_name, "stsUrl": sts_url })
            }
            CredentialSource::Container { url, token, token_file } => {
                let mut v = serde_json::json!({ "kind": "container", "url": url });
                if let Some(t) = token {
                    v["token"] = Value::String(t);
                }
                if let Some(f) = token_file {
                    v["tokenFile"] = Value::String(f);
                }
                v
            }
            CredentialSource::Instance { endpoint } => serde_json::json!({ "kind": "instance", "endpoint": endpoint }),
            CredentialSource::None => serde_json::json!({ "kind": "none" }),
        };
        assert_eq!(shown, case["expect"], "{}", case["name"]);
    }
}

#[test]
fn service_endpoints() {
    for case in fixture()["serviceEndpoint"].as_array().unwrap() {
        let got = aws::service_endpoint(&env(&case["env"]), case["service"].as_str().unwrap(), case["region"].as_str().unwrap());
        assert_eq!(got, case["expect"].as_str().unwrap());
    }
}

#[test]
fn sts_request_and_answers() {
    let f = fixture();
    let r = &f["webIdentityRequest"];
    assert_eq!(aws::web_identity_request(r["roleArn"].as_str().unwrap(), r["sessionName"].as_str().unwrap(), r["token"].as_str().unwrap()), r["expect"].as_str().unwrap());
    for a in f["webIdentityAnswer"].as_array().unwrap() {
        let got = aws::web_identity_answer(a["status"].as_u64().unwrap() as u16, a["body"].as_str().unwrap());
        match a["error"].as_str() {
            Some(error) => assert_eq!(got.unwrap_err(), error),
            None => assert_eq!(got.unwrap(), credentials(&a["expect"])),
        }
    }
}

#[test]
fn container_and_instance_answers() {
    for a in fixture()["jsonCredentialsAnswer"].as_array().unwrap() {
        let got = aws::json_answer(a["what"].as_str().unwrap(), a["status"].as_u64().unwrap() as u16, a["body"].as_str().unwrap());
        if a["error"].as_bool() == Some(true) {
            assert!(got.is_err(), "{a}");
        } else {
            assert_eq!(got.unwrap(), credentials(&a["expect"]));
        }
    }
}

#[test]
fn kms_sign_request_and_answers() {
    let f = fixture();
    let k = &f["kms"];
    assert_eq!(aws::kms_sign_request(k["keyId"].as_str().unwrap(), k["message"].as_str().unwrap().as_bytes()), k["request"].as_str().unwrap());
    for a in k["answers"].as_array().unwrap() {
        let got = aws::kms_sign_answer(a["status"].as_u64().unwrap() as u16, a["body"].as_str().unwrap());
        match a["error"].as_str() {
            Some(error) => assert_eq!(got.unwrap_err(), error),
            None => assert_eq!(got.unwrap().iter().map(|b| format!("{b:02x}")).collect::<String>(), a["signatureHex"].as_str().unwrap()),
        }
    }
}

#[test]
fn credentials_are_renewed_five_minutes_early() {
    let c = |expires_at| Credentials { access_key_id: "a".into(), secret_access_key: "s".into(), session_token: None, expires_at };
    assert!(aws::fresh(&c(None), u64::MAX / 2));
    assert!(aws::fresh(&c(Some(1000)), 699));
    assert!(!aws::fresh(&c(Some(1000)), 700));
}
