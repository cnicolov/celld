//! Operator grants, never deployment metadata. A Worker selects an alias,
//! not an ARN, token, endpoint or signing service. Only the final session is
//! cached; refreshing it rereads the projected OIDC token.

use crate::asyncrt;
use anyhow::{anyhow, bail, ensure, Result};
use bytes::Bytes;
use object_store::aws::{AwsAuthorizer, AwsCredential};
use object_store::client::HttpRequest;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::sync::Mutex;

mod mcp;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Broker {
    role_arn: String,
    external_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Grant {
    script: String,
    pub name: String,
    region: String,
    role_arn: String,
    token_file: PathBuf,
    via: Option<Broker>,
    pub mcp_region: Option<String>,
    #[serde(default)]
    pub functions: Vec<String>,
    #[serde(skip)]
    session: Mutex<Option<Session>>,
}

pub(crate) fn grants() -> Result<&'static [Grant]> {
    static GRANTS: OnceLock<Result<Vec<Grant>, String>> = OnceLock::new();
    GRANTS
        .get_or_init(|| {
            crate::env_vars::value("CELLD_AWS_ROLES")
                .and_then(|value| parse(value.as_deref().unwrap_or("[]")))
                .map_err(|error| format!("CELLD_AWS_ROLES: {error}"))
        })
        .as_deref()
        .map_err(|error| anyhow!("{error}"))
}

pub(crate) fn for_script(script: &str) -> Result<impl Iterator<Item = &'static Grant> + '_> {
    Ok(grants()?.iter().filter(move |g| g.script == script))
}

fn parse(value: &str) -> Result<Vec<Grant>> {
    let grants: Vec<Grant> = serde_json::from_str(value)?;
    if grants.is_empty() {
        return Ok(grants);
    }
    let arn = regex::Regex::new(r"^arn:aws:iam::([0-9]{12}):role/[a-zA-Z0-9_+=,.@/-]+$")?;
    let region = regex::Regex::new(r"^[a-z]{2}-[a-z]+-[0-9]+$")?;
    let name = regex::Regex::new(r"^[a-zA-Z0-9_-]{1,64}$")?;
    let external = regex::Regex::new(r"^[a-zA-Z0-9_+=,.@:/-]{2,1224}$")?;
    let mut aliases = HashSet::new();
    let mut external_ids = HashMap::new();
    for grant in &grants {
        ensure!(
            !grant.script.is_empty()
                && !grant.script.starts_with("__loader:")
                && grant.name.len() >= 2
                && name.is_match(&grant.name)
                && aliases.insert((&grant.script, &grant.name)),
            "invalid or duplicate script/role alias"
        );
        ensure!(
            region.is_match(&grant.region)
                && !grant.region.starts_with("cn-")
                && grant.token_file.is_absolute(),
            "expected commercial AWS region and absolute tokenFile"
        );
        if let Some(region) = &grant.mcp_region {
            ensure!(
                mcp::supported(region),
                "unsupported AWS MCP endpoint region"
            );
        }
        let mut functions = HashSet::new();
        ensure!(
            grant
                .functions
                .iter()
                .all(|f| name.is_match(f) && functions.insert(f)),
            "invalid or duplicate Lambda function name"
        );
        let target = arn
            .captures(&grant.role_arn)
            .ok_or_else(|| anyhow!("invalid roleArn"))?;
        if let Some(via) = &grant.via {
            ensure!(
                arn.is_match(&via.role_arn) && external.is_match(&via.external_id),
                "invalid broker role or external ID"
            );
            let account = target.get(1).unwrap().as_str();
            ensure!(
                external_ids.entry(&via.external_id).or_insert(account) == &account,
                "external ID reused across AWS accounts"
            );
        }
    }
    Ok(grants)
}

// Keep the signed bytes identical to the bytes handed to reqwest.
fn post(
    region: &str,
    service: &str,
    path: &str,
    body: String,
    credentials: Option<&AwsCredential>,
) -> Result<reqwest::Request> {
    let url = format!("https://{service}.{region}.amazonaws.com{path}");
    let body = Bytes::from(body);
    let request = hyper::Request::post(&url).header(
        "content-type",
        if service == "sts" {
            "application/x-www-form-urlencoded"
        } else {
            "application/json"
        },
    );
    signed_request(request, body, service, region, credentials)
}

fn signed_request(
    builder: hyper::http::request::Builder,
    body: Bytes,
    service: &str,
    region: &str,
    credentials: Option<&AwsCredential>,
) -> Result<reqwest::Request> {
    let mut request: HttpRequest = builder.body(body.clone().into())?;
    if let Some(credentials) = credentials {
        AwsAuthorizer::new(credentials, service, region).authorize(&mut request, None);
    }
    let (parts, _) = request.into_parts();
    let mut outbound = reqwest::Request::new(parts.method, parts.uri.to_string().parse()?);
    *outbound.headers_mut() = parts.headers;
    if !body.is_empty() {
        *outbound.body_mut() = Some(body.into());
    }
    Ok(outbound)
}

async fn execute(request: reqwest::Request) -> Result<reqwest::Response> {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    if CLIENT.get().is_none() {
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(30))
            .build()?;
        let _ = CLIENT.set(client);
    }
    CLIENT
        .get()
        .unwrap()
        .execute(request)
        .await
        .map_err(|_| anyhow!("AWS request failed"))
}

async fn send(request: reqwest::Request) -> Result<Vec<u8>> {
    let mut response = execute(request).await?;
    // Error bodies can echo request parameters. Never pass them to the isolate.
    ensure!(
        response.status().is_success(),
        "AWS returned {}",
        response.status()
    );
    ensure!(
        !response.headers().contains_key("x-amz-function-error"),
        "Lambda function failed"
    );
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| anyhow!("AWS response interrupted"))?
    {
        ensure!(
            bytes.len() + chunk.len() <= 6 * 1024 * 1024,
            "AWS response too large"
        );
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

fn form(action: &str, fields: &[(&str, &str)]) -> String {
    url::form_urlencoded::Serializer::new(String::new())
        .append_pair("Version", "2011-06-15")
        .append_pair("Action", action)
        .extend_pairs(fields.iter().copied())
        .finish()
}

#[derive(Deserialize)]
struct Assumed {
    #[serde(rename = "AssumeRoleResult", alias = "AssumeRoleWithWebIdentityResult")]
    result: AssumedResult,
}

#[derive(Deserialize)]
struct AssumedResult {
    #[serde(rename = "Credentials")]
    credentials: Credentials,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Credentials {
    access_key_id: String,
    secret_access_key: String,
    session_token: String,
    expiration: String,
}

struct Session {
    credentials: Arc<AwsCredential>,
    expires_ms: i64,
}

fn session(xml: &[u8]) -> Result<Session> {
    let response: Assumed =
        quick_xml::de::from_reader(xml).map_err(|_| anyhow!("invalid STS session response"))?;
    let c = response.result.credentials;
    ensure!(
        !c.access_key_id.is_empty()
            && c.access_key_id.bytes().all(|b| b.is_ascii_alphanumeric())
            && !c.secret_access_key.is_empty()
            && !c.session_token.is_empty()
            && c.session_token.bytes().all(|b| b.is_ascii_graphic()),
        "invalid STS credentials"
    );
    Ok(Session {
        credentials: Arc::new(AwsCredential {
            key_id: c.access_key_id,
            secret_key: c.secret_access_key,
            token: Some(c.session_token),
        }),
        expires_ms: chrono::DateTime::parse_from_rfc3339(&c.expiration)
            .map_err(|_| anyhow!("invalid STS expiration"))?
            .timestamp_millis(),
    })
}

#[derive(Deserialize)]
struct Caller {
    #[serde(rename = "GetCallerIdentityResult")]
    result: Identity,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "PascalCase")]
struct Identity {
    account: String,
    arn: String,
    user_id: String,
}

impl Grant {
    async fn assume<F, Fut>(&self, token: &str, send: F) -> Result<Session>
    where
        F: Fn(reqwest::Request) -> Fut,
        Fut: std::future::Future<Output = Result<Vec<u8>>>,
    {
        ensure!(
            !token.is_empty() && token.len() <= 20_000,
            "invalid OIDC token"
        );
        let first = self
            .via
            .as_ref()
            .map_or(&self.role_arn, |via| &via.role_arn);
        let body = form(
            "AssumeRoleWithWebIdentity",
            &[
                ("RoleArn", first),
                ("RoleSessionName", &self.name),
                ("WebIdentityToken", token),
                ("DurationSeconds", "900"),
            ],
        );
        let source = session(&send(post(&self.region, "sts", "/", body, None)?).await?)?;
        let Some(via) = &self.via else {
            return Ok(source);
        };
        let body = form(
            "AssumeRole",
            &[
                ("RoleArn", &self.role_arn),
                ("RoleSessionName", &self.name),
                ("ExternalId", &via.external_id),
                ("DurationSeconds", "900"),
            ],
        );
        session(
            &send(post(
                &self.region,
                "sts",
                "/",
                body,
                Some(&source.credentials),
            )?)
            .await?,
        )
    }

    async fn credentials(&self) -> Result<Arc<AwsCredential>> {
        let mut cached = self.session.lock().await;
        if let Some(session) = cached.as_ref() {
            if session.expires_ms > asyncrt::wall_ms() + 60_000 {
                return Ok(session.credentials.clone());
            }
        }
        let path = self.token_file.clone();
        let fs = asyncrt::fs();
        let token = asyncrt::blocking(move || fs.read(&path))
            .await
            .ok()
            .and_then(Result::ok)
            .and_then(|b| String::from_utf8(b).ok())
            .ok_or_else(|| anyhow!("cannot read AWS web identity token"))?;
        let session = self.assume(token.trim(), send).await?;
        let credentials = session.credentials.clone();
        *cached = Some(session);
        Ok(credentials)
    }

    pub async fn call(&self, action: &str, function: &str, payload: String) -> Result<String> {
        match action {
            "getCallerIdentity" => {
                let credentials = self.credentials().await?;
                let body = form("GetCallerIdentity", &[]);
                let xml = send(post(&self.region, "sts", "/", body, Some(&credentials))?).await?;
                let caller: Caller = quick_xml::de::from_reader(xml.as_slice())
                    .map_err(|_| anyhow!("invalid STS identity response"))?;
                Ok(serde_json::to_string(&caller.result)?)
            }
            "invoke" if self.functions.iter().any(|f| f == function) => {
                ensure!(payload.len() <= 6 * 1024 * 1024, "Lambda payload too large");
                let credentials = self.credentials().await?;
                let path = format!("/2015-03-31/functions/{function}/invocations");
                let bytes = send(post(
                    &self.region,
                    "lambda",
                    &path,
                    payload,
                    Some(&credentials),
                )?)
                .await?;
                String::from_utf8(bytes).map_err(|_| anyhow!("invalid Lambda response"))
            }
            _ => bail!("AWS action not granted"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::cell::Cell;

    fn customer() -> serde_json::Value {
        json!({
            "script":"reports", "name":"my-customer", "region":"eu-west-1",
            "roleArn":"arn:aws:iam::111111111111:role/Reports",
            "tokenFile":"/unused/token", "functions":["make-report"],
            "via":{"roleArn":"arn:aws:iam::222222222222:role/Broker","externalId":"customer+1"}
        })
    }

    #[test]
    fn rejects_ambiguous_or_unsafe_grants() {
        let original = customer();
        assert!(parse(&json!([original, original]).to_string()).is_err());
        let mut other = customer();
        other["name"] = json!("another");
        other["roleArn"] = json!("arn:aws:iam::333333333333:role/Reports");
        assert!(parse(&json!([original, other]).to_string()).is_err());
        for (field, bad) in [
            ("script", json!("__loader:1")),
            ("region", json!("us-east-1.example.com/")),
            ("functions", json!(["../other"])),
            ("endpoint", json!("https://example.com")),
            ("mcpRegion", json!("eu-west-1.example.com/")),
        ] {
            let mut grant = customer();
            grant[field] = bad;
            assert!(parse(&json!([grant]).to_string()).is_err(), "{field}");
        }
    }

    // Offline STS fixtures: inspect the outbound signed requests at the
    // transport boundary, not just the input parameters to the signer.
    #[tokio::test]
    async fn web_identity_and_chained_sessions_sign_only_as_the_intended_role() {
        for chained in [false, true] {
            let mut value = customer();
            if !chained {
                value.as_object_mut().unwrap().remove("via");
            }
            let grant = parse(&json!([value]).to_string()).unwrap().remove(0);
            let calls = Cell::new(0);
            let result = grant.assume("fixture+token", |req| {
                assert_eq!(req.url().as_str(), "https://sts.eu-west-1.amazonaws.com/");
                let fields: HashMap<_, _> = url::form_urlencoded::parse(req.body().unwrap().as_bytes().unwrap()).collect();
                let (action, key) = if calls.get() == 0 {
                    assert!(!req.headers().contains_key("authorization"));
                    assert_eq!(fields["WebIdentityToken"], "fixture+token");
                    assert_eq!(fields["RoleArn"], if chained { "arn:aws:iam::222222222222:role/Broker" } else { &grant.role_arn });
                    ("AssumeRoleWithWebIdentity", if chained { "BROKER" } else { "TARGET" })
                } else {
                    assert!(!fields.contains_key("WebIdentityToken"));
                    assert_eq!(fields["RoleArn"], grant.role_arn);
                    assert_eq!(fields["ExternalId"], "customer+1");
                    assert!(req.headers()["authorization"].to_str().unwrap().contains("Credential=BROKER/"));
                    assert_eq!(req.headers()["x-amz-security-token"], "BROKERtoken");
                    ("AssumeRole", "TARGET")
                };
                assert_eq!(fields["Action"], action);
                calls.set(calls.get() + 1);
                std::future::ready(Ok(format!("<{action}Response><{action}Result><Credentials>\
                    <AccessKeyId>{key}</AccessKeyId><SecretAccessKey>fixture</SecretAccessKey>\
                    <SessionToken>{key}token</SessionToken><Expiration>2030-01-01T00:00:00Z</Expiration>\
                    </Credentials></{action}Result></{action}Response>").into_bytes()))
            }).await.unwrap();
            assert_eq!(calls.get(), if chained { 2 } else { 1 });
            let request = post(
                &grant.region,
                "lambda",
                "/2015-03-31/functions/make-report/invocations",
                "{}".into(),
                Some(&result.credentials),
            )
            .unwrap();
            let auth = request.headers()["authorization"].to_str().unwrap();
            assert!(
                auth.contains("Credential=TARGET/")
                    && auth.contains("/eu-west-1/lambda/aws4_request")
            );
            assert_eq!(request.headers()["x-amz-security-token"], "TARGETtoken");
            assert_eq!(
                grant
                    .call("invoke", "other", "{}".into())
                    .await
                    .unwrap_err()
                    .to_string(),
                "AWS action not granted"
            );
        }
    }
}
