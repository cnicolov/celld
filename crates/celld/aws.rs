//! Operator grants, never deployment metadata. A Worker selects an alias,
//! not an ARN, token, endpoint or signing service. Only the final session is
//! cached; refreshing it rereads the projected OIDC token.
//!
//! Brokers are a separate operator opt-in for trusted scripts: EC2 IMDSv2 or
//! OIDC credentials assume a dedicated broker role, which verifies and assumes
//! a workspace's target role with a provider-generated ExternalId before
//! returning a role handle to JS. Dynamic target sessions are cached per
//! script, role, ExternalId and region in a bounded per-broker cache.

use crate::asyncrt;
use anyhow::{anyhow, bail, ensure, Result};
use bytes::Bytes;
use object_store::aws::{AwsAuthorizer, AwsCredential};
use object_store::client::HttpRequest;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::sync::Mutex;

mod mcp;

const REFRESH_WINDOW_MS: i64 = 60_000;
const SESSION_SECONDS: &str = "900";
const DYNAMIC_CACHE_LIMIT: usize = 64;
const IMDS_BASE: &str = "http://169.254.169.254";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Via {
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
    via: Option<Via>,
    pub mcp_region: Option<String>,
    #[serde(default)]
    pub functions: Vec<String>,
    #[serde(skip)]
    session: Mutex<Option<Session>>,
}

#[derive(Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum SourceKind {
    Imds,
    Oidc,
}

#[derive(Default)]
struct BrokerState {
    source: Option<Session>,
    broker: Option<Session>,
    roles: Vec<DynamicEntry>,
    touch: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Broker {
    script: String,
    region: String,
    role_arn: String,
    source: SourceKind,
    token_file: Option<PathBuf>,
    #[serde(default)]
    functions: Vec<String>,
    #[serde(skip)]
    state: Mutex<BrokerState>,
}

struct DynamicEntry {
    script: String,
    role_arn: String,
    external_id: String,
    region: String,
    session: Session,
    last_used: u64,
}

impl DynamicEntry {
    fn matches(&self, script: &str, role_arn: &str, external_id: &str, region: &str) -> bool {
        self.script == script
            && self.role_arn == role_arn
            && self.external_id == external_id
            && self.region == region
    }
}

struct HttpReply {
    status: u16,
    body: Vec<u8>,
    function_error: bool,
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

pub(crate) fn brokers() -> Result<&'static [Broker]> {
    static BROKERS: OnceLock<Result<Vec<Broker>, String>> = OnceLock::new();
    BROKERS
        .get_or_init(|| {
            crate::env_vars::value("CELLD_AWS_BROKERS")
                .and_then(|value| parse_brokers(value.as_deref().unwrap_or("[]")))
                .map_err(|error| format!("CELLD_AWS_BROKERS: {error}"))
        })
        .as_deref()
        .map_err(|error| anyhow!("{error}"))
}

pub(crate) fn broker_capabilities(script: &str) -> Result<Vec<(&'static str, &'static str)>> {
    Ok(brokers()?
        .iter()
        .filter(|broker| broker.script == script)
        .map(|broker| (broker.region.as_str(), broker.role_arn.as_str()))
        .collect())
}

pub(crate) fn broker_for(script: &str, region: &str) -> Result<&'static Broker> {
    ensure!(
        !script.is_empty() && !script.starts_with("__loader:") && mcp::supported(region),
        "AWS broker not granted"
    );
    brokers()?
        .iter()
        .find(|broker| broker.script == script && broker.region == region)
        .ok_or_else(|| anyhow!("AWS broker not granted"))
}

fn role_arn_regex() -> &'static regex::Regex {
    static ARN: OnceLock<regex::Regex> = OnceLock::new();
    ARN.get_or_init(|| {
        regex::Regex::new(r"^arn:aws:iam::([0-9]{12}):role/[a-zA-Z0-9_+=,.@/-]+$").unwrap()
    })
}

fn parse(value: &str) -> Result<Vec<Grant>> {
    let grants: Vec<Grant> = serde_json::from_str(value)?;
    if grants.is_empty() {
        return Ok(grants);
    }
    let arn = role_arn_regex();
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

fn parse_brokers(value: &str) -> Result<Vec<Broker>> {
    let brokers: Vec<Broker> = serde_json::from_str(value)?;
    if brokers.is_empty() {
        return Ok(brokers);
    }
    let arn = role_arn_regex();
    let name = regex::Regex::new(r"^[a-zA-Z0-9_-]{1,64}$")?;
    let mut keys = HashSet::new();
    for broker in &brokers {
        ensure!(
            !broker.script.is_empty() && !broker.script.starts_with("__loader:"),
            "invalid broker script"
        );
        ensure!(mcp::supported(&broker.region), "unsupported AWS MCP region");
        ensure!(arn.is_match(&broker.role_arn), "invalid broker roleArn");
        ensure!(
            keys.insert((&broker.script, &broker.region)),
            "duplicate script/region broker"
        );
        match broker.source {
            SourceKind::Imds => ensure!(
                broker.token_file.is_none(),
                "tokenFile is only valid for OIDC brokers"
            ),
            SourceKind::Oidc => {
                let token_file = broker
                    .token_file
                    .as_ref()
                    .ok_or_else(|| anyhow!("OIDC broker requires tokenFile"))?;
                ensure!(token_file.is_absolute(), "expected absolute tokenFile");
            }
        }
        let mut functions = HashSet::new();
        ensure!(
            broker
                .functions
                .iter()
                .all(|f| name.is_match(f) && functions.insert(f)),
            "invalid or duplicate Lambda function name"
        );
    }
    Ok(brokers)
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

fn to_reqwest(request: HttpRequest, body: Bytes) -> Result<reqwest::Request> {
    let (parts, _) = request.into_parts();
    let mut outbound = reqwest::Request::new(parts.method, parts.uri.to_string().parse()?);
    *outbound.headers_mut() = parts.headers;
    if !body.is_empty() {
        *outbound.body_mut() = Some(body.into());
    }
    Ok(outbound)
}

fn unsigned_request(
    builder: hyper::http::request::Builder,
    body: Bytes,
) -> Result<reqwest::Request> {
    let request: HttpRequest = builder.body(body.clone().into())?;
    to_reqwest(request, body)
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
    to_reqwest(request, body)
}

fn execute_client() -> Result<&'static reqwest::Client> {
    static CLIENT: OnceLock<Result<reqwest::Client, String>> = OnceLock::new();
    CLIENT
        .get_or_init(|| {
            reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(30))
                .build()
                .map_err(|error| error.to_string())
        })
        .as_ref()
        .map_err(|error| anyhow!("{error}"))
}

fn imds_client() -> Result<&'static reqwest::Client> {
    static CLIENT: OnceLock<Result<reqwest::Client, String>> = OnceLock::new();
    CLIENT
        .get_or_init(|| {
            reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(5))
                .build()
                .map_err(|error| error.to_string())
        })
        .as_ref()
        .map_err(|error| anyhow!("{error}"))
}

async fn execute(request: reqwest::Request) -> Result<reqwest::Response> {
    execute_client()?
        .execute(request)
        .await
        .map_err(|_| anyhow!("AWS request failed"))
}

async fn send_http(request: reqwest::Request) -> Result<HttpReply> {
    let imds = request.url().host_str() == Some("169.254.169.254");
    let client = if imds {
        imds_client()?
    } else {
        execute_client()?
    };
    let mut response = client
        .execute(request)
        .await
        .map_err(|_| anyhow!("AWS request failed"))?;
    let status = response.status().as_u16();
    let function_error = response.headers().contains_key("x-amz-function-error");
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| anyhow!("AWS response interrupted"))?
    {
        ensure!(
            body.len() + chunk.len() <= 6 * 1024 * 1024,
            "AWS response too large"
        );
        body.extend_from_slice(&chunk);
    }
    Ok(HttpReply {
        status,
        body,
        function_error,
    })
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

#[derive(Clone)]
struct Session {
    credentials: Arc<AwsCredential>,
    expires_ms: i64,
}

impl Session {
    fn fresh(&self, now: i64) -> bool {
        self.expires_ms > now + REFRESH_WINDOW_MS
    }
}

fn build_session(
    access_key_id: &str,
    secret_access_key: &str,
    session_token: &str,
    expiration: &str,
) -> Result<Session> {
    ensure!(
        !access_key_id.is_empty()
            && access_key_id.bytes().all(|b| b.is_ascii_alphanumeric())
            && !secret_access_key.is_empty()
            && !session_token.is_empty()
            && session_token.bytes().all(|b| b.is_ascii_graphic()),
        "invalid STS credentials"
    );
    Ok(Session {
        credentials: Arc::new(AwsCredential {
            key_id: access_key_id.to_string(),
            secret_key: secret_access_key.to_string(),
            token: Some(session_token.to_string()),
        }),
        expires_ms: chrono::DateTime::parse_from_rfc3339(expiration)
            .map_err(|_| anyhow!("invalid STS expiration"))?
            .timestamp_millis(),
    })
}

fn session(xml: &[u8]) -> Result<Session> {
    let response: Assumed =
        quick_xml::de::from_reader(xml).map_err(|_| anyhow!("invalid STS session response"))?;
    let c = response.result.credentials;
    build_session(
        &c.access_key_id,
        &c.secret_access_key,
        &c.session_token,
        &c.expiration,
    )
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

fn success(status: u16) -> bool {
    (200..300).contains(&status)
}

fn valid_atelier_external_id(external_id: &str) -> bool {
    let Some(rest) = external_id.strip_prefix("atelier-") else {
        return false;
    };
    if rest.len() != 64 {
        return false;
    }
    let bytes = rest.as_bytes();
    let workspace_is_hex = bytes[..52]
        .iter()
        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(b));
    let account_is_decimal = bytes[52..].iter().all(|b| b.is_ascii_digit());
    workspace_is_hex && account_is_decimal
}

fn wrong_external_id(external_id: &str) -> String {
    let rest = external_id.strip_prefix("atelier-").unwrap_or("");
    let workspace = rest.get(..52).unwrap_or("");
    let suffix = rest.get(52..).unwrap_or("000000000000");
    let zero = "0".repeat(52);
    let wrong = if workspace == zero.as_str() {
        "1".repeat(52)
    } else {
        zero
    };
    format!("atelier-{wrong}{suffix}")
}

fn imds_get(path: &str, token: &str) -> Result<reqwest::Request> {
    unsigned_request(
        hyper::Request::builder()
            .method("GET")
            .uri(format!("{IMDS_BASE}{path}"))
            .header("x-aws-ec2-metadata-token", token),
        Bytes::new(),
    )
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ImdsDocument {
    code: Option<String>,
    access_key_id: String,
    secret_access_key: String,
    token: String,
    expiration: String,
}

async fn imds_credentials<S, Fut>(send: &S) -> Result<Session>
where
    S: Fn(reqwest::Request) -> Fut,
    Fut: Future<Output = Result<HttpReply>>,
{
    let token_request = unsigned_request(
        hyper::Request::builder()
            .method("PUT")
            .uri(format!("{IMDS_BASE}/latest/api/token"))
            .header("x-aws-ec2-metadata-token-ttl-seconds", "21600"),
        Bytes::new(),
    )?;
    let reply = send(token_request).await?;
    ensure!(reply.status == 200, "cannot obtain IMDSv2 token");
    ensure!(reply.body.len() <= 4096, "invalid IMDSv2 token");
    let token = std::str::from_utf8(&reply.body)
        .map_err(|_| anyhow!("invalid IMDSv2 token"))?
        .trim()
        .to_string();
    ensure!(
        !token.is_empty() && token.len() <= 4096 && token.bytes().all(|b| b.is_ascii_graphic()),
        "invalid IMDSv2 token"
    );
    let reply = send(imds_get(
        "/latest/meta-data/iam/security-credentials/",
        &token,
    )?)
    .await?;
    ensure!(
        reply.status == 200,
        "cannot load EC2 instance profile credentials"
    );
    ensure!(
        reply.body.len() <= 4096,
        "invalid EC2 instance profile role"
    );
    let raw = std::str::from_utf8(&reply.body)
        .map_err(|_| anyhow!("invalid EC2 instance profile role"))?;
    let role = raw.trim_end_matches(['\r', '\n']);
    ensure!(
        !role.is_empty()
            && role.len() <= 128
            && role != "."
            && role != ".."
            && role
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"+=,.@_-".contains(&b)),
        "invalid EC2 instance profile role"
    );
    let reply = send(imds_get(
        &format!("/latest/meta-data/iam/security-credentials/{role}"),
        &token,
    )?)
    .await?;
    ensure!(
        reply.status == 200,
        "cannot load EC2 instance profile credentials"
    );
    ensure!(
        reply.body.len() <= 64 * 1024,
        "invalid EC2 instance profile credentials"
    );
    let document: ImdsDocument = serde_json::from_slice(&reply.body)
        .map_err(|_| anyhow!("invalid EC2 instance profile credentials"))?;
    ensure!(
        document.code.as_deref() == Some("Success"),
        "invalid EC2 instance profile credentials"
    );
    build_session(
        &document.access_key_id,
        &document.secret_access_key,
        &document.token,
        &document.expiration,
    )
}

async fn assume_web_identity<S, Fut>(
    region: &str,
    role_arn: &str,
    session_name: &str,
    token: &str,
    send: &S,
) -> Result<Session>
where
    S: Fn(reqwest::Request) -> Fut,
    Fut: Future<Output = Result<HttpReply>>,
{
    ensure!(
        !token.is_empty() && token.len() <= 20_000,
        "invalid OIDC token"
    );
    let body = form(
        "AssumeRoleWithWebIdentity",
        &[
            ("RoleArn", role_arn),
            ("RoleSessionName", session_name),
            ("WebIdentityToken", token),
            ("DurationSeconds", SESSION_SECONDS),
        ],
    );
    let reply = send(post(region, "sts", "/", body, None)?).await?;
    ensure!(success(reply.status), "AWS returned {}", reply.status);
    session(&reply.body)
}

async fn assume_broker<S, Fut>(
    region: &str,
    role_arn: &str,
    source: &AwsCredential,
    send: &S,
) -> Result<Session>
where
    S: Fn(reqwest::Request) -> Fut,
    Fut: Future<Output = Result<HttpReply>>,
{
    let body = form(
        "AssumeRole",
        &[
            ("RoleArn", role_arn),
            ("RoleSessionName", "celld-broker"),
            ("DurationSeconds", SESSION_SECONDS),
        ],
    );
    let reply = send(post(region, "sts", "/", body, Some(source))?).await?;
    ensure!(success(reply.status), "AWS returned {}", reply.status);
    session(&reply.body)
}

async fn sts_assume_target<S, Fut>(
    region: &str,
    role_arn: &str,
    external_id: Option<&str>,
    credentials: &AwsCredential,
    send: &S,
) -> Result<HttpReply>
where
    S: Fn(reqwest::Request) -> Fut,
    Fut: Future<Output = Result<HttpReply>>,
{
    let mut fields = vec![
        ("RoleArn", role_arn),
        ("RoleSessionName", "celld-workspace"),
        ("DurationSeconds", SESSION_SECONDS),
    ];
    if let Some(external_id) = external_id {
        fields.push(("ExternalId", external_id));
    }
    let body = form("AssumeRole", &fields);
    send(post(region, "sts", "/", body, Some(credentials))?).await
}

#[derive(Deserialize)]
struct StsErrorResponse {
    #[serde(rename = "Error")]
    error: StsErrorBody,
}

#[derive(Deserialize)]
struct StsErrorBody {
    #[serde(rename = "Code")]
    code: String,
}

fn access_denied(reply: &HttpReply) -> bool {
    if !(400..600).contains(&reply.status) || reply.body.len() > 64 * 1024 {
        return false;
    }
    let parsed: std::result::Result<StsErrorResponse, _> =
        quick_xml::de::from_reader(reply.body.as_slice());
    matches!(parsed, Ok(response) if response.error.code == "AccessDenied")
}

async fn verify_and_assume<S, Fut>(
    region: &str,
    role_arn: &str,
    external_id: &str,
    credentials: &AwsCredential,
    send: &S,
) -> Result<Session>
where
    S: Fn(reqwest::Request) -> Fut,
    Fut: Future<Output = Result<HttpReply>>,
{
    let missing = sts_assume_target(region, role_arn, None, credentials, send).await?;
    if success(missing.status) {
        bail!("AWS role verification failed: external ID not enforced");
    }
    ensure!(
        access_denied(&missing),
        "AWS role verification failed: missing external ID was not denied with AccessDenied"
    );
    let wrong = sts_assume_target(
        region,
        role_arn,
        Some(&wrong_external_id(external_id)),
        credentials,
        send,
    )
    .await?;
    if success(wrong.status) {
        bail!("AWS role verification failed: external ID not enforced");
    }
    ensure!(
        access_denied(&wrong),
        "AWS role verification failed: wrong external ID was not denied with AccessDenied"
    );
    let correct = sts_assume_target(region, role_arn, Some(external_id), credentials, send).await?;
    ensure!(
        success(correct.status),
        "AWS role verification failed: correct external ID was not accepted"
    );
    session(&correct.body)
}

impl Broker {
    fn check_target(
        &self,
        script: &str,
        role_arn: &str,
        external_id: &str,
        region: &str,
    ) -> Result<()> {
        ensure!(
            self.script == script
                && self.region == region
                && !script.is_empty()
                && !script.starts_with("__loader:")
                && mcp::supported(region),
            "AWS broker not granted"
        );
        let target = role_arn_regex()
            .captures(role_arn)
            .ok_or_else(|| anyhow!("invalid AWS role ARN"))?;
        ensure!(role_arn != self.role_arn, "invalid AWS role ARN");
        ensure!(
            valid_atelier_external_id(external_id),
            "invalid AWS external ID"
        );
        let account = target
            .get(1)
            .ok_or_else(|| anyhow!("invalid AWS role ARN"))?
            .as_str();
        let external_account = external_id.get(60..).unwrap_or("");
        ensure!(
            external_account == account,
            "AWS external ID account does not match target role"
        );
        Ok(())
    }

    fn meta(&self) -> String {
        serde_json::json!({ "functions": self.functions }).to_string()
    }

    async fn broker_credentials_locked<S, Fut>(
        &self,
        state: &mut BrokerState,
        send: &S,
    ) -> Result<Arc<AwsCredential>>
    where
        S: Fn(reqwest::Request) -> Fut,
        Fut: Future<Output = Result<HttpReply>>,
    {
        let now = asyncrt::wall_ms();
        if let Some(session) = state.broker.as_ref() {
            if session.fresh(now) {
                return Ok(session.credentials.clone());
            }
        }
        let session = match self.source {
            SourceKind::Imds => {
                let source = state
                    .source
                    .as_ref()
                    .filter(|session| session.fresh(now))
                    .cloned();
                let source = match source {
                    Some(session) => session,
                    None => {
                        let session = imds_credentials(send).await?;
                        state.source = Some(session.clone());
                        session
                    }
                };
                assume_broker(&self.region, &self.role_arn, &source.credentials, send).await?
            }
            SourceKind::Oidc => {
                let path = self
                    .token_file
                    .clone()
                    .ok_or_else(|| anyhow!("OIDC broker requires tokenFile"))?;
                let fs = asyncrt::fs();
                let token = asyncrt::blocking(move || fs.read(&path))
                    .await
                    .ok()
                    .and_then(Result::ok)
                    .and_then(|bytes| String::from_utf8(bytes).ok())
                    .ok_or_else(|| anyhow!("cannot read AWS web identity token"))?;
                assume_web_identity(
                    &self.region,
                    &self.role_arn,
                    "celld-broker",
                    token.trim(),
                    send,
                )
                .await?
            }
        };
        let credentials = session.credentials.clone();
        state.broker = Some(session);
        Ok(credentials)
    }

    async fn verify_and_store_locked<S, Fut>(
        &self,
        state: &mut BrokerState,
        script: &str,
        role_arn: &str,
        external_id: &str,
        region: &str,
        send: &S,
    ) -> Result<Arc<AwsCredential>>
    where
        S: Fn(reqwest::Request) -> Fut,
        Fut: Future<Output = Result<HttpReply>>,
    {
        let broker = self.broker_credentials_locked(state, send).await?;
        let session = verify_and_assume(region, role_arn, external_id, &broker, send).await?;
        let now = asyncrt::wall_ms();
        state.touch = state.touch.wrapping_add(1);
        let touch = state.touch;
        if let Some(entry) = state
            .roles
            .iter_mut()
            .find(|entry| entry.matches(script, role_arn, external_id, region))
        {
            entry.session = session;
            entry.last_used = touch;
            return Ok(entry.session.credentials.clone());
        }
        if state.roles.len() >= DYNAMIC_CACHE_LIMIT {
            let index = state
                .roles
                .iter()
                .position(|entry| !entry.session.fresh(now))
                .or_else(|| {
                    state
                        .roles
                        .iter()
                        .enumerate()
                        .min_by_key(|(_, entry)| entry.last_used)
                        .map(|(index, _)| index)
                })
                .unwrap_or(0);
            state.roles.remove(index);
        }
        let credentials = session.credentials.clone();
        state.roles.push(DynamicEntry {
            script: script.to_string(),
            role_arn: role_arn.to_string(),
            external_id: external_id.to_string(),
            region: region.to_string(),
            session,
            last_used: touch,
        });
        Ok(credentials)
    }

    async fn credentials_for_call<S, Fut>(
        &self,
        script: &str,
        role_arn: &str,
        external_id: &str,
        region: &str,
        send: &S,
    ) -> Result<Arc<AwsCredential>>
    where
        S: Fn(reqwest::Request) -> Fut,
        Fut: Future<Output = Result<HttpReply>>,
    {
        self.check_target(script, role_arn, external_id, region)?;
        let mut state = self.state.lock().await;
        let now = asyncrt::wall_ms();
        let (exists, fresh) = match state
            .roles
            .iter()
            .find(|entry| entry.matches(script, role_arn, external_id, region))
        {
            Some(entry) => (true, entry.session.fresh(now)),
            None => (false, false),
        };
        if !exists {
            bail!("AWS role not assumed");
        }
        if fresh {
            state.touch = state.touch.wrapping_add(1);
            let touch = state.touch;
            if let Some(entry) = state
                .roles
                .iter_mut()
                .find(|entry| entry.matches(script, role_arn, external_id, region))
            {
                entry.last_used = touch;
                return Ok(entry.session.credentials.clone());
            }
        }
        self.verify_and_store_locked(&mut state, script, role_arn, external_id, region, send)
            .await
    }

    async fn call_with<S, Fut>(
        &self,
        script: &str,
        role_arn: &str,
        external_id: &str,
        region: &str,
        action: &str,
        function: &str,
        payload: String,
        send: &S,
    ) -> Result<String>
    where
        S: Fn(reqwest::Request) -> Fut,
        Fut: Future<Output = Result<HttpReply>>,
    {
        self.check_target(script, role_arn, external_id, region)?;
        match action {
            "getCallerIdentity" => {
                let credentials = self
                    .credentials_for_call(script, role_arn, external_id, region, send)
                    .await?;
                let body = form("GetCallerIdentity", &[]);
                let reply = send(post(region, "sts", "/", body, Some(&credentials))?).await?;
                ensure!(success(reply.status), "AWS returned {}", reply.status);
                let caller: Caller = quick_xml::de::from_reader(reply.body.as_slice())
                    .map_err(|_| anyhow!("invalid STS identity response"))?;
                Ok(serde_json::to_string(&caller.result)?)
            }
            "invoke" => {
                ensure!(
                    self.functions.iter().any(|name| name == function),
                    "AWS action not granted"
                );
                ensure!(payload.len() <= 6 * 1024 * 1024, "Lambda payload too large");
                let credentials = self
                    .credentials_for_call(script, role_arn, external_id, region, send)
                    .await?;
                let path = format!("/2015-03-31/functions/{function}/invocations");
                let reply =
                    send(post(region, "lambda", &path, payload, Some(&credentials))?).await?;
                ensure!(success(reply.status), "AWS returned {}", reply.status);
                ensure!(!reply.function_error, "Lambda function failed");
                String::from_utf8(reply.body).map_err(|_| anyhow!("invalid Lambda response"))
            }
            _ => bail!("AWS action not granted"),
        }
    }

    pub(crate) async fn assume_role(
        &self,
        script: &str,
        role_arn: &str,
        external_id: &str,
        region: &str,
    ) -> Result<String> {
        self.assume_role_with(script, role_arn, external_id, region, &send_http)
            .await
    }

    async fn assume_role_with<S, Fut>(
        &self,
        script: &str,
        role_arn: &str,
        external_id: &str,
        region: &str,
        send: &S,
    ) -> Result<String>
    where
        S: Fn(reqwest::Request) -> Fut,
        Fut: Future<Output = Result<HttpReply>>,
    {
        self.check_target(script, role_arn, external_id, region)?;
        let mut state = self.state.lock().await;
        let now = asyncrt::wall_ms();
        state.touch = state.touch.wrapping_add(1);
        let touch = state.touch;
        let mut fresh = false;
        if let Some(entry) = state
            .roles
            .iter_mut()
            .find(|entry| entry.matches(script, role_arn, external_id, region))
        {
            if entry.session.fresh(now) {
                entry.last_used = touch;
                fresh = true;
            }
        }
        if fresh {
            return Ok(self.meta());
        }
        self.verify_and_store_locked(&mut state, script, role_arn, external_id, region, send)
            .await?;
        Ok(self.meta())
    }

    pub(crate) async fn call(
        &self,
        script: &str,
        role_arn: &str,
        external_id: &str,
        region: &str,
        action: &str,
        function: &str,
        payload: String,
    ) -> Result<String> {
        self.call_with(
            script,
            role_arn,
            external_id,
            region,
            action,
            function,
            payload,
            &send_http,
        )
        .await
    }

    pub(crate) async fn mcp(
        &self,
        script: &str,
        role_arn: &str,
        external_id: &str,
        region: &str,
        options: &str,
        body: String,
    ) -> Result<reqwest::Response> {
        self.check_target(script, role_arn, external_id, region)?;
        let transport = mcp::Transport::parse(options, &body)?;
        let credentials = self
            .credentials_for_call(script, role_arn, external_id, region, &send_http)
            .await?;
        transport.send(region, body, &credentials).await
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

    fn broker(source: &str) -> serde_json::Value {
        let mut value = json!({
            "script":"reports", "region":"eu-west-1",
            "roleArn":"arn:aws:iam::111111111111:role/AtelierBroker",
            "source": source,
            "functions":["make-report"]
        });
        if source == "oidc" {
            value["tokenFile"] = json!("/unused/token");
        }
        value
    }

    const ACCOUNT: &str = "222222222222";

    fn atelier_id(workspace: char) -> String {
        format!("atelier-{}{ACCOUNT}", workspace.to_string().repeat(52))
    }

    fn reply(status: u16, body: impl Into<Vec<u8>>) -> HttpReply {
        HttpReply {
            status,
            body: body.into(),
            function_error: false,
        }
    }

    fn session_xml(action: &str, key: &str) -> Vec<u8> {
        format!(
            "<{action}Response><{action}Result><Credentials>\
             <AccessKeyId>{key}</AccessKeyId><SecretAccessKey>fixture</SecretAccessKey>\
             <SessionToken>{key}token</SessionToken><Expiration>2030-01-01T00:00:00Z</Expiration>\
             </Credentials></{action}Result></{action}Response>"
        )
        .into_bytes()
    }

    fn denied() -> HttpReply {
        reply(
            403,
            "<ErrorResponse><Error><Code>AccessDenied</Code><Message>denied</Message></Error></ErrorResponse>",
        )
    }

    fn fields(request: &reqwest::Request) -> HashMap<String, String> {
        request
            .body()
            .and_then(|body| body.as_bytes())
            .map(|bytes| {
                url::form_urlencoded::parse(bytes)
                    .map(|(k, v)| (k.into_owned(), v.into_owned()))
                    .collect()
            })
            .unwrap_or_default()
    }

    #[test]
    fn broker_config_is_strict_and_off_by_default() {
        assert!(parse_brokers("[]").unwrap().is_empty());
        let mut other_region = broker("imds");
        other_region["region"] = json!("us-east-1");
        assert_eq!(
            parse_brokers(&json!([broker("imds"), other_region]).to_string())
                .unwrap()
                .len(),
            2
        );
        assert!(parse_brokers(&json!([broker("imds"), broker("oidc")]).to_string()).is_err());
        for (field, bad) in [
            ("script", json!("__loader:1")),
            ("script", json!("")),
            ("region", json!("ap-south-1")),
            ("region", json!("cn-north-1")),
            ("roleArn", json!("arn:aws-cn:iam::111111111111:role/Broker")),
            ("roleArn", json!("arn:aws:iam::111111111111:user/Broker")),
            ("source", json!("env")),
            ("functions", json!(["../other"])),
            ("functions", json!(["a", "a"])),
            ("endpoint", json!("https://example.com")),
            ("tokenFile", json!("/unused/token")),
        ] {
            let mut value = broker("imds");
            value[field] = bad;
            assert!(
                parse_brokers(&json!([value]).to_string()).is_err(),
                "{field}"
            );
        }
        let mut missing_token = broker("oidc");
        missing_token.as_object_mut().unwrap().remove("tokenFile");
        assert!(parse_brokers(&json!([missing_token]).to_string()).is_err());
        let mut relative_token = broker("oidc");
        relative_token["tokenFile"] = json!("relative/token");
        assert!(parse_brokers(&json!([relative_token]).to_string()).is_err());
        assert!(parse(&json!([customer()]).to_string()).is_ok());
    }

    #[tokio::test]
    async fn external_id_account_suffix_must_match_target_role_without_egress() {
        let broker = parse_brokers(&json!([broker("imds")]).to_string())
            .unwrap()
            .remove(0);
        let target = "arn:aws:iam::222222222222:role/Customer";
        let mismatch = format!("atelier-{}{}", "a".repeat(52), "123456789012");
        let calls = Cell::new(0);
        let send = |_req: reqwest::Request| -> std::future::Ready<Result<HttpReply>> {
            calls.set(calls.get() + 1);
            std::future::ready(Ok(reply(200, session_xml("AssumeRole", "TARGET"))))
        };
        for error in [
            broker
                .assume_role_with("reports", target, &mismatch, "eu-west-1", &send)
                .await
                .unwrap_err()
                .to_string(),
            broker
                .call_with(
                    "reports",
                    target,
                    &mismatch,
                    "eu-west-1",
                    "getCallerIdentity",
                    "",
                    String::new(),
                    &send,
                )
                .await
                .unwrap_err()
                .to_string(),
        ] {
            assert_eq!(error, "AWS external ID account does not match target role");
        }
        let error = broker
            .mcp(
                "reports",
                target,
                &mismatch,
                "eu-west-1",
                r#"{"method":"GET"}"#,
                String::new(),
            )
            .await
            .err()
            .unwrap()
            .to_string();
        assert_eq!(error, "AWS external ID account does not match target role");
        assert_eq!(calls.get(), 0);
    }

    #[tokio::test]
    async fn imds_broker_verifies_external_id_and_signs_dynamic_role_calls() {
        let broker = parse_brokers(&json!([broker("imds")]).to_string())
            .unwrap()
            .remove(0);
        let calls = Cell::new(0);
        let target = "arn:aws:iam::222222222222:role/Customer";
        let external = atelier_id('a');
        let send = |req: reqwest::Request| -> std::future::Ready<Result<HttpReply>> {
            calls.set(calls.get() + 1);
            let url = req.url().to_string();
            let method = req.method().to_string();
            let headers = req.headers().clone();
            let response = if method == "PUT" {
                assert_eq!(url, "http://169.254.169.254/latest/api/token");
                assert_eq!(headers["x-aws-ec2-metadata-token-ttl-seconds"], "21600");
                assert!(!headers.contains_key("authorization"));
                reply(200, "imds-token")
            } else if url == "http://169.254.169.254/latest/meta-data/iam/security-credentials/" {
                assert_eq!(headers["x-aws-ec2-metadata-token"], "imds-token");
                reply(200, "node-role\n")
            } else if url
                == "http://169.254.169.254/latest/meta-data/iam/security-credentials/node-role"
            {
                assert_eq!(headers["x-aws-ec2-metadata-token"], "imds-token");
                assert!(!headers.contains_key("authorization"));
                reply(
                    200,
                    r#"{"Code":"Success","AccessKeyId":"NODE","SecretAccessKey":"source-secret","Token":"NODEtoken","Expiration":"2030-01-01T00:00:00Z"}"#,
                )
            } else if url.starts_with("https://lambda.eu-west-1.amazonaws.com/") {
                assert_eq!(
                    url,
                    "https://lambda.eu-west-1.amazonaws.com/2015-03-31/functions/make-report/invocations"
                );
                assert_eq!(headers["x-amz-security-token"], "TARGETtoken");
                let auth = headers["authorization"].to_str().unwrap();
                assert!(auth.contains("Credential=TARGET/"));
                assert_eq!(req.body().unwrap().as_bytes().unwrap(), br#"{"value":1}"#);
                reply(200, r#"{"ok":true}"#)
            } else {
                assert_eq!(url, "https://sts.eu-west-1.amazonaws.com/");
                let fields = fields(&req);
                let auth = headers["authorization"].to_str().unwrap();
                if fields.get("Action").map(String::as_str) == Some("GetCallerIdentity") {
                    assert_eq!(headers["x-amz-security-token"], "TARGETtoken");
                    assert!(auth.contains("Credential=TARGET/"));
                    assert!(auth.contains("/eu-west-1/sts/aws4_request"));
                    reply(
                        200,
                        "<GetCallerIdentityResponse><GetCallerIdentityResult>\
                         <Arn>arn:aws:iam::222222222222:role/Customer</Arn>\
                         <UserId>AROATARGET</UserId><Account>222222222222</Account>\
                         </GetCallerIdentityResult></GetCallerIdentityResponse>",
                    )
                } else {
                    assert_eq!(fields["Action"], "AssumeRole");
                    match (
                        fields.get("RoleArn").map(String::as_str),
                        fields.get("ExternalId"),
                    ) {
                        (Some("arn:aws:iam::111111111111:role/AtelierBroker"), None) => {
                            assert!(auth.contains("Credential=NODE/"));
                            assert_eq!(headers["x-amz-security-token"], "NODEtoken");
                            reply(200, session_xml("AssumeRole", "BROKER"))
                        }
                        (Some(role), None) if role == target => {
                            assert!(auth.contains("Credential=BROKER/"));
                            assert_eq!(headers["x-amz-security-token"], "BROKERtoken");
                            denied()
                        }
                        (Some(role), Some(id)) if role == target && id != &external => {
                            assert!(valid_atelier_external_id(id));
                            assert_eq!(&id[60..], &external[60..]);
                            assert_ne!(&id[8..60], &external[8..60]);
                            assert!(auth.contains("Credential=BROKER/"));
                            assert_eq!(headers["x-amz-security-token"], "BROKERtoken");
                            denied()
                        }
                        (Some(role), Some(id)) if role == target && id == &external => {
                            assert!(auth.contains("Credential=BROKER/"));
                            assert_eq!(headers["x-amz-security-token"], "BROKERtoken");
                            reply(200, session_xml("AssumeRole", "TARGET"))
                        }
                        other => panic!("unexpected STS request {other:?}"),
                    }
                }
            };
            std::future::ready(Ok(response))
        };

        let meta = broker
            .assume_role_with("reports", target, &external, "eu-west-1", &send)
            .await
            .unwrap();
        assert_eq!(meta, r#"{"functions":["make-report"]}"#);
        assert_eq!(calls.get(), 7);
        let _ = broker
            .assume_role_with("reports", target, &external, "eu-west-1", &send)
            .await
            .unwrap();
        assert_eq!(calls.get(), 7);

        let identity = broker
            .call_with(
                "reports",
                target,
                &external,
                "eu-west-1",
                "getCallerIdentity",
                "",
                String::new(),
                &send,
            )
            .await
            .unwrap();
        let identity: serde_json::Value = serde_json::from_str(&identity).unwrap();
        assert_eq!(
            identity,
            json!({
                "Account":"222222222222",
                "Arn":"arn:aws:iam::222222222222:role/Customer",
                "UserId":"AROATARGET"
            })
        );
        let output = broker
            .call_with(
                "reports",
                target,
                &external,
                "eu-west-1",
                "invoke",
                "make-report",
                r#"{"value":1}"#.into(),
                &send,
            )
            .await
            .unwrap();
        assert_eq!(output, r#"{"ok":true}"#);
        let before = calls.get();
        let error = broker
            .call_with(
                "reports",
                target,
                &external,
                "eu-west-1",
                "invoke",
                "other",
                "{}".into(),
                &send,
            )
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "AWS action not granted");
        assert_eq!(calls.get(), before);
    }

    #[tokio::test]
    async fn verification_fails_closed_and_never_caches_unproven_roles() {
        let cases = [
            ("missing succeeds", "external ID not enforced"),
            ("wrong succeeds", "external ID not enforced"),
            ("missing wrong error", "missing external ID was not denied"),
            ("wrong wrong error", "wrong external ID was not denied"),
            ("correct denied", "correct external ID was not accepted"),
        ];
        for (mode, expected) in cases {
            let broker = parse_brokers(&json!([broker("imds")]).to_string())
                .unwrap()
                .remove(0);
            let target = "arn:aws:iam::222222222222:role/Customer";
            let external = atelier_id('b');
            let send = |req: reqwest::Request| -> std::future::Ready<Result<HttpReply>> {
                let response = if req.url().host_str() == Some("169.254.169.254") {
                    if req.method() == "PUT" {
                        reply(200, "imds-token")
                    } else if req.url().path().ends_with('/') {
                        reply(200, "node-role")
                    } else {
                        reply(
                            200,
                            r#"{"Code":"Success","AccessKeyId":"NODE","SecretAccessKey":"s","Token":"NODEtoken","Expiration":"2030-01-01T00:00:00Z"}"#,
                        )
                    }
                } else {
                    let fields = fields(&req);
                    if fields["RoleArn"] == "arn:aws:iam::111111111111:role/AtelierBroker" {
                        reply(200, session_xml("AssumeRole", "BROKER"))
                    } else {
                        assert_eq!(fields["RoleArn"], target);
                        let response = match (fields.get("ExternalId"), mode) {
                            (None, "missing succeeds") => {
                                reply(200, session_xml("AssumeRole", "TARGET"))
                            }
                            (None, "missing wrong error") => reply(
                                403,
                                "<ErrorResponse><Error><Code>ValidationError</Code></Error></ErrorResponse>",
                            ),
                            (None, _) => denied(),
                            (Some(id), _) if id == &external => {
                                assert_eq!(mode, "correct denied");
                                denied()
                            }
                            (Some(id), "wrong succeeds") => {
                                assert!(valid_atelier_external_id(id));
                                assert_eq!(&id[60..], &external[60..]);
                                assert_ne!(&id[8..60], &external[8..60]);
                                reply(200, session_xml("AssumeRole", "TARGET"))
                            }
                            (Some(id), "wrong wrong error") => {
                                assert!(valid_atelier_external_id(id));
                                assert_eq!(&id[60..], &external[60..]);
                                assert_ne!(&id[8..60], &external[8..60]);
                                reply(
                                    403,
                                    "<ErrorResponse><Error><Code>ExpiredToken</Code></Error></ErrorResponse>",
                                )
                            }
                            (Some(id), "correct denied") => {
                                assert!(valid_atelier_external_id(id));
                                assert_eq!(&id[60..], &external[60..]);
                                assert_ne!(&id[8..60], &external[8..60]);
                                denied()
                            }
                            _ => denied(),
                        };
                        response
                    }
                };
                std::future::ready(Ok(response))
            };
            let error = broker
                .assume_role_with("reports", target, &external, "eu-west-1", &send)
                .await
                .unwrap_err();
            assert!(error.to_string().contains(expected), "{mode}: {error}");
            assert!(broker
                .call_with(
                    "reports",
                    target,
                    &external,
                    "eu-west-1",
                    "getCallerIdentity",
                    "",
                    String::new(),
                    &send,
                )
                .await
                .is_err());
            assert!(broker.state.try_lock().unwrap().roles.is_empty(), "{mode}");
        }
    }

    #[tokio::test]
    async fn dynamic_cache_and_calls_are_scoped_by_script_role_id_and_region() {
        let broker = parse_brokers(&json!([broker("imds")]).to_string())
            .unwrap()
            .remove(0);
        let target = "arn:aws:iam::222222222222:role/Customer";
        let id1 = atelier_id('1');
        let id2 = atelier_id('2');
        let send = |req: reqwest::Request| -> std::future::Ready<Result<HttpReply>> {
            let response = if req.url().host_str() == Some("169.254.169.254") {
                if req.method() == "PUT" {
                    reply(200, "imds-token")
                } else if req.url().path().ends_with('/') {
                    reply(200, "node-role")
                } else {
                    reply(
                        200,
                        r#"{"Code":"Success","AccessKeyId":"NODE","SecretAccessKey":"s","Token":"NODEtoken","Expiration":"2030-01-01T00:00:00Z"}"#,
                    )
                }
            } else if req.url().host_str() == Some("sts.eu-west-1.amazonaws.com") {
                let fields = fields(&req);
                if fields.get("Action").map(String::as_str) == Some("GetCallerIdentity") {
                    let token = req.headers()["x-amz-security-token"].to_str().unwrap();
                    let account = if token == "TARGET1token" {
                        "111111111111"
                    } else if token == "TARGET2token" {
                        "222222222222"
                    } else {
                        panic!("unexpected token {token}");
                    };
                    reply(
                        200,
                        format!(
                            "<GetCallerIdentityResponse><GetCallerIdentityResult>\
                            <Arn>arn:aws:iam::{account}:role/Customer</Arn>\
                            <UserId>AROA</UserId><Account>{account}</Account>\
                            </GetCallerIdentityResult></GetCallerIdentityResponse>"
                        ),
                    )
                } else if fields["RoleArn"] == "arn:aws:iam::111111111111:role/AtelierBroker" {
                    let auth = req.headers()["authorization"].to_str().unwrap();
                    assert!(auth.contains("Credential=NODE/"));
                    reply(200, session_xml("AssumeRole", "BROKER"))
                } else {
                    assert_eq!(fields["RoleArn"], target);
                    match fields.get("ExternalId").map(String::as_str) {
                        None => denied(),
                        Some(id) if id == id1 || id == id2 => {
                            let key = if id == id1 { "TARGET1" } else { "TARGET2" };
                            reply(200, session_xml("AssumeRole", key))
                        }
                        Some(id) => {
                            assert!(valid_atelier_external_id(id));
                            denied()
                        }
                    }
                }
            } else {
                panic!("unexpected request {}", req.url());
            };
            std::future::ready(Ok(response))
        };
        broker
            .assume_role_with("reports", target, &id1, "eu-west-1", &send)
            .await
            .unwrap();
        broker
            .assume_role_with("reports", target, &id2, "eu-west-1", &send)
            .await
            .unwrap();
        assert_eq!(broker.state.try_lock().unwrap().roles.len(), 2);
        for (id, account) in [(&id1, "111111111111"), (&id2, "222222222222")] {
            let identity = broker
                .call_with(
                    "reports",
                    target,
                    id,
                    "eu-west-1",
                    "getCallerIdentity",
                    "",
                    String::new(),
                    &send,
                )
                .await
                .unwrap();
            let identity: serde_json::Value = serde_json::from_str(&identity).unwrap();
            assert_eq!(identity["Account"], account);
        }
        let other_id = atelier_id('3');
        assert_eq!(
            broker
                .call_with(
                    "reports",
                    target,
                    &other_id,
                    "eu-west-1",
                    "getCallerIdentity",
                    "",
                    String::new(),
                    &send,
                )
                .await
                .unwrap_err()
                .to_string(),
            "AWS role not assumed"
        );
        assert_eq!(
            broker
                .call_with(
                    "reports",
                    target,
                    &id1,
                    "us-east-1",
                    "getCallerIdentity",
                    "",
                    String::new(),
                    &send,
                )
                .await
                .unwrap_err()
                .to_string(),
            "AWS broker not granted"
        );
        assert_eq!(
            broker
                .call_with(
                    "other",
                    target,
                    &id1,
                    "eu-west-1",
                    "getCallerIdentity",
                    "",
                    String::new(),
                    &send,
                )
                .await
                .unwrap_err()
                .to_string(),
            "AWS broker not granted"
        );
        let other_role = "arn:aws:iam::222222222222:role/Another";
        assert_eq!(
            broker
                .call_with(
                    "reports",
                    other_role,
                    &id1,
                    "eu-west-1",
                    "getCallerIdentity",
                    "",
                    String::new(),
                    &send,
                )
                .await
                .unwrap_err()
                .to_string(),
            "AWS role not assumed"
        );
        let old_shape = format!("atelier-{}", "a".repeat(64));
        let non_decimal = format!("atelier-{}{ACCOUNT}", "a".repeat(51)) + "a";
        let uppercase = atelier_id('A');
        for (arn, id) in [
            ("arn:aws-cn:iam::222222222222:role/Customer", id1.as_str()),
            ("arn:aws:iam::111111111111:role/AtelierBroker", id1.as_str()),
            (target, "atelier-short"),
            (target, old_shape.as_str()),
            (target, non_decimal.as_str()),
            (target, uppercase.as_str()),
        ] {
            assert!(broker
                .call_with(
                    "reports",
                    arn,
                    id,
                    "eu-west-1",
                    "getCallerIdentity",
                    "",
                    String::new(),
                    &send,
                )
                .await
                .is_err());
        }
    }

    #[tokio::test]
    async fn dynamic_role_cache_is_bounded_and_evicts_oldest_entries() {
        let broker = parse_brokers(&json!([broker("imds")]).to_string())
            .unwrap()
            .remove(0);
        let target = "arn:aws:iam::222222222222:role/Customer";
        let zero_id = atelier_id('0');
        let send = |req: reqwest::Request| -> std::future::Ready<Result<HttpReply>> {
            let response = if req.url().host_str() == Some("169.254.169.254") {
                if req.method() == "PUT" {
                    reply(200, "imds-token")
                } else if req.url().path().ends_with('/') {
                    reply(200, "node-role")
                } else {
                    reply(
                        200,
                        r#"{"Code":"Success","AccessKeyId":"NODE","SecretAccessKey":"s","Token":"NODEtoken","Expiration":"2030-01-01T00:00:00Z"}"#,
                    )
                }
            } else {
                let fields = fields(&req);
                if fields["RoleArn"] == "arn:aws:iam::111111111111:role/AtelierBroker" {
                    reply(200, session_xml("AssumeRole", "BROKER"))
                } else {
                    match fields.get("ExternalId").map(String::as_str) {
                        None => denied(),
                        Some(id) if id == zero_id => denied(),
                        Some(_) => reply(200, session_xml("AssumeRole", "TARGET")),
                    }
                }
            };
            std::future::ready(Ok(response))
        };
        let total = DYNAMIC_CACHE_LIMIT + 5;
        for index in 1..=total {
            let external = format!("atelier-{index:052x}{ACCOUNT}");
            broker
                .assume_role_with("reports", target, &external, "eu-west-1", &send)
                .await
                .unwrap();
        }
        assert_eq!(
            broker.state.try_lock().unwrap().roles.len(),
            DYNAMIC_CACHE_LIMIT
        );
        let oldest = format!("atelier-{:052x}{ACCOUNT}", 1);
        assert_eq!(
            broker
                .call_with(
                    "reports",
                    target,
                    &oldest,
                    "eu-west-1",
                    "getCallerIdentity",
                    "",
                    String::new(),
                    &send,
                )
                .await
                .unwrap_err()
                .to_string(),
            "AWS role not assumed"
        );
        let newest = format!("atelier-{total:052x}{ACCOUNT}");
        assert!(broker
            .assume_role_with("reports", target, &newest, "eu-west-1", &send)
            .await
            .is_ok());
    }

    #[tokio::test]
    async fn oidc_broker_exchanges_web_identity_for_the_dedicated_broker_role() {
        let calls = Cell::new(0);
        let send = |req: reqwest::Request| -> std::future::Ready<Result<HttpReply>> {
            calls.set(calls.get() + 1);
            assert_eq!(req.method(), "POST");
            assert_eq!(req.url().as_str(), "https://sts.eu-west-1.amazonaws.com/");
            assert!(!req.headers().contains_key("authorization"));
            let fields = fields(&req);
            assert_eq!(fields["Action"], "AssumeRoleWithWebIdentity");
            assert_eq!(
                fields["RoleArn"],
                "arn:aws:iam::111111111111:role/AtelierBroker"
            );
            assert_eq!(fields["RoleSessionName"], "celld-broker");
            assert_eq!(fields["WebIdentityToken"], "fixture-token");
            assert_eq!(fields["DurationSeconds"], "900");
            std::future::ready(Ok(reply(
                200,
                session_xml("AssumeRoleWithWebIdentity", "BROKER"),
            )))
        };
        let session = assume_web_identity(
            "eu-west-1",
            "arn:aws:iam::111111111111:role/AtelierBroker",
            "celld-broker",
            "fixture-token",
            &send,
        )
        .await
        .unwrap();
        assert_eq!(session.credentials.key_id, "BROKER");
        assert_eq!(session.credentials.token.as_deref(), Some("BROKERtoken"));
        assert_eq!(calls.get(), 1);
    }

    #[tokio::test]
    async fn dynamic_mcp_rejects_foreign_targets_and_routing_overrides_before_network() {
        let broker = parse_brokers(&json!([broker("imds")]).to_string())
            .unwrap()
            .remove(0);
        let target = "arn:aws:iam::222222222222:role/Customer";
        let external = atelier_id('c');
        assert_eq!(
            broker
                .mcp(
                    "other",
                    target,
                    &external,
                    "eu-west-1",
                    r#"{"method":"POST"}"#,
                    r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#.into(),
                )
                .await
                .err()
                .unwrap()
                .to_string(),
            "AWS broker not granted"
        );
        let error = broker
            .mcp(
                "reports",
                target,
                &external,
                "eu-west-1",
                r#"{"method":"GET","url":"https://example.com"}"#,
                String::new(),
            )
            .await
            .err()
            .unwrap()
            .to_string();
        assert!(!error.is_empty());
    }
}
