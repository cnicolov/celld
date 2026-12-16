//! Streamable HTTP to the managed AWS MCP Server. This capability grants
//! access according to the target role's IAM policies, independently of
//! the direct Lambda binding. Neither a URL nor arbitrary headers come from JS.

use super::{execute, signed_request, Grant};
use anyhow::{anyhow, ensure, Result};
use object_store::aws::AwsCredential;
use serde::Deserialize;
use std::time::Duration;

// https://docs.aws.amazon.com/agent-toolkit/latest/userguide/getting-started-aws-mcp-server.html
pub(super) fn supported(region: &str) -> bool {
    matches!(
        region,
        "us-east-1"
            | "us-west-2"
            | "ap-southeast-1"
            | "ap-southeast-2"
            | "ap-northeast-1"
            | "eu-central-1"
            | "eu-west-1"
            | "eu-west-2"
    )
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Transport {
    method: String,
    session: Option<String>,
    protocol: Option<String>,
    last_event_id: Option<String>,
}

impl Transport {
    pub(super) fn parse(options: &str, body: &str) -> Result<Self> {
        let transport: Self = serde_json::from_str(options)?;
        match transport.method.as_str() {
            "POST" => {
                ensure!(body.len() <= 6 * 1024 * 1024, "AWS MCP request too large");
                let message: &serde_json::value::RawValue =
                    serde_json::from_str(body).map_err(|_| anyhow!("invalid AWS MCP JSON"))?;
                ensure!(message.get().starts_with('{'), "expected an MCP message");
            }
            "GET" | "DELETE" => ensure!(body.is_empty(), "unexpected AWS MCP request body"),
            _ => anyhow::bail!("unsupported AWS MCP method"),
        }
        for value in [
            &transport.session,
            &transport.protocol,
            &transport.last_event_id,
        ]
        .into_iter()
        .flatten()
        {
            ensure!(
                !value.is_empty()
                    && value.len() <= 4096
                    && value.bytes().all(|b| b.is_ascii_graphic()),
                "invalid AWS MCP header"
            );
        }
        Ok(transport)
    }

    fn sign(
        self,
        region: &str,
        body: String,
        credentials: &AwsCredential,
    ) -> Result<reqwest::Request> {
        let mut builder = hyper::Request::builder()
            .method(self.method.as_str())
            .uri(format!("https://aws-mcp.{region}.api.aws/mcp"));
        if self.method == "POST" {
            builder = builder
                .header("content-type", "application/json")
                .header("accept", "application/json, text/event-stream");
        } else if self.method == "GET" {
            builder = builder.header("accept", "text/event-stream");
            if let Some(id) = self.last_event_id {
                builder = builder.header("last-event-id", id);
            }
        }
        if let Some(session) = self.session {
            builder = builder.header("mcp-session-id", session);
        }
        if let Some(version) = self.protocol {
            builder = builder.header("mcp-protocol-version", version);
        }
        let mut request =
            signed_request(builder, body.into(), "aws-mcp", region, Some(credentials))?;
        // Bound long-lived SSE requests independently of the shorter STS timeout.
        *request.timeout_mut() = Some(Duration::from_secs(300));
        Ok(request)
    }

    pub(super) async fn send(
        self,
        region: &str,
        body: String,
        credentials: &AwsCredential,
    ) -> Result<reqwest::Response> {
        let response = execute(self.sign(region, body, credentials)?).await?;
        ensure!(
            !response.status().is_redirection(),
            "AWS MCP redirect refused"
        );
        Ok(response)
    }
}

impl Grant {
    pub(crate) async fn mcp(&self, options: &str, body: String) -> Result<reqwest::Response> {
        let region = self
            .mcp_region
            .as_deref()
            .ok_or_else(|| anyhow!("AWS MCP not granted"))?;
        let transport = Transport::parse(options, &body)?;
        let credentials = self.credentials().await?;
        transport.send(region, body, &credentials).await
    }

    pub(crate) fn mcp_headers(response: &reqwest::Response) -> Vec<(&'static str, &str)> {
        [
            "content-type",
            "mcp-session-id",
            "mcp-protocol-version",
            "retry-after",
            "allow",
        ]
        .into_iter()
        .filter_map(|name| Some((name, response.headers().get(name)?.to_str().ok()?)))
        .chain([("cache-control", "no-store")])
        .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn signs_streamable_http_for_the_configured_endpoint_only() {
        let credentials = AwsCredential {
            key_id: "TARGET".into(),
            secret_key: "fixture".into(),
            token: Some("session-token".into()),
        };
        for method in ["POST", "GET", "DELETE"] {
            let body = if method == "POST" {
                r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#
            } else {
                ""
            };
            let options = json!({"method":method,"session":"client-session","protocol":"2025-06-18","lastEventId":"evt-3"});
            let request = Transport::parse(&options.to_string(), body)
                .unwrap()
                .sign("eu-west-1", body.into(), &credentials)
                .unwrap();
            assert_eq!(
                request.url().as_str(),
                "https://aws-mcp.eu-west-1.api.aws/mcp"
            );
            assert_eq!(request.method(), method);
            assert_eq!(
                request
                    .body()
                    .and_then(|b| b.as_bytes())
                    .unwrap_or_default(),
                body.as_bytes()
            );
            let headers = request.headers();
            assert_eq!(headers["mcp-session-id"], "client-session");
            assert_eq!(headers["x-amz-security-token"], "session-token");
            assert_eq!(headers.contains_key("last-event-id"), method == "GET");
            let auth = headers["authorization"].to_str().unwrap();
            assert!(
                auth.contains("Credential=TARGET/")
                    && auth.contains("/eu-west-1/aws-mcp/aws4_request")
            );
            assert!(auth.contains("mcp-protocol-version;mcp-session-id"));
        }
    }

    #[test]
    fn rejects_routing_overrides_and_filters_response_metadata() {
        for extra in [
            "url",
            "host",
            "authorization",
            "cookie",
            "x-amz-security-token",
        ] {
            let options = json!({"method":"GET", (extra):"unexpected"});
            assert!(Transport::parse(&options.to_string(), "").is_err());
        }
        assert!(Transport::parse(r#"{"method":"PUT"}"#, "").is_err());
        assert!(
            Transport::parse(r#"{"method":"GET","session":"bad\r\nHost: other"}"#, "").is_err()
        );
        assert!(Transport::parse(r#"{"method":"POST"}"#, "<not json>").is_err());
        let response = hyper::Response::builder()
            .header("mcp-session-id", "s1")
            .header("set-cookie", "private")
            .header("authorization", "private")
            .header("content-type", "text/event-stream")
            .body("")
            .unwrap()
            .into();
        assert_eq!(
            Grant::mcp_headers(&response),
            [
                ("content-type", "text/event-stream"),
                ("mcp-session-id", "s1"),
                ("cache-control", "no-store"),
            ]
        );
    }
}
