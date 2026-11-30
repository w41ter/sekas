// Copyright 2026-present The Sekas Authors.
// Licensed under the Apache License, Version 2.0.

use std::collections::HashSet;
use std::time::Duration;

use serde::Serialize;
use serde::de::DeserializeOwned;
use vaelo::http::{self, BodyExt, Method, StatusCode};

#[derive(Debug, thiserror::Error)]
#[error("HTTP {status}: {body}")]
pub struct Status {
    pub status: StatusCode,
    body: String,
}

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

pub struct Admin {
    nodes: Vec<String>,
}

impl Admin {
    pub fn new(nodes: Vec<String>) -> Self {
        Self { nodes }
    }

    pub async fn get<T: DeserializeOwned>(&self, path: &str, params: &[(&str, &str)]) -> Result<T> {
        let query =
            url::form_urlencoded::Serializer::new(String::new()).extend_pairs(params).finish();
        let uri = if query.is_empty() { path.to_owned() } else { format!("{path}?{query}") };
        self.request(Method::GET, &uri, &[]).await
    }

    #[allow(dead_code)]
    pub async fn post<T: DeserializeOwned>(&self, path: &str, data: &impl Serialize) -> Result<T> {
        self.request(Method::POST, path, &serde_json::to_vec(data)?).await
    }

    async fn request<T: DeserializeOwned>(
        &self,
        method: Method,
        uri: &str,
        body: &[u8],
    ) -> Result<T> {
        sekas_runtime::time::timeout(Duration::from_secs(15), async {
            loop {
                let mut nodes = self.nodes.clone();
                let mut seen = HashSet::new();
                let mut retry = false;
                let mut last_error = None;
                while let Some(addr) = nodes.pop() {
                    if !seen.insert(addr.clone()) {
                        continue;
                    }
                    let (status, headers, data) = match send(&addr, &method, uri, body).await {
                        Ok(response) => response,
                        Err(err) => {
                            last_error = Some(err);
                            continue;
                        }
                    };
                    if status.is_success() {
                        return Ok(serde_json::from_slice(&data)?);
                    }
                    if status.is_redirection()
                        && let Some(location) = headers.get("location")
                    {
                        let target: http::Uri = location.to_str()?.parse()?;
                        nodes.push(
                            target.authority().ok_or("redirect address missing")?.to_string(),
                        );
                        continue;
                    }
                    let error = Box::new(Status { status, body: String::from_utf8(data)? });
                    if status == StatusCode::SERVICE_UNAVAILABLE {
                        retry = true;
                        last_error = Some(error);
                    } else {
                        return Err(error as Box<dyn std::error::Error + Send + Sync>);
                    }
                }
                if !retry {
                    return Err(
                        last_error.unwrap_or_else(|| "no reachable test Admin HTTP node".into())
                    );
                }
                sekas_runtime::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await?
    }
}

async fn send(
    addr: &str,
    method: &Method,
    path: &str,
    data: &[u8],
) -> Result<(StatusCode, http::HeaderMap, Vec<u8>)> {
    let client =
        http::Client::http1(addr.parse()?).connect_timeout(Duration::from_secs(1)).build()?;
    let mut buffer = vaelo::IoBufBuilder::new();
    bytes::BufMut::put_slice(&mut buffer, data);
    let request = http::Request::builder()
        .method(method)
        .uri(path)
        .header("content-type", "application/json")
        .body(http::Full::new(buffer.finish()))?;
    let response = client.request(request).timeout(Duration::from_secs(4)).await?;
    let (parts, body) = response.into_parts();
    let data = body.collect().await?;
    Ok((parts.status, parts.headers, data.chunks().flatten().copied().collect()))
}
