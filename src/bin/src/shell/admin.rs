// Copyright 2026-present The Sekas Authors.
// Licensed under the Apache License, Version 2.0.

//! The shell client for the node's Admin HTTP service.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Mutex;
use std::time::Duration;

use serde::Serialize;
use serde::de::DeserializeOwned;
use vaelo::http::{self, BodyExt, Method, StatusCode};

#[derive(Debug, thiserror::Error)]
pub(super) enum Error {
    #[error("HTTP {status}: {body}")]
    Status { status: StatusCode, body: String },
    #[error("{0}")]
    Transport(#[from] http::Error),
    #[error("invalid Admin HTTP address {0}")]
    Address(String),
    #[error("Admin HTTP request timed out")]
    Timeout,
    #[error("invalid Admin JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("no reachable Admin HTTP node")]
    Unavailable,
}

type Result<T> = std::result::Result<T, Error>;

pub(super) struct AdminClient {
    seeds: Vec<String>,
    local_addr: Option<String>,
    connection_timeout: Duration,
    request_timeout: Duration,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    clients: HashMap<String, http::Client>,
    preferred: Option<String>,
}

impl AdminClient {
    pub fn new(
        addrs: Vec<String>,
        local_addr: Option<String>,
        connection_timeout: Option<Duration>,
        request_timeout: Option<Duration>,
    ) -> Self {
        Self {
            seeds: addrs,
            local_addr,
            connection_timeout: connection_timeout.unwrap_or(Duration::from_secs(2)),
            request_timeout: request_timeout.unwrap_or(Duration::from_secs(30)),
            state: Mutex::default(),
        }
    }

    pub async fn get<T: DeserializeOwned>(&self, path: &str, params: &[(&str, &str)]) -> Result<T> {
        let uri = if params.is_empty() {
            path.to_owned()
        } else {
            let query =
                url::form_urlencoded::Serializer::new(String::new()).extend_pairs(params).finish();
            format!("{path}?{query}")
        };
        let body = self.request(Method::GET, &uri, &[]).await?;
        Ok(serde_json::from_slice(&body)?)
    }

    pub async fn post<T: DeserializeOwned>(&self, path: &str, value: &impl Serialize) -> Result<T> {
        let body = self.request(Method::POST, path, &serde_json::to_vec(value)?).await?;
        Ok(serde_json::from_slice(&body)?)
    }

    pub fn local_addr(&self) -> Option<&str> {
        self.local_addr.as_deref()
    }

    pub async fn get_local<T: DeserializeOwned>(&self, uri: &str) -> Result<T> {
        let addr = self
            .local_addr()
            .or_else(|| self.seeds.first().map(String::as_str))
            .ok_or(Error::Unavailable)?;
        self.local_request(addr, Method::GET, uri, &[]).await
    }

    pub async fn post_local<T: DeserializeOwned>(
        &self,
        addr: &str,
        uri: &str,
        value: &impl Serialize,
    ) -> Result<T> {
        self.local_request(addr, Method::POST, uri, &serde_json::to_vec(value)?).await
    }

    async fn local_request<T: DeserializeOwned>(
        &self,
        addr: &str,
        method: Method,
        uri: &str,
        body: &[u8],
    ) -> Result<T> {
        let addr = addr.strip_prefix("http://").unwrap_or(addr);
        let (status, _, bytes) = sekas_runtime::time::timeout(self.request_timeout, async {
            let client = self.client(addr).await?;
            self.send(&client, addr, &method, uri, body).await
        })
        .await
        .map_err(|_| Error::Timeout)??;
        if !status.is_success() {
            return Err(Error::Status {
                status,
                body: String::from_utf8_lossy(&bytes).into_owned(),
            });
        }
        Ok(serde_json::from_slice(&bytes)?)
    }

    async fn client(&self, addr: &str) -> Result<http::Client> {
        if let Some(client) = self.state.lock().unwrap().clients.get(addr).cloned() {
            return Ok(client);
        }
        let connect_timeout = self.connection_timeout;
        let mut addresses =
            sekas_runtime::time::timeout(connect_timeout, sekas_runtime::lookup_host(addr))
                .await
                .map_err(|_| Error::Timeout)?
                .map_err(|_| Error::Address(addr.into()))?
                .collect::<Vec<_>>();
        // The default server bind and shell seed are IPv4.
        addresses.sort_by_key(|addr| addr.is_ipv6());
        let address = addresses.first().ok_or_else(|| Error::Address(addr.into()))?;
        let client = http::Client::http1(*address).connect_timeout(connect_timeout).build()?;
        self.state.lock().unwrap().clients.insert(addr.into(), client.clone());
        Ok(client)
    }

    async fn send(
        &self,
        client: &http::Client,
        addr: &str,
        method: &Method,
        uri: &str,
        body: &[u8],
    ) -> Result<(StatusCode, http::HeaderMap, Vec<u8>)> {
        let mut request = http::Request::builder().method(method).uri(uri).header("host", addr);
        if *method == Method::POST {
            request = request.header("content-type", "application/json");
        }
        let mut buffer = vaelo::IoBufBuilder::new();
        bytes::BufMut::put_slice(&mut buffer, body);
        let request = request
            .body(http::Full::new(buffer.finish()))
            .map_err(|err| http::Error::InvalidRequest(err.to_string()))?;
        let response = client.request(request).await?;
        let (parts, body) = response.into_parts();
        let content = body.collect().await?;
        Ok((parts.status, parts.headers, content.chunks().flatten().copied().collect()))
    }

    async fn request(&self, method: Method, uri: &str, body: &[u8]) -> Result<Vec<u8>> {
        let timeout = self.request_timeout;
        sekas_runtime::time::timeout(timeout, async {
            let mut delay = Duration::from_millis(25);
            loop {
                if let Some(response) = self.try_nodes(&method, uri, body).await? {
                    return Ok(response);
                }
                sekas_runtime::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_millis(250));
            }
        })
        .await
        .map_err(|_| Error::Timeout)?
    }

    async fn try_nodes(&self, method: &Method, uri: &str, body: &[u8]) -> Result<Option<Vec<u8>>> {
        let read_only = *method == Method::GET;
        let preferred = self.state.lock().unwrap().preferred.clone();
        let mut pending: VecDeque<_> = preferred
            .iter()
            .cloned()
            .chain(
                self.seeds
                    .iter()
                    .map(|seed| seed.strip_prefix("http://").unwrap_or(seed).to_owned()),
            )
            .collect();
        let mut visited = HashSet::new();
        let mut redirects = 0;
        let mut root_pending = false;
        let mut last_error = Error::Unavailable;
        while let Some(addr) = pending.pop_front() {
            if !visited.insert(addr.clone()) {
                continue;
            }
            let client = match self.client(&addr).await {
                Ok(client) => client,
                Err(err) => {
                    last_error = err;
                    continue;
                }
            };
            // Check a new seed before submitting a mutation. A failed mutation response
            // could mean it already took effect, so it cannot be replayed on transport
            // errors.
            if !read_only && preferred.as_deref() != Some(&addr) {
                match self.send(&client, &addr, &Method::GET, "/admin/health", &[]).await {
                    Ok((StatusCode::OK, _, _)) => {}
                    Ok((status, _, body)) => {
                        last_error = Error::Status {
                            status,
                            body: String::from_utf8_lossy(&body).into_owned(),
                        };
                        continue;
                    }
                    Err(err) => {
                        last_error = err;
                        continue;
                    }
                }
            }
            let (status, headers, bytes) = match self.send(&client, &addr, method, uri, body).await
            {
                Ok(response) => response,
                Err(err) => {
                    self.state.lock().unwrap().preferred = None;
                    if !read_only {
                        return Err(err);
                    }
                    last_error = err;
                    continue;
                }
            };
            if status.is_success() {
                self.state.lock().unwrap().preferred = Some(addr);
                return Ok(Some(bytes));
            }
            last_error =
                Error::Status { status, body: String::from_utf8_lossy(&bytes).into_owned() };
            if matches!(status, StatusCode::TEMPORARY_REDIRECT | StatusCode::PERMANENT_REDIRECT) {
                redirects += 1;
                let target = headers
                    .get("location")
                    .and_then(|location| location.to_str().ok())
                    .and_then(|location| location.parse::<http::Uri>().ok())
                    .filter(|location| location.scheme_str() == Some("http"))
                    .and_then(|location| location.authority().map(ToString::to_string));
                if let Some(target) = target.filter(|_| redirects <= 8) {
                    pending.push_front(target);
                    continue;
                }
            }
            if status == StatusCode::SERVICE_UNAVAILABLE && headers.contains_key("retry-after") {
                root_pending = true;
                continue;
            }
            return Err(last_error);
        }
        self.state.lock().unwrap().preferred = None;
        if root_pending { Ok(None) } else { Err(last_error) }
    }
}
