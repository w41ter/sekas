// Copyright 2022 The Engula Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::HashMap;
use std::sync::Arc;

use vaelo::http::{self, Method};

use super::operations::{Operation, Operations, ROUTES};

#[crate::async_trait]
pub(super) trait HttpHandle: Send + Sync {
    async fn call(
        &self,
        path: &str,
        params: &HashMap<String, String>,
    ) -> crate::Result<http::Response<String>>;
}

pub(super) struct Router {
    handles: HashMap<(Method, String), Handler>,
}

enum Handler {
    Legacy(Arc<dyn HttpHandle>),
    Operations(Arc<Operations>, Operation),
}

#[derive(Clone)]
pub struct AdminService {
    inner: Arc<Router>,
}

impl AdminService {
    pub(super) fn new(inner: Router) -> Self {
        Self { inner: Arc::new(inner) }
    }

    pub(crate) fn register(&self, mut builder: vaelo::ServerBuilder) -> vaelo::ServerBuilder {
        for (method, path) in self.inner.handles.keys() {
            let admin = self.clone();
            builder = builder.route(method.clone(), path.clone(), move |request| {
                let admin = admin.clone();
                async move {
                    let response = admin.call(request).await;
                    Ok::<_, http::Error>(response.map(|body| {
                        let mut buffer = vaelo::IoBufBuilder::new();
                        bytes::BufMut::put_slice(&mut buffer, body.as_bytes());
                        http::Full::new(buffer.finish())
                    }))
                }
            });
        }
        builder
    }

    async fn call(&self, request: http::Request<http::Incoming>) -> http::Response<String> {
        let path = request.uri().path().to_owned();
        let params = request
            .uri()
            .query()
            .map(|query| url::form_urlencoded::parse(query.as_bytes()).into_owned().collect())
            .unwrap_or_default();
        match self.inner.handles.get(&(request.method().clone(), path.clone())) {
            Some(Handler::Operations(handle, operation)) => {
                handle.call(*operation, request, &params).await
            }
            Some(Handler::Legacy(handle)) => match handle.call(&path, &params).await {
                Ok(response) => response,
                Err(error) => response(http::StatusCode::INTERNAL_SERVER_ERROR, error.to_string()),
            },
            None => response(http::StatusCode::NOT_FOUND, String::new()),
        }
    }
}

impl Router {
    pub fn empty() -> Self {
        Self { handles: HashMap::new() }
    }

    pub fn route(mut self, path: &str, handle: impl HttpHandle + 'static) -> Self {
        let path = format!("/admin{path}");
        let handle = Arc::new(handle);
        for method in [Method::GET, Method::POST] {
            self.handles.insert((method, path.clone()), Handler::Legacy(handle.clone()));
        }
        self
    }

    pub fn operations(mut self, operations: Operations) -> Self {
        let operations = Arc::new(operations);
        for (method, path, operation) in ROUTES {
            self.handles.insert(
                (method.clone(), (*path).into()),
                Handler::Operations(operations.clone(), *operation),
            );
        }
        self
    }
}

pub(super) fn response(status: http::StatusCode, body: String) -> http::Response<String> {
    http::Response::builder().status(status).body(body).unwrap()
}
