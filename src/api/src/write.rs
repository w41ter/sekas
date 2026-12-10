// Copyright 2023-present The Engula Authors.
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

use crate::server::v1::{Error, ShardWriteResponse, WriteRequest, error_detail_union};

/// A set of helper functions to simplify `WriteRequest` interface.
impl WriteRequest {
    pub fn user_key(&self) -> &[u8] {
        match self {
            WriteRequest::Put(put) => &put.key,
            WriteRequest::Delete(del) => &del.key,
        }
    }
}

impl ShardWriteResponse {
    /// Return the error that caused the batch to fail.
    pub fn into_result(self) -> Result<(), Error> {
        let mut first_error = None;
        for result in self.deletes.into_iter().chain(self.puts) {
            if let Err(error) = result.into_result() {
                // A failed condition marks the rest of the batch as unexecuted.
                let detail = error.details.first().and_then(|detail| detail.detail.as_ref());
                if matches!(
                    detail.and_then(|detail| detail.value.as_ref()),
                    Some(error_detail_union::Value::CasFailed(_))
                ) {
                    return Err(error);
                }
                first_error.get_or_insert(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}
