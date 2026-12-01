// Copyright 2026-present The Sekas Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

const GROUP_BYTES: usize = 8;
const ENCODED_GROUP_BYTES: usize = GROUP_BYTES + 1;
const CONTINUATION: u8 = b'9';

pub fn encoded_len(len: usize) -> usize {
    len.div_ceil(GROUP_BYTES).max(1) * ENCODED_GROUP_BYTES
}

pub fn encode(key: &[u8]) -> Vec<u8> {
    let mut encoded = Vec::with_capacity(encoded_len(key.len()));
    append(&mut encoded, key);
    encoded
}

/// Append an order-preserving, self-delimiting byte string. Each group ends
/// with a continuation marker or the length of the final group's data.
pub fn append(encoded: &mut Vec<u8>, key: &[u8]) {
    let mut groups = key.chunks(GROUP_BYTES);
    let last = groups.next_back().unwrap_or_default();
    for group in groups {
        encoded.extend_from_slice(group);
        encoded.push(CONTINUATION);
    }
    encoded.extend_from_slice(last);
    encoded.resize(encoded.len() + GROUP_BYTES - last.len(), 0);
    encoded.push(b'0' + last.len() as u8);
}

pub fn is_encoded_key(key: &[u8]) -> bool {
    let (groups, remainder) = key.as_chunks::<ENCODED_GROUP_BYTES>();
    let Some((last, preceding)) = groups.split_last() else { return false };
    let Some(len) = last[GROUP_BYTES].checked_sub(b'0').map(usize::from) else {
        return false;
    };
    remainder.is_empty()
        && len <= GROUP_BYTES
        && (len > 0 || preceding.is_empty())
        && last[len..GROUP_BYTES].iter().all(|&byte| byte == 0)
        && preceding.iter().all(|group| group[GROUP_BYTES] == CONTINUATION)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_engine_group_encoding() {
        assert_eq!(encode(b"12345678"), b"123456788");
        assert_eq!(encode(b"123456789"), b"1234567899\0\0\0\0\0\0\x001");
        assert_eq!(encode(b"a\0"), b"a\0\0\0\0\0\0\x002");
        assert!(is_encoded_key(&encode(b"")));
        assert!(!is_encoded_key(b"123456789"));
    }
}
