// Copyright 2026 The Sekas Authors.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdlib>
#include <cstring>

#include "rocksdb/c.h"
#include "rocksdb/db.h"

// These opaque C handles must match db/c.cc in the bundled RocksDB version.
struct rocksdb_t {
  ROCKSDB_NAMESPACE::DB* rep;
};
struct rocksdb_options_t {
  ROCKSDB_NAMESPACE::Options rep;
};
struct rocksdb_column_family_handle_t {
  ROCKSDB_NAMESPACE::ColumnFamilyHandle* rep;
  bool immortal;
};

inline bool SetRocksdbError(const ROCKSDB_NAMESPACE::Status& status,
                           char** error) {
  if (status.ok()) {
    return false;
  }
  *error = strdup(status.ToString().c_str());
  return true;
}
