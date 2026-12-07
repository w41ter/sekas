// Copyright 2026 The Sekas Authors.
// SPDX-License-Identifier: Apache-2.0

#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

#include "db/db_impl/db_impl.h"
#include "rocksdb/c.h"
#include "table/merging_iterator.h"

using namespace ROCKSDB_NAMESPACE;

// These C API wrappers match the definitions in the pinned RocksDB db/c.cc.
struct rocksdb_t {
  DB* rep;
};
struct rocksdb_options_t {
  Options rep;
};
struct rocksdb_column_family_handle_t {
  ColumnFamilyHandle* rep;
  bool immortal;
};

struct ByteView {
  const char* data;
  size_t len;

  std::string String() const { return std::string(data, len); }
};

static ByteView View(const std::string& s) { return {s.data(), s.size()}; }

struct SstInfo {
  ByteView name;
  ByteView directory;
  ByteView smallest;
  ByteView largest;
  uint64_t size;
  uint64_t smallest_seqno;
  uint64_t largest_seqno;
  uint64_t epoch_number;
  int32_t level;
};

struct PinnedSstVersion {
  DBImpl* db;
  SuperVersion* sv;
  std::string comparator;
  std::vector<LiveFileMetaData> files;

  PinnedSstVersion(DBImpl* db, ColumnFamilyHandleImpl* cf)
      : db(db),
        sv(cf->cfd()->GetReferencedSuperVersion(db)),
        comparator(cf->GetComparator()->Name()) {}

  ~PinnedSstVersion() { db->CleanupSuperVersion(sv); }
};

static bool SetError(const Status& s, char** error) {
  if (s.ok()) {
    return false;
  }
  *error = strdup(s.ToString().c_str());
  return true;
}

extern "C" {
PinnedSstVersion* sekas_rocksdb_pin_sst_version(
    rocksdb_t* db, rocksdb_column_family_handle_t* cf, char** error) {
  auto* handle = static_cast<ColumnFamilyHandleImpl*>(cf->rep);
  if (db->rep->GetRootDB() != handle->db()) {
    SetError(Status::InvalidArgument("column family belongs to another DB"),
             error);
    return nullptr;
  }
  return new PinnedSstVersion(handle->db(), handle);
}

void sekas_rocksdb_release_sst_version(PinnedSstVersion* snapshot) {
  delete snapshot;
}

char* sekas_rocksdb_sst_version_get(PinnedSstVersion* snapshot, ByteView key,
                                   size_t* value_len, char** error) {
  PinnableSlice value;
  Status status;
  MergeContext merge_context;
  SequenceNumber tombstone_seq = 0;
  PinnedIteratorsManager pinned_iters;
  const LookupKey lookup(Slice(key.data, key.len), kMaxSequenceNumber);
  snapshot->sv->current->Get(ReadOptions(), lookup, &value, nullptr, nullptr,
                            &status, &merge_context, &tombstone_seq,
                            &pinned_iters);
  if (SetError(status, error)) {
    return nullptr;
  }
  *value_len = value.size();
  // malloc(0) need not return a usable pointer.
  char* result = static_cast<char*>(malloc(value.empty() ? 1 : value.size()));
  if (result == nullptr) {
    SetError(Status::MemoryLimit("copying SST metadata value"), error);
    return nullptr;
  }
  memcpy(result, value.data(), value.size());
  return result;
}

size_t sekas_rocksdb_sst_version_collect_files(PinnedSstVersion* snapshot,
                                             char** error) {
  ColumnFamilyMetaData metadata;
  {
    InstrumentedMutexLock lock(snapshot->db->mutex());
    snapshot->sv->current->GetColumnFamilyMetaData(&metadata);
  }
  if (metadata.blob_file_count != 0) {
    SetError(Status::NotSupported("CF snapshot includes blob files"), error);
    return 0;
  }
  snapshot->files.clear();
  snapshot->files.reserve(metadata.file_count);
  for (const auto& level : metadata.levels) {
    for (const auto& file : level.files) {
      LiveFileMetaData result;
      static_cast<SstFileMetaData&>(result) = file;
      result.level = level.level;
      snapshot->files.push_back(std::move(result));
    }
  }
  return snapshot->files.size();
}

ByteView sekas_rocksdb_sst_version_comparator(const PinnedSstVersion* snapshot) {
  return View(snapshot->comparator);
}

SstInfo sekas_rocksdb_sst_version_file(const PinnedSstVersion* snapshot,
                                     size_t index) {
  const auto& file = snapshot->files[index];
  return {View(file.relative_filename), View(file.directory),
          View(file.smallest), View(file.largest), file.size, file.smallest_seqno,
          file.largest_seqno, file.epoch_number, file.level};
}

rocksdb_column_family_handle_t* sekas_rocksdb_create_cf_with_import(
    rocksdb_t* db, const rocksdb_options_t* options, const char* name,
    ByteView directory, ByteView comparator, const SstInfo* files,
    size_t count, bool move_files, char** error) {
  ExportImportFilesMetaData metadata;
  metadata.db_comparator_name = comparator.String();
  metadata.files.reserve(count);
  const auto path = directory.String();
  for (size_t i = 0; i < count; ++i) {
    const auto& file = files[i];
    if (file.level < 0 || file.level >= options->rep.num_levels ||
        file.size == 0 || file.smallest_seqno > file.largest_seqno ||
        file.largest_seqno > kMaxSequenceNumber) {
      SetError(Status::InvalidArgument("invalid SST metadata"), error);
      return nullptr;
    }
    LiveFileMetaData result;
    result.db_path = path;
    result.name = file.name.String();
    result.size = file.size;
    result.level = file.level;
    result.smallest_seqno = file.smallest_seqno;
    result.largest_seqno = file.largest_seqno;
    result.epoch_number = file.epoch_number;
    result.smallest = file.smallest.String();
    result.largest = file.largest.String();
    ParsedInternalKey parsed;
    auto status = ParseInternalKey(result.smallest, &parsed, false);
    if (status.ok()) {
      status = ParseInternalKey(result.largest, &parsed, false);
    }
    if (SetError(status, error)) {
      return nullptr;
    }
    metadata.files.push_back(std::move(result));
  }
  ImportColumnFamilyOptions import_options;
  import_options.move_files = move_files;
  ColumnFamilyHandle* handle = nullptr;
  if (SetError(db->rep->CreateColumnFamilyWithImport(
                   options->rep, name, import_options, metadata, &handle),
               error)) {
    return nullptr;
  }
  return new rocksdb_column_family_handle_t{handle, false};
}
}
