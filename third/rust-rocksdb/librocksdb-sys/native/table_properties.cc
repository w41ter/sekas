// Copyright 2026 The Sekas Authors.
// SPDX-License-Identifier: Apache-2.0

#include <memory>
#include <string>
#include <vector>

#include "rocksdb/table_properties.h"
#include "rocksdb_bridge.h"

using namespace ROCKSDB_NAMESPACE;

namespace {

// These values are the inputs accepted by Rust's EntryType::from_raw.
static_assert(kEntryPut == 0 && kEntryDelete == 1 && kEntrySingleDelete == 2 &&
              kEntryMerge == 3 && kEntryRangeDeletion == 4 &&
              kEntryBlobIndex == 5 && kEntryDeleteWithTimestamp == 6 &&
              kEntryWideColumnEntity == 7 && kEntryTimedPut == 8 &&
              kEntryOther == 9);

using DropState = void (*)(void*);
using Name = const char* (*)(const void*);
using Property = void (*)(void*, const char*, size_t, const char*, size_t);
using CollectProperties = void (*)(void*, void*, Property);

void AddProperty(void* state, const char* key, size_t key_len,
                 const char* value, size_t value_len) {
  auto* properties = static_cast<UserCollectedProperties*>(state);
  properties->insert_or_assign(std::string(key, key_len),
                               std::string(value, value_len));
}

void ReadProperties(const UserCollectedProperties& properties, void* state,
                    Property read) {
  for (const auto& [key, value] : properties) {
    read(state, key.data(), key.size(), value.data(), value.size());
  }
}

struct CollectorCallbacks {
  DropState drop;
  Name name;
  void (*add_user_key)(void*, const char*, size_t, const char*, size_t, int,
                       uint64_t, uint64_t);
  void (*block_add)(void*, uint64_t, uint64_t, uint64_t);
  CollectProperties finish;
  CollectProperties readable_properties;
};

class Collector final : public TablePropertiesCollector {
 public:
  Collector(void* state, CollectorCallbacks callbacks)
      : state_(state), callbacks_(callbacks) {}
  ~Collector() override { callbacks_.drop(state_); }

  const char* Name() const override { return callbacks_.name(state_); }

  Status AddUserKey(const Slice& key, const Slice& value, EntryType type,
                    SequenceNumber seq, uint64_t file_size) override {
    callbacks_.add_user_key(state_, key.data(), key.size(), value.data(),
                            value.size(), type, seq, file_size);
    return Status::OK();
  }

  void BlockAdd(uint64_t uncompressed, uint64_t fast, uint64_t slow) override {
    callbacks_.block_add(state_, uncompressed, fast, slow);
  }

  Status Finish(UserCollectedProperties* properties) override {
    callbacks_.finish(state_, properties, AddProperty);
    return Status::OK();
  }

  UserCollectedProperties GetReadableProperties() const override {
    UserCollectedProperties properties;
    callbacks_.readable_properties(state_, &properties, AddProperty);
    return properties;
  }

 private:
  void* state_;
  CollectorCallbacks callbacks_;
};

struct FactoryCallbacks {
  DropState drop;
  Name name;
  TablePropertiesCollector* (*create)(void*, int);
};

class CollectorFactory final : public TablePropertiesCollectorFactory {
 public:
  CollectorFactory(void* state, FactoryCallbacks callbacks)
      : state_(state), callbacks_(callbacks) {}
  ~CollectorFactory() override { callbacks_.drop(state_); }

  const char* Name() const override { return callbacks_.name(state_); }

  TablePropertiesCollector* CreateTablePropertiesCollector(
      Context context) override {
    return callbacks_.create(state_, context.level_at_creation);
  }

 private:
  void* state_;
  FactoryCallbacks callbacks_;
};

struct PropertiesCollection {
  TablePropertiesCollection tables;
  TablePropertiesCollection::const_iterator next;
};

struct Properties {
  std::string name;
  std::shared_ptr<const TableProperties> table;
};

}  // namespace

extern "C" {

void sekas_rocksdb_add_table_properties_collector_factory(
    rocksdb_options_t* options, void* state, FactoryCallbacks callbacks) {
  options->rep.table_properties_collector_factories.push_back(
      std::make_shared<CollectorFactory>(state, callbacks));
}

TablePropertiesCollector* sekas_rocksdb_table_properties_collector_create(
    void* state, CollectorCallbacks callbacks) {
  return new Collector(state, callbacks);
}

PropertiesCollection* sekas_rocksdb_get_properties_of_all_tables(
    rocksdb_t* db, rocksdb_column_family_handle_t* cf, char** error) {
  auto result = std::make_unique<PropertiesCollection>();
  auto* column_family = cf ? cf->rep : db->rep->DefaultColumnFamily();
  if (SetRocksdbError(
          db->rep->GetPropertiesOfAllTables(column_family, &result->tables),
          error)) {
    return nullptr;
  }
  result->next = result->tables.cbegin();
  return result.release();
}

PropertiesCollection* sekas_rocksdb_get_properties_of_tables_in_range(
    rocksdb_t* db, rocksdb_column_family_handle_t* cf, size_t count,
    const char* const* starts, const size_t* start_lengths,
    const char* const* limits, const size_t* limit_lengths, char** error) {
  std::vector<Range> ranges;
  ranges.reserve(count);
  for (size_t i = 0; i < count; ++i) {
    ranges.emplace_back(Slice(starts[i], start_lengths[i]),
                        Slice(limits[i], limit_lengths[i]));
  }

  auto result = std::make_unique<PropertiesCollection>();
  auto* column_family = cf ? cf->rep : db->rep->DefaultColumnFamily();
  if (SetRocksdbError(db->rep->GetPropertiesOfTablesInRange(
                         column_family, ranges.data(), ranges.size(),
                         &result->tables), error)) {
    return nullptr;
  }
  result->next = result->tables.cbegin();
  return result.release();
}

void sekas_rocksdb_table_properties_collection_destroy(
    PropertiesCollection* collection) {
  delete collection;
}

Properties* sekas_rocksdb_table_properties_collection_next(
    PropertiesCollection* collection) {
  if (collection->next == collection->tables.cend()) {
    return nullptr;
  }
  const auto& [name, table] = *collection->next++;
  return new Properties{name, table};
}

void sekas_rocksdb_table_properties_destroy(Properties* properties) {
  delete properties;
}

const char* sekas_rocksdb_table_properties_name(const Properties* properties) {
  return properties->name.c_str();
}

void sekas_rocksdb_table_properties_user_collected(const Properties* properties,
                                                 void* state, Property read) {
  ReadProperties(properties->table->user_collected_properties, state, read);
}

void sekas_rocksdb_table_properties_readable(const Properties* properties,
                                           void* state, Property read) {
  ReadProperties(properties->table->readable_properties, state, read);
}

}  // extern "C"
