# RocksDB bindings

The first Cargo build fetches the RocksDB and Snappy commits pinned in `build.rs` with Git.
CMake builds the native library in release mode. Cargo debug, release, and test builds
share the source checkouts and native build directory under `target/sekas-rocksdb` when
they use the same target and native features. CMake recompiles changed files.

To prohibit fetching missing source checkouts, use the existing cache with downloads disabled.

```sh
SEKAS_ROCKSDB_ALLOW_DOWNLOAD=0 cargo build --offline
```

When upgrading RocksDB, update the commit in `build.rs`. Compare the C handles in
`native/rocksdb_bridge.h` with the new RocksDB `db/c.cc`, then run the range split,
pinned SST version, and snapshot import tests.

The bindings are based on [rust-rocksdb](https://github.com/rust-rocksdb/rust-rocksdb)
and [rocksdb-sys](https://github.com/jsgf/rocksdb-sys).
