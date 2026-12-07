The Rust wrapper is based on w41ter/rust-rocksdb at d5a418d8614642073169349678bf2ac71ecde393.
Its local [`librocksdb-sys`](librocksdb-sys/README.md) builds RocksDB and
Snappy from pinned upstream commits.

The local sys build compiles the bridges in `librocksdb-sys/native/` into the
same archive as RocksDB. On Linux the upstream CMake checks enable fallocate,
range sync, and adaptive mutexes when the system provides them.
