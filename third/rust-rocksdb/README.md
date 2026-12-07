Rust wrapper from w41ter/rust-rocksdb at d5a418d8614642073169349678bf2ac71ecde393.
Cargo still builds the pinned native RocksDB through that revision's
librocksdb-sys. The local wrapper adds native SST version capture and CF import.
The C++ bridge in `native/` uses the same revision's internal headers and must
be reviewed when updating the pin.
