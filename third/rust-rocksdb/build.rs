use std::env;
use std::path::PathBuf;

fn main() {
    let snapshot_source = "native/column_family_snapshot.cc";
    let rocksdb =
        PathBuf::from(env::var_os("DEP_ROCKSDB_CARGO_MANIFEST_DIR").unwrap()).join("rocksdb");
    let mut build = cc::Build::new();
    build
        .cpp(true)
        .std("c++17")
        .include(rocksdb.join("include"))
        .include(&rocksdb)
        .define("NDEBUG", "1")
        .define("ROCKSDB_SUPPORT_THREAD_LOCAL", None)
        .warnings(false)
        .file(snapshot_source);
    let os = env::var("CARGO_CFG_TARGET_OS").unwrap();
    match os.as_str() {
        "macos" => {
            build.define("OS_MACOSX", None);
        }
        "linux" => {
            build
                .define("OS_LINUX", None)
                .define("ROCKSDB_FALLOCATE_PRESENT", None)
                .define("ROCKSDB_RANGESYNC_PRESENT", None)
                .define("ROCKSDB_PTHREAD_ADAPTIVE_MUTEX", None);
        }
        "freebsd" => {
            build.define("OS_FREEBSD", None);
        }
        "windows" => {
            for flag in [
                "DWIN32",
                "OS_WIN",
                "_MBCS",
                "WIN64",
                "NOMINMAX",
                "ROCKSDB_WINDOWS_UTF8_FILENAMES",
            ] {
                build.define(flag, None);
            }
        }
        os => panic!("unsupported RocksDB snapshot platform: {}", os),
    }
    if os != "windows" {
        build
            .define("ROCKSDB_PLATFORM_POSIX", None)
            .define("ROCKSDB_LIB_IO_POSIX", None);
    }
    if env::var("CARGO_CFG_TARGET_POINTER_WIDTH").unwrap() != "64" {
        build
            .define("_FILE_OFFSET_BITS", "64")
            .define("_LARGEFILE64_SOURCE", "1");
    }
    if cfg!(feature = "rtti") {
        build.define("USE_RTTI", "1");
    }
    build.compile("sekas_rocksdb_snapshot");
    println!("cargo:rerun-if-changed={}", snapshot_source);
}
