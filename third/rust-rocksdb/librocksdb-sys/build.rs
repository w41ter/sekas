// Copyright 2026 The Sekas Authors.
// SPDX-License-Identifier: Apache-2.0

use std::collections::hash_map::DefaultHasher;
use std::env;
use std::fs::{self, File};
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};
use std::process::Command;

const ROCKSDB: &str = "410c5623195ecbe4699b9b5a5f622c7325cec6fe";
const SNAPPY: &str = "dc05e026488865bc69313a68bcc03ef2e4ea8e83";
const DOWNLOAD: &str = "SEKAS_ROCKSDB_ALLOW_DOWNLOAD";

fn main() {
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    let manifest = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").unwrap());
    let target = env::var("TARGET").unwrap();
    // OUT_DIR is <target-dir>/<profile>/build/<package-hash>/out.
    let cache = out.ancestors().nth(4).unwrap().join("sekas-rocksdb");
    fs::create_dir_all(&cache).unwrap();
    let lock = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(cache.join("lock"))
        .expect("open the RocksDB build lock");
    fs2::FileExt::lock_exclusive(&lock).expect("lock the RocksDB build cache");

    for var in [
        DOWNLOAD,
        "CARGO_NET_OFFLINE",
        "ROCKSDB_LIB_DIR",
        "ROCKSDB_INCLUDE_DIR",
    ] {
        println!("cargo:rerun-if-env-changed={var}");
    }
    assert!(
        env::var_os("ROCKSDB_LIB_DIR").is_none() && env::var_os("ROCKSDB_INCLUDE_DIR").is_none(),
        "Sekas RocksDB bridges require the pinned RocksDB library and headers"
    );
    println!("cargo:rerun-if-changed=native");

    let rocksdb = checkout(
        &cache,
        "rocksdb",
        "https://github.com/facebook/rocksdb.git",
        ROCKSDB,
    );
    let snappy = cfg!(feature = "snappy").then(|| {
        checkout(
            &cache,
            "snappy",
            "https://github.com/google/snappy.git",
            SNAPPY,
        )
    });
    let headers = [
        (
            cfg!(feature = "lz4"),
            "LZ4",
            "DEP_LZ4_INCLUDE",
            &["lz4.h", "lz4hc.h"][..],
        ),
        (
            cfg!(feature = "zstd"),
            "ZSTD",
            "DEP_ZSTD_INCLUDE",
            &["zstd.h", "zstd_errors.h", "zdict.h"],
        ),
        (
            cfg!(feature = "zlib"),
            "ZLIB",
            "DEP_Z_INCLUDE",
            &["zlib.h", "zconf.h"],
        ),
        (
            cfg!(feature = "bzip2"),
            "BZIP2",
            "DEP_BZIP2_INCLUDE",
            &["bzlib.h"],
        ),
    ];
    let jemalloc = cfg!(feature = "jemalloc")
        && !["android", "dragonfly", "musl", "darwin"]
            .iter()
            .any(|os| target.contains(os));
    let io_uring = cfg!(feature = "io-uring") && target.contains("linux");
    let mut key = DefaultHasher::new();
    (ROCKSDB, snappy.as_ref().map(|_| SNAPPY), &target).hash(&mut key);
    (
        jemalloc,
        io_uring,
        cfg!(feature = "rtti"),
        cfg!(feature = "mt_static"),
        cfg!(feature = "lto"),
    )
        .hash(&mut key);
    for (enabled, name, _, _) in headers {
        (enabled, name).hash(&mut key);
    }
    for var in [
        "CC",
        "CXX",
        "CFLAGS",
        "CXXFLAGS",
        "CARGO_CFG_TARGET_FEATURE",
        "CMAKE_GENERATOR",
        "CMAKE_TOOLCHAIN_FILE",
        "SDKROOT",
        "MACOSX_DEPLOYMENT_TARGET",
        "ROCKSDB_CXX_STD",
    ] {
        println!("cargo:rerun-if-env-changed={var}");
        env::var_os(var).hash(&mut key);
    }

    let native = cache.join(format!("native-{:016x}", key.finish()));
    let project = native.join("project");
    let include = native.join("include");
    fs::create_dir_all(&project).unwrap();
    fs::create_dir_all(&include).unwrap();
    for file in [
        "CMakeLists.txt",
        "column_family_snapshot.cc",
        "table_properties.cc",
        "rocksdb_bridge.h",
    ] {
        copy_if_changed(&manifest.join("native").join(file), &project.join(file));
    }

    // Cargo puts these headers in profile-specific directories. Keep CMake's
    // paths and timestamps stable when debug and release use the same headers.
    let mut defines = Vec::new();
    for (enabled, name, var, files) in headers {
        if enabled {
            copy_headers(var, files, &include);
            defines.push(name);
        }
    }
    if jemalloc {
        let root = PathBuf::from(env::var_os("DEP_JEMALLOC_ROOT").expect("jemalloc include root"));
        let header = Path::new("jemalloc/jemalloc.h");
        fs::create_dir_all(include.join("jemalloc")).unwrap();
        copy_if_changed(&root.join("include").join(header), &include.join(header));
        defines.extend(["ROCKSDB_JEMALLOC", "JEMALLOC_NO_DEMANGLE"]);
    }

    let msvc = target.ends_with("msvc");
    let lib_dir = native.join("build/lib");
    let mut cmake = cmake::Config::new(&project);
    cmake
        .out_dir(&native)
        .profile("Release")
        .build_target("rocksdb")
        .always_configure(!lib_dir.join(archive_name("rocksdb", msvc)).is_file())
        .static_crt(cfg!(feature = "mt_static"))
        .define("SEKAS_ROCKSDB_SOURCE", &rocksdb)
        .define(
            "SEKAS_SNAPPY_SOURCE",
            snappy.as_deref().unwrap_or_else(|| Path::new("")),
        )
        .define("SEKAS_CODEC_INCLUDE", &include)
        .define("SEKAS_CODEC_DEFINES", defines.join(";"))
        .define("USE_RTTI", on_off(cfg!(feature = "rtti")))
        .define("WITH_LIBURING", on_off(io_uring));
    if let Ok(standard) = env::var("ROCKSDB_CXX_STD") {
        let standard = standard
            .trim_start_matches("-std=")
            .trim_start_matches("c++");
        cmake.define("CMAKE_CXX_STANDARD", standard);
    }
    if cfg!(feature = "lto") {
        cmake.cxxflag("-flto");
    }
    cmake.build();

    for name in [Some("rocksdb"), snappy.as_ref().map(|_| "snappy")]
        .into_iter()
        .flatten()
    {
        let file = archive_name(name, msvc);
        // Take a snapshot for this Cargo build while holding the cache lock.
        fs::copy(lib_dir.join(&file), out.join(file)).expect("copy the cached native library");
        println!("cargo:rustc-link-lib=static={name}");
    }
    println!("cargo:rustc-link-search=native={}", out.display());
    if target.contains("windows") {
        println!("cargo:rustc-link-lib=rpcrt4");
        println!("cargo:rustc-link-lib=shlwapi");
    }
    if !msvc {
        let default =
            if target.contains("apple") || target.contains("freebsd") || target.contains("openbsd")
            {
                "c++"
            } else if target.contains("android") {
                "c++_shared"
            } else {
                "stdc++"
            };
        println!("cargo:rerun-if-env-changed=CXXSTDLIB");
        let stdlib = env::var("CXXSTDLIB").unwrap_or_else(|_| default.into());
        if !stdlib.is_empty() {
            println!("cargo:rustc-link-lib={stdlib}");
        }
    }
    if target.contains("riscv64gc") {
        println!("cargo:rustc-link-lib=atomic");
    }
    #[cfg(feature = "io-uring")]
    if io_uring {
        pkg_config::probe_library("liburing").expect("find the requested liburing library");
    }
    drop(lock);

    bindgen::Builder::default()
        .header(rocksdb.join("include/rocksdb/c.h").to_str().unwrap())
        .derive_debug(false)
        .blocklist_type("max_align_t")
        .ctypes_prefix("libc")
        .size_t_is_usize(true)
        .generate()
        .expect("generate RocksDB bindings")
        .write_to_file(out.join("bindings.rs"))
        .expect("write RocksDB bindings");
}

fn checkout(cache: &Path, name: &str, url: &str, commit: &str) -> PathBuf {
    let path = cache.join(format!("{name}-{commit}"));
    if !path.is_dir() {
        assert!(
            !matches!(env::var(DOWNLOAD).as_deref(), Ok("0"))
                && !matches!(env::var("CARGO_NET_OFFLINE").as_deref(), Ok("1" | "true")),
            "missing {name} source checkout {commit} and source downloads are disabled"
        );
        let staging = tempfile::tempdir_in(cache).unwrap();
        run_git(staging.path(), &["init", "--quiet"]);
        run_git(
            staging.path(),
            &["fetch", "--quiet", "--depth=1", url, commit],
        );
        run_git(staging.path(), &["checkout", "--quiet", "--detach", commit]);
        fs::rename(staging.path(), &path).expect("publish the upstream checkout");
    }
    let head = run_git(&path, &["rev-parse", "HEAD"]);
    assert_eq!(
        String::from_utf8_lossy(&head).trim(),
        commit,
        "wrong {name} cache revision"
    );
    path
}

fn run_git(directory: &Path, args: &[&str]) -> Vec<u8> {
    let output = Command::new("git")
        .args(args)
        .current_dir(directory)
        .output()
        .expect("run git");
    assert!(
        output.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

fn copy_headers(var: &str, files: &[&str], destination: &Path) {
    let paths = env::var(var).unwrap_or_else(|_| panic!("missing Cargo header metadata {var}"));
    for file in files {
        let source = paths
            .split([',', ';'])
            .map(|path| Path::new(path).join(file))
            .find(|path| path.is_file())
            .unwrap_or_else(|| panic!("header {file} not found in {var}={paths}"));
        copy_if_changed(&source, &destination.join(file));
    }
}

fn copy_if_changed(source: &Path, destination: &Path) {
    let contents =
        fs::read(source).unwrap_or_else(|error| panic!("read {}: {error}", source.display()));
    if fs::read(destination).ok().as_deref() != Some(&contents) {
        fs::write(destination, contents)
            .unwrap_or_else(|error| panic!("write {}: {error}", destination.display()));
    }
}

fn archive_name(name: &str, msvc: bool) -> String {
    if msvc {
        format!("{name}.lib")
    } else {
        format!("lib{name}.a")
    }
}

fn on_off(value: bool) -> &'static str {
    if value {
        "ON"
    } else {
        "OFF"
    }
}
