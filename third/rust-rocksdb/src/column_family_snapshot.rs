// Copyright 2026 The Sekas Authors.
// SPDX-License-Identifier: Apache-2.0

//! Native export and import of the SSTs in a single column family.

use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::ptr::NonNull;

use libc::{c_char, c_void};

use crate::column_family::UnboundColumnFamily;
use crate::db::DBInner;
use crate::{ffi, AsColumnFamilyRef, DBWithThreadMode, Error, MultiThreaded, Options, DB};

/// On-disk key and sequence bounds needed to import an existing SST.
pub struct SstFile {
    pub name: String,
    pub directory: PathBuf,
    pub smallest: Vec<u8>,
    pub largest: Vec<u8>,
    pub size: u64,
    pub smallest_seqno: u64,
    pub largest_seqno: u64,
    pub epoch_number: u64,
    pub level: i32,
}

/// Pins one CF's on-disk version and keeps its SSTs alive, including across
/// subsequent flushes and compactions.
pub struct PinnedSstVersion<'a> {
    raw: NonNull<c_void>,
    _handles: PhantomData<&'a ()>,
}

impl DB {
    /// Capture the CF's currently installed on-disk version.
    pub fn pin_sst_version<'a>(
        &'a self,
        cf: &'a impl AsColumnFamilyRef,
    ) -> Result<PinnedSstVersion<'a>, Error> {
        let raw =
            unsafe { ffi_try!(sekas_rocksdb_pin_sst_version(self.inner.inner(), cf.inner())) };
        Ok(PinnedSstVersion {
            raw: NonNull::new(raw).expect("RocksDB allocated a pinned version"),
            _handles: PhantomData,
        })
    }
}

impl DBWithThreadMode<MultiThreaded> {
    /// Create a CF from native SSTs. In move mode, RocksDB attempts to link
    /// the files and removes the supplied directory entries on success.
    pub fn create_cf_with_import(
        &self,
        name: &str,
        options: &Options,
        directory: &Path,
        comparator: &str,
        files: &[SstFile],
        move_files: bool,
    ) -> Result<(), Error> {
        let c_name = crate::ffi_util::to_cpath(name)?;
        let directory = crate::ffi_util::to_cpath(directory)?;
        if files
            .iter()
            .any(|file| file.name.is_empty() || file.name.contains('/') || file.name.contains('\0'))
        {
            return Err(Error::new("invalid SST filename".to_owned()));
        }
        let file_views: Vec<_> = files.iter().map(SstFile::view).collect();
        let inner = unsafe {
            ffi_try!(sekas_rocksdb_create_cf_with_import(
                self.inner.inner(),
                options.inner,
                c_name.as_ptr(),
                ByteView::new(directory.to_bytes()),
                ByteView::new(comparator.as_bytes()),
                file_views.as_ptr(),
                file_views.len(),
                move_files,
            ))
        };
        self.cfs
            .cfs
            .write()
            .unwrap()
            .insert(name.to_owned(), std::sync::Arc::new(UnboundColumnFamily { inner }));
        Ok(())
    }
}

impl PinnedSstVersion<'_> {
    /// Read from the pinned SSTs, excluding both mutable and immutable
    /// memtables.
    pub fn get(&self, key: &[u8]) -> Result<Vec<u8>, Error> {
        let mut len = 0;
        unsafe {
            let value = ffi_try!(sekas_rocksdb_sst_version_get(
                self.raw.as_ptr(),
                ByteView::new(key),
                &mut len,
            ));
            let bytes = std::slice::from_raw_parts(value.cast::<u8>(), len).to_vec();
            ffi::rocksdb_free(value.cast());
            Ok(bytes)
        }
    }

    /// Return the comparator used by this column family.
    pub fn comparator(&self) -> String {
        let name = unsafe { sekas_rocksdb_sst_version_comparator(self.raw.as_ptr()).as_bytes() };
        String::from_utf8_lossy(name).into_owned()
    }

    /// Obtain the files and their import metadata from the pinned version.
    pub fn files(&mut self) -> Result<Vec<SstFile>, Error> {
        unsafe {
            let count = ffi_try!(sekas_rocksdb_sst_version_collect_files(self.raw.as_ptr()));
            (0..count)
                .map(|index| {
                    let file = sekas_rocksdb_sst_version_file(self.raw.as_ptr(), index);
                    Ok(SstFile {
                        name: std::str::from_utf8(file.name.as_bytes())
                            .map_err(|err| Error::new(err.to_string()))?
                            .to_owned(),
                        directory: std::str::from_utf8(file.directory.as_bytes())
                            .map_err(|err| Error::new(err.to_string()))?
                            .into(),
                        smallest: file.smallest.as_bytes().to_vec(),
                        largest: file.largest.as_bytes().to_vec(),
                        size: file.size,
                        smallest_seqno: file.smallest_seqno,
                        largest_seqno: file.largest_seqno,
                        epoch_number: file.epoch_number,
                        level: file.level,
                    })
                })
                .collect()
        }
    }
}

impl Drop for PinnedSstVersion<'_> {
    fn drop(&mut self) {
        unsafe { sekas_rocksdb_release_sst_version(self.raw.as_ptr()) }
    }
}

#[repr(C)]
#[derive(Clone, Copy)]
struct ByteView<'a> {
    data: *const u8,
    len: usize,
    _lifetime: PhantomData<&'a [u8]>,
}

impl<'a> ByteView<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data: data.as_ptr(), len: data.len(), _lifetime: PhantomData }
    }

    unsafe fn as_bytes(self) -> &'a [u8] {
        std::slice::from_raw_parts(self.data, self.len)
    }
}

#[repr(C)]
struct SstInfo<'a> {
    name: ByteView<'a>,
    directory: ByteView<'a>,
    smallest: ByteView<'a>,
    largest: ByteView<'a>,
    size: u64,
    smallest_seqno: u64,
    largest_seqno: u64,
    epoch_number: u64,
    level: i32,
}

impl SstFile {
    fn view(&self) -> SstInfo<'_> {
        SstInfo {
            name: ByteView::new(self.name.as_bytes()),
            directory: ByteView::new(&[]),
            smallest: ByteView::new(&self.smallest),
            largest: ByteView::new(&self.largest),
            size: self.size,
            smallest_seqno: self.smallest_seqno,
            largest_seqno: self.largest_seqno,
            epoch_number: self.epoch_number,
            level: self.level,
        }
    }
}

extern "C" {
    fn sekas_rocksdb_pin_sst_version(
        db: *mut ffi::rocksdb_t,
        cf: *mut ffi::rocksdb_column_family_handle_t,
        error: *mut *mut c_char,
    ) -> *mut c_void;
    fn sekas_rocksdb_release_sst_version(snapshot: *mut c_void);
    fn sekas_rocksdb_sst_version_get(
        snapshot: *mut c_void,
        key: ByteView<'_>,
        value_len: *mut usize,
        error: *mut *mut c_char,
    ) -> *mut c_char;
    fn sekas_rocksdb_sst_version_collect_files(
        snapshot: *mut c_void,
        error: *mut *mut c_char,
    ) -> usize;
    fn sekas_rocksdb_sst_version_comparator(snapshot: *mut c_void) -> ByteView<'static>;
    fn sekas_rocksdb_sst_version_file(snapshot: *mut c_void, index: usize) -> SstInfo<'static>;
    fn sekas_rocksdb_create_cf_with_import(
        db: *mut ffi::rocksdb_t,
        options: *const ffi::rocksdb_options_t,
        name: *const c_char,
        directory: ByteView<'_>,
        comparator: ByteView<'_>,
        files: *const SstInfo<'_>,
        count: usize,
        move_files: bool,
        error: *mut *mut c_char,
    ) -> *mut ffi::rocksdb_column_family_handle_t;
}
