// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::ffi;
use std::{
    collections::BTreeMap,
    ffi::{c_char, c_int, c_void, CStr, CString},
    ptr::addr_of_mut,
    slice,
    sync::Mutex,
};

pub trait TablePropertiesCollectorFactory {
    type Collector: TablePropertiesCollector;

    fn create(&mut self, ctx: TablePropertiesCollectorFactoryContext) -> Self::Collector;

    fn name(&self) -> &CStr;
}

struct FactoryState<F> {
    factory: Mutex<F>,
    name: CString,
}

unsafe extern "C" fn drop_state<T>(state: *mut c_void) {
    drop(Box::from_raw(state.cast::<T>()));
}

unsafe extern "C" fn factory_name_callback<F>(state: *const c_void) -> *const c_char {
    (*state.cast::<FactoryState<F>>()).name.as_ptr()
}

unsafe extern "C" fn create_collector<F>(
    state: *mut c_void,
    level_at_creation: c_int,
) -> *mut RawCollector
where
    F: TablePropertiesCollectorFactory,
{
    let state = &*state.cast::<FactoryState<F>>();
    // RocksDB can build multiple SSTs concurrently using the same factory.
    let collector = state
        .factory
        .lock()
        .unwrap()
        .create(TablePropertiesCollectorFactoryContext { level_at_creation });
    sekas_rocksdb_table_properties_collector_create(
        Box::into_raw(Box::new(collector)).cast(),
        CollectorCallbacks {
            drop: drop_state::<F::Collector>,
            name: collector_name_callback::<F::Collector>,
            add_user_key: collector_add_user_key_callback::<F::Collector>,
            block_add: collector_block_add_callback::<F::Collector>,
            finish: collector_finish_properties_callback::<F::Collector>,
            readable_properties: collector_get_readable_properties_callback::<F::Collector>,
        },
    )
}

pub(crate) unsafe fn add_collector_factory<F>(
    options: *mut ffi::rocksdb_options_t,
    factory: F,
)
where
    F: TablePropertiesCollectorFactory + Send + 'static,
    F::Collector: Send + 'static,
{
    let state = Box::new(FactoryState {
        name: factory.name().to_owned(),
        factory: Mutex::new(factory),
    });
    sekas_rocksdb_add_table_properties_collector_factory(
        options,
        Box::into_raw(state).cast(),
        FactoryCallbacks {
            drop: drop_state::<FactoryState<F>>,
            name: factory_name_callback::<F>,
            create: create_collector::<F>,
        },
    );
}

pub struct TablePropertiesCollectorFactoryContext {
    /// The level at creating the SST file (i.e, table), of which the properties are being collected.
    pub level_at_creation: i32,
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum EntryType {
    Put,
    Delete,
    SingleDelete,
    Merge,
    RangeDeletion,
    BlockIndex,
    DeleteWithTimestamp,
    WideColumnEntity,
    TimedPut,
    Other,
}

impl EntryType {
    fn from_raw(value: c_int) -> Self {
        match value {
            0 => Self::Put,
            1 => Self::Delete,
            2 => Self::SingleDelete,
            3 => Self::Merge,
            4 => Self::RangeDeletion,
            5 => Self::BlockIndex,
            6 => Self::DeleteWithTimestamp,
            7 => Self::WideColumnEntity,
            8 => Self::TimedPut,
            _ => Self::Other,
        }
    }
}

pub trait TablePropertiesCollector {
    fn name(&self) -> &CStr;

    fn add_user_key(
        &mut self,
        key: &[u8],
        value: &[u8],
        entry_type: EntryType,
        seq: u64,
        file_size: u64,
    );

    fn block_add(
        &mut self,
        block_uncomp_bytes: u64,
        block_compressed_bytes_fast: u64,
        block_compressed_bytes_slow: u64,
    ) {
        let _ = (
            block_uncomp_bytes,
            block_compressed_bytes_fast,
            block_compressed_bytes_slow,
        );
    }

    fn finish_properties(&mut self) -> BTreeMap<Box<[u8]>, Box<[u8]>>;

    fn get_readable_properties(&mut self) -> BTreeMap<Box<[u8]>, Box<[u8]>> {
        BTreeMap::default()
    }
}

unsafe extern "C" fn collector_name_callback<C>(raw_self: *const c_void) -> *const c_char
where
    C: TablePropertiesCollector,
{
    let self_ = &*raw_self.cast::<C>();
    self_.name().as_ptr()
}

unsafe extern "C" fn collector_add_user_key_callback<C>(
    raw_self: *mut c_void,
    raw_key: *const c_char,
    key_len: usize,
    raw_value: *const c_char,
    value_len: usize,
    entry_type: c_int,
    seq: u64,
    file_size: u64,
) where
    C: TablePropertiesCollector,
{
    let self_ = &mut *(raw_self as *mut C);
    let key = if key_len == 0 {
        &[]
    } else {
        slice::from_raw_parts(raw_key.cast(), key_len)
    };
    let value = if value_len == 0 {
        &[]
    } else {
        slice::from_raw_parts(raw_value.cast(), value_len)
    };
    let entry_type = EntryType::from_raw(entry_type);
    self_.add_user_key(key, value, entry_type, seq, file_size);
}

unsafe extern "C" fn collector_block_add_callback<C>(
    raw_self: *mut c_void,
    block_uncomp_bytes: u64,
    block_compressed_bytes_fast: u64,
    block_compressed_bytes_slow: u64,
) where
    C: TablePropertiesCollector,
{
    let self_ = &mut *(raw_self as *mut C);
    self_.block_add(
        block_uncomp_bytes,
        block_compressed_bytes_fast,
        block_compressed_bytes_slow,
    );
}

unsafe extern "C" fn collector_finish_properties_callback<C>(
    raw_self: *mut c_void,
    properties: *mut c_void,
    add_property: Property,
) where
    C: TablePropertiesCollector,
{
    let self_ = &mut *raw_self.cast::<C>();
    for (key, value) in self_.finish_properties() {
        add_property(properties, key.as_ptr().cast(), key.len(), value.as_ptr().cast(), value.len());
    }
}

unsafe extern "C" fn collector_get_readable_properties_callback<C>(
    raw_self: *mut c_void,
    properties: *mut c_void,
    add_property: Property,
) where
    C: TablePropertiesCollector,
{
    let self_ = &mut *raw_self.cast::<C>();
    for (key, value) in self_.get_readable_properties() {
        add_property(properties, key.as_ptr().cast(), key.len(), value.as_ptr().cast(), value.len());
    }
}

pub struct TablePropertiesCollection {
    pub tables: Vec<TableProperties>,
}

impl TablePropertiesCollection {
    pub(crate) unsafe fn from_raw(
        collection: *mut RawPropertiesCollection,
    ) -> Self {
        let mut tables = vec![];
        loop {
            let properties = sekas_rocksdb_table_properties_collection_next(collection);
            if properties.is_null() {
                break;
            }
            tables.push(TableProperties::from_raw(properties));
        }
        sekas_rocksdb_table_properties_collection_destroy(collection);
        TablePropertiesCollection { tables }
    }
}

pub struct TableProperties {
    inner: *mut RawProperties,
}

impl TableProperties {
    unsafe fn from_raw(inner: *mut RawProperties) -> Self {
        TableProperties { inner }
    }

    pub fn name(&self) -> &CStr {
        unsafe {
            let name = sekas_rocksdb_table_properties_name(self.inner);
            CStr::from_ptr(name)
        }
    }

    pub fn user_collected_properties(&self) -> BTreeMap<Box<[u8]>, Box<[u8]>> {
        unsafe {
            let mut map = BTreeMap::new();
            sekas_rocksdb_table_properties_user_collected(
                self.inner,
                addr_of_mut!(map) as _,
                table_property_reader,
            );
            map
        }
    }

    pub fn readable_properties(&self) -> BTreeMap<Box<[u8]>, Box<[u8]>> {
        unsafe {
            let mut map = BTreeMap::new();
            sekas_rocksdb_table_properties_readable(
                self.inner,
                addr_of_mut!(map) as _,
                table_property_reader,
            );
            map
        }
    }
}

impl Drop for TableProperties {
    fn drop(&mut self) {
        unsafe { sekas_rocksdb_table_properties_destroy(self.inner) }
    }
}

unsafe extern "C" fn table_property_reader(
    state: *mut c_void,
    key_data: *const c_char,
    key_len: usize,
    value_data: *const c_char,
    value_len: usize,
) {
    let map = &mut *(state as *mut BTreeMap<Box<[u8]>, Box<[u8]>>);
    let key = slice::from_raw_parts(key_data as *const u8, key_len);
    let value = slice::from_raw_parts(value_data as *const u8, value_len);

    map.insert(key.to_vec().into(), value.to_vec().into());
}

type Property = unsafe extern "C" fn(*mut c_void, *const c_char, usize, *const c_char, usize);

#[repr(C)]
struct CollectorCallbacks {
    drop: unsafe extern "C" fn(*mut c_void),
    name: unsafe extern "C" fn(*const c_void) -> *const c_char,
    add_user_key: unsafe extern "C" fn(
        *mut c_void,
        *const c_char,
        usize,
        *const c_char,
        usize,
        c_int,
        u64,
        u64,
    ),
    block_add: unsafe extern "C" fn(*mut c_void, u64, u64, u64),
    finish: unsafe extern "C" fn(*mut c_void, *mut c_void, Property),
    readable_properties: unsafe extern "C" fn(*mut c_void, *mut c_void, Property),
}

#[repr(C)]
struct FactoryCallbacks {
    drop: unsafe extern "C" fn(*mut c_void),
    name: unsafe extern "C" fn(*const c_void) -> *const c_char,
    create: unsafe extern "C" fn(*mut c_void, c_int) -> *mut RawCollector,
}

#[repr(C)]
struct RawCollector {
    _opaque: [u8; 0],
}

#[repr(C)]
pub(crate) struct RawPropertiesCollection {
    _opaque: [u8; 0],
}

#[repr(C)]
struct RawProperties {
    _opaque: [u8; 0],
}

extern "C" {
    fn sekas_rocksdb_add_table_properties_collector_factory(
        options: *mut ffi::rocksdb_options_t,
        state: *mut c_void,
        callbacks: FactoryCallbacks,
    );
    fn sekas_rocksdb_table_properties_collector_create(
        state: *mut c_void,
        callbacks: CollectorCallbacks,
    ) -> *mut RawCollector;
    pub(crate) fn sekas_rocksdb_get_properties_of_all_tables(
        db: *mut ffi::rocksdb_t,
        cf: *mut ffi::rocksdb_column_family_handle_t,
        error: *mut *mut c_char,
    ) -> *mut RawPropertiesCollection;
    pub(crate) fn sekas_rocksdb_get_properties_of_tables_in_range(
        db: *mut ffi::rocksdb_t,
        cf: *mut ffi::rocksdb_column_family_handle_t,
        count: usize,
        starts: *const *const c_char,
        start_lengths: *const usize,
        limits: *const *const c_char,
        limit_lengths: *const usize,
        error: *mut *mut c_char,
    ) -> *mut RawPropertiesCollection;
    fn sekas_rocksdb_table_properties_collection_next(
        collection: *mut RawPropertiesCollection,
    ) -> *mut RawProperties;
    fn sekas_rocksdb_table_properties_collection_destroy(collection: *mut RawPropertiesCollection);
    fn sekas_rocksdb_table_properties_destroy(properties: *mut RawProperties);
    fn sekas_rocksdb_table_properties_name(properties: *const RawProperties) -> *const c_char;
    fn sekas_rocksdb_table_properties_user_collected(
        properties: *const RawProperties,
        state: *mut c_void,
        read: Property,
    );
    fn sekas_rocksdb_table_properties_readable(
        properties: *const RawProperties,
        state: *mut c_void,
        read: Property,
    );
}
