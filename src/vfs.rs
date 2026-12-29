//! Single-file hybrid VFS for wasm.
//!
//! - Writes to the main database file, and its truncations, are forwarded to a
//!   user-provided writer.
//! - Writes to sidecar files (`-wal`, `-shm`, `-journal`) stay in memory.
//! - This VFS intentionally does not validate filename intent.
//! - A full copy of the main database also stays in memory, because SQLite reads
//!   it back and the writer cannot be read. So, the memory use grows with the size
//!   of the database, even if the writer stores it in a file (e.g. on OPFS). If the
//!   memory runs out, the write fails with `SQLITE_NOMEM`.
//! - `Gpkg::open_with_writer()` and `HybridVfsBuilder::open_gpkg()` drop the writer
//!   and the copy when the database is closed. A VFS that you register yourself
//!   keeps both, so that the same filename can be opened again, until
//!   `HybridVfsHandle::replace_writer()` replaces them.

use crate::{Gpkg, GpkgError, Result as CrateResult};
use sqlite_wasm_rs::WasmOsCallback;
use sqlite_wasm_rs::vfs::{
    AccessMode, LockLevel, MemChunksFile, OpenOptions, OpenRequest, OpenedFile, RegisterVfsError,
    SQLiteIoMethods, SQLiteVfs, SyncOptions, VfsError, VfsErrorCode, VfsFile, VfsResult, VfsStore,
    ffi::sqlite3_vfs, register_vfs,
};
use std::cell::RefCell;
use std::collections::HashMap;
use std::io::{Cursor, Seek, SeekFrom, Write};
use std::path::Path;
use std::rc::Rc;

/// A writer whose length can be changed. The hybrid VFS needs this in addition to
/// `Write + Seek`.
///
/// SQLite shrinks the database file when it rolls back a transaction that had
/// grown the file, and when `VACUUM` or `auto_vacuum` frees pages. The output has
/// to follow this. Otherwise, it would keep the old pages past the end of the
/// database.
///
/// For a wrapper around an OPFS `FileSystemSyncAccessHandle`, implement this with
/// the `truncate()` method of the handle.
///
/// This is not implemented for `BufWriter` on purpose. It keeps the data of a
/// failed write (e.g. when the storage is full) and tries to write it again on
/// every seek, so SQLite could not roll back the failed change, and the database
/// would become unusable. A writer that buffers by itself must not do this either.
pub trait SetLen: Write + Seek {
    /// Change the length of the output to `len` bytes. Everything written before
    /// this call must be in the output, cut off at `len`.
    ///
    /// The VFS calls this with 0 when it creates the database file, and after that
    /// only to shrink the output. It seeks before the next write, so the position
    /// of the cursor after this call does not matter.
    fn set_len(&mut self, len: u64) -> std::io::Result<()>;
}

impl SetLen for Cursor<Vec<u8>> {
    fn set_len(&mut self, len: u64) -> std::io::Result<()> {
        let len = usize::try_from(len)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;
        self.get_mut().resize(len, 0);
        Ok(())
    }
}

type SharedWriter = Rc<RefCell<WriterState>>;
/// File data shared by every open handle of the same name. It becomes `None`
/// when `HybridState::clear_files()` drops the file.
type SharedFile = Rc<RefCell<Option<Box<dyn FileData>>>>;
type SharedFiles = Rc<RefCell<HashMap<String, SharedFile>>>;

struct WriterState {
    /// `None` after the writer was released (see `HybridState::take_writer()`).
    writer: Option<Box<dyn SetLen>>,
    /// Last known cursor position. `None` means unknown — initial state,
    /// after a writer replacement or a truncation, or after a failed seek/write
    /// that may have left the cursor at an indeterminate offset.
    pos: Option<u64>,
}

impl WriterState {
    fn new(writer: Box<dyn SetLen>) -> Self {
        Self {
            writer: Some(writer),
            pos: None,
        }
    }

    fn writer(&mut self) -> std::io::Result<&mut dyn SetLen> {
        match self.writer.as_deref_mut() {
            Some(writer) => Ok(writer),
            None => Err(std::io::Error::other("the writer was already released")),
        }
    }

    /// Write `buf` at `offset`, skipping the seek when the cursor is already
    /// there. SQLite emits long runs of contiguous page writes, and a `seek` before
    /// each of them can be costly, e.g. because it calls into JS.
    fn write_at(&mut self, buf: &[u8], offset: u64) -> std::io::Result<()> {
        if self.pos != Some(offset) {
            self.pos = None;
            self.writer()?.seek(SeekFrom::Start(offset))?;
            self.pos = Some(offset);
        }
        match self.writer()?.write_all(buf) {
            Ok(()) => {
                self.pos = Some(offset + buf.len() as u64);
                Ok(())
            }
            Err(e) => {
                self.pos = None;
                Err(e)
            }
        }
    }

    fn truncate(&mut self, len: u64) -> std::io::Result<()> {
        self.pos = None;
        self.writer()?.set_len(len)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.writer()?.flush()
    }
}

thread_local! {
    static DEFAULT_HYBRID_VFS: RefCell<Option<HybridVfsHandle>> = const { RefCell::new(None) };
}

/// Builder that holds the writer used for main database file writes.
///
/// The writer does not reduce the memory use: the VFS also keeps a full copy of
/// the database in memory. See the [module documentation](self).
pub struct HybridVfsBuilder {
    writer: Box<dyn SetLen>,
    /// Drop the writer when the last database file is closed.
    release_on_close: bool,
}

#[derive(Clone)]
pub struct HybridVfsHandle {
    vfs_name: String,
    state: HybridState,
}

impl HybridVfsBuilder {
    /// Create a single-file hybrid VFS builder.
    ///
    /// What the writer already contains is discarded when a database is created, i.e.
    /// on opening a filename for the first time.
    pub fn new<W: SetLen + 'static>(writer: W) -> Self {
        Self {
            writer: Box::new(writer),
            release_on_close: false,
        }
    }

    /// Register the VFS with sqlite.
    pub fn register(
        self,
        vfs_name: &str,
        default_vfs: bool,
    ) -> Result<*mut sqlite3_vfs, RegisterVfsError> {
        let state = HybridState::new(self.writer, self.release_on_close);
        register_hybrid_vfs(vfs_name, state, default_vfs)
    }

    /// Register a reusable Hybrid VFS and return a handle that can replace writers.
    ///
    /// The VFS keeps the writer after the `Gpkg` is dropped. To drop the writer, too,
    /// replace it with [`HybridVfsHandle::replace_writer()`].
    pub fn register_reusable(
        self,
        vfs_name: &str,
        default_vfs: bool,
    ) -> Result<HybridVfsHandle, RegisterVfsError> {
        let state = HybridState::new(self.writer, self.release_on_close);
        register_hybrid_vfs(vfs_name, state.clone(), default_vfs)?;
        Ok(HybridVfsHandle {
            vfs_name: vfs_name.to_string(),
            state,
        })
    }

    /// Convenience helper for wasm: register/reuse a default hybrid VFS and open a GeoPackage.
    ///
    /// On first use, this registers a process-local default VFS. On subsequent calls,
    /// it reuses the same registration, replaces the writer, and clears the in-memory
    /// file map so SQLite sees a fresh database. Any `Gpkg` instances from a previous
    /// call must be dropped before calling this again.
    ///
    /// The writer is dropped when the database is closed. See
    /// [`Gpkg::open_with_writer()`], which is a shorthand for this.
    pub fn open_gpkg<P: AsRef<Path>>(self, sqlite_filename: P) -> CrateResult<Gpkg> {
        let writer = self.writer;
        let handle = DEFAULT_HYBRID_VFS.with(|slot| -> CrateResult<HybridVfsHandle> {
            let mut slot = slot.borrow_mut();
            if let Some(handle) = slot.as_ref() {
                handle.replace_boxed_writer(writer);
                return Ok(handle.clone());
            }

            let vfs = HybridVfsBuilder {
                writer,
                release_on_close: true,
            }
            .register_reusable("hybrid-opfs-default", false)
            .map_err(|e| GpkgError::Vfs(format!("{e}")))?;
            *slot = Some(vfs.clone());
            Ok(vfs)
        })?;

        let gpkg = handle.open_gpkg(sqlite_filename);
        if gpkg.is_err() {
            // SQLite does not close a file that it could not open.
            drop(handle.state.take_writer());
        }
        gpkg
    }
}

fn register_hybrid_vfs(
    vfs_name: &str,
    state: HybridState,
    default_vfs: bool,
) -> Result<*mut sqlite3_vfs, RegisterVfsError> {
    // SAFETY: `HybridVfsImpl` and `HybridIoMethods` use the default VFS structure
    // and method table, so their versions, file layout, and app data type
    // (`HybridState`) agree. The app data is never freed (see `into_raw()` below),
    // so it outlives every callback. The `Rc`/`RefCell` in `HybridState` assume
    // SQLite is used from one thread (sqlite-wasm-rs builds it single-threaded).
    let registration =
        unsafe { register_vfs::<HybridIoMethods, HybridVfsImpl>(vfs_name, state, default_vfs) }?;
    // Keep the VFS registered for the lifetime of the process.
    Ok(registration.into_raw())
}

impl HybridVfsHandle {
    /// Replace the writer used for main database file writes.
    ///
    /// This also drops the files that this VFS holds in memory, because the new
    /// writer would get only the later changes to them, i.e. a part of the file.
    /// So, the next `open_gpkg()` creates a new GeoPackage, also with a filename
    /// used before. Finish with the previous `Gpkg` first: if it is still alive,
    /// its reads and writes fail.
    pub fn replace_writer<W: SetLen + 'static>(&self, writer: W) {
        self.replace_boxed_writer(Box::new(writer));
    }

    fn replace_boxed_writer(&self, writer: Box<dyn SetLen>) {
        drop(self.state.take_writer());
        *self.state.writer.borrow_mut() = WriterState::new(writer);
    }

    /// Open a new or existing GeoPackage using this registered Hybrid VFS.
    ///
    /// This returns [`GpkgError::Vfs`] if a database is already open on this VFS.
    /// The VFS does not lock files, so two connections would overwrite each
    /// other's changes. Drop the previous `Gpkg` first, and its layers and
    /// tables, which keep the connection open.
    pub fn open_gpkg<P: AsRef<Path>>(&self, sqlite_filename: P) -> CrateResult<Gpkg> {
        if self.state.has_open_database() {
            return Err(GpkgError::Vfs(format!(
                "a database is already open on '{}'; drop its Gpkg, layers, and tables first",
                self.vfs_name
            )));
        }
        Gpkg::open_with_vfs(sqlite_filename, &self.vfs_name)
    }
}

fn shared_file(data: impl FileData + 'static) -> SharedFile {
    Rc::new(RefCell::new(Some(Box::new(data))))
}

/// The contents of one file.
trait FileData {
    /// Copy the bytes available at `offset` into `buf`, zero-fill the rest, and
    /// return the number of bytes copied.
    fn read(&mut self, buf: &mut [u8], offset: u64) -> VfsResult<usize>;
    fn write(&mut self, buf: &[u8], offset: u64) -> VfsResult<()>;
    fn truncate(&mut self, size: u64) -> VfsResult<()>;
    fn flush(&mut self) -> VfsResult<()>;
    fn size(&self) -> VfsResult<u64>;
}

/// A file in memory. A write that needs more memory than available fails with
/// `VfsErrorCode::NoMemory` and leaves the file as it was.
///
/// The data is in chunks and not in one `Vec<u8>`, which would need up to three
/// times the size of the file while it moves the data to a larger allocation.
#[derive(Default)]
struct MemFile(MemChunksFile);

impl FileData for MemFile {
    fn read(&mut self, buf: &mut [u8], offset: u64) -> VfsResult<usize> {
        let read_size = self.0.read(buf, offset)?;
        buf[read_size..].fill(0);
        Ok(read_size)
    }

    fn write(&mut self, buf: &[u8], offset: u64) -> VfsResult<()> {
        self.0.write(buf, offset)
    }

    fn truncate(&mut self, size: u64) -> VfsResult<()> {
        self.0.truncate(size)
    }

    fn flush(&mut self) -> VfsResult<()> {
        Ok(())
    }

    fn size(&self) -> VfsResult<u64> {
        self.0.size()
    }
}

/// An in-memory file that also forwards every write and truncation to the writer.
struct MainFile {
    mem: MemFile,
    writer: SharedWriter,
}

impl MainFile {
    fn new(writer: SharedWriter) -> Self {
        Self {
            // The first write is a database page, and so are the later ones.
            mem: MemFile(MemChunksFile::waiting_for_write()),
            writer,
        }
    }
}

impl FileData for MainFile {
    fn read(&mut self, buf: &mut [u8], offset: u64) -> VfsResult<usize> {
        self.mem.read(buf, offset)
    }

    fn write(&mut self, buf: &[u8], offset: u64) -> VfsResult<()> {
        self.mem.write(buf, offset)?;

        self.writer
            .borrow_mut()
            .write_at(buf, offset)
            .map_err(|e| VfsError::new(VfsErrorCode::IoWrite, e.to_string().into()))?;
        Ok(())
    }

    fn truncate(&mut self, size: u64) -> VfsResult<()> {
        // The writer goes first. If this fails in a rollback, SQLite rolls back again
        // on the next access, but truncates only a file that is larger than the new
        // size. So, the size in memory has to stay as it was.
        self.writer
            .borrow_mut()
            .truncate(size)
            .map_err(|e| VfsError::new(VfsErrorCode::IoTruncate, e.to_string().into()))?;
        self.mem.truncate(size)
    }

    fn flush(&mut self) -> VfsResult<()> {
        self.writer
            .borrow_mut()
            .flush()
            .map_err(|e| VfsError::new(VfsErrorCode::Io, e.to_string().into()))
    }

    fn size(&self) -> VfsResult<u64> {
        self.mem.size()
    }
}

/// The handle SQLite holds from `xOpen` until `xClose`.
struct HybridFileHandle(SharedFile);

impl HybridFileHandle {
    /// Run `f` on the file data, or fail with `code` if the file was cleared.
    fn with_data<T>(
        &self,
        code: VfsErrorCode,
        f: impl FnOnce(&mut dyn FileData) -> VfsResult<T>,
    ) -> VfsResult<T> {
        match self.0.borrow_mut().as_deref_mut() {
            Some(data) => f(data),
            None => Err(VfsError::new(code, "file was removed from the VFS".into())),
        }
    }
}

impl VfsFile for HybridFileHandle {
    fn read(&mut self, buf: &mut [u8], offset: u64) -> VfsResult<usize> {
        self.with_data(VfsErrorCode::IoRead, |data| data.read(buf, offset))
    }

    fn write(&mut self, buf: &[u8], offset: u64) -> VfsResult<()> {
        self.with_data(VfsErrorCode::IoWrite, |data| data.write(buf, offset))
    }

    fn truncate(&mut self, size: u64) -> VfsResult<()> {
        self.with_data(VfsErrorCode::IoTruncate, |data| data.truncate(size))
    }

    fn sync(&mut self, _options: SyncOptions) -> VfsResult<()> {
        self.with_data(VfsErrorCode::Io, |data| data.flush())
    }

    fn size(&self) -> VfsResult<u64> {
        self.with_data(VfsErrorCode::IoStat, |data| data.size())
    }

    // This VFS does not support file locking.
    fn lock(&mut self, _level: LockLevel) -> VfsResult<()> {
        Ok(())
    }

    fn unlock(&mut self, _level: LockLevel) -> VfsResult<()> {
        Ok(())
    }

    fn check_reserved_lock(&self) -> VfsResult<bool> {
        // `true` means that another connection is writing. SQLite would then ignore
        // the journal that a failed rollback leaves, instead of rolling back again.
        Ok(false)
    }
}

/// The state of a VFS. Clones share it.
#[derive(Clone)]
struct HybridState {
    files: SharedFiles,
    writer: SharedWriter,
    /// See `HybridVfsBuilder::release_on_close`.
    release_on_close: bool,
}

impl HybridState {
    fn new(writer: Box<dyn SetLen>, release_on_close: bool) -> Self {
        Self {
            files: Rc::new(RefCell::new(HashMap::new())),
            writer: Rc::new(RefCell::new(WriterState::new(writer))),
            release_on_close,
        }
    }

    /// Drop every in-memory file tracked by this VFS so the next `open_gpkg`
    /// starts from an empty database. If a `Gpkg` from a prior open is still
    /// alive, its file handles fail on their next I/O instead of writing to the
    /// new writer.
    fn clear_files(&self) {
        for (_, file) in self.files.borrow_mut().drain() {
            *file.borrow_mut() = None;
        }
    }

    /// Whether a connection has a database file open. It may be of any name,
    /// because all of them are written to the same writer.
    fn has_open_database(&self) -> bool {
        self.files
            .borrow()
            .iter()
            // One reference is of `files` itself, and the others are of handles.
            .any(|(name, file)| is_main_sqlite_file(name) && Rc::strong_count(file) > 1)
    }

    /// Take the writer out, and drop the in-memory files, which are of no use
    /// without it. The writer is returned so that the caller drops it after the
    /// borrow ends, because its `Drop` is user code.
    fn take_writer(&self) -> Option<Box<dyn SetLen>> {
        self.clear_files();
        self.writer.borrow_mut().writer.take()
    }
}

fn is_main_sqlite_file(name: &str) -> bool {
    !name.ends_with("-wal") && !name.ends_with("-shm") && !name.ends_with("-journal")
}

struct HybridStore;

impl VfsStore for HybridStore {
    type File = HybridFileHandle;
    type AppData = HybridState;

    fn open_file(
        state: &HybridState,
        request: OpenRequest<'_>,
    ) -> VfsResult<OpenedFile<HybridFileHandle>> {
        let options = request.options;
        let file = match request.filename {
            // An anonymous temporary file is never a part of the output.
            None => shared_file(MemFile::default()),
            Some(filename) => {
                let name = filename.path();
                let mut files = state.files.borrow_mut();
                match files.get(name) {
                    Some(_) if options.exclusive() => {
                        return Err(VfsError::new(
                            VfsErrorCode::CantOpen,
                            format!("file already exists: {name}").into(),
                        ));
                    }
                    Some(file) => file.clone(),
                    None if options.create() => {
                        let file = if is_main_sqlite_file(name) {
                            // The new file is empty, so SQLite would never truncate
                            // what the writer already contains.
                            state.writer.borrow_mut().truncate(0).map_err(|e| {
                                VfsError::new(VfsErrorCode::CantOpen, e.to_string().into())
                            })?;
                            shared_file(MainFile::new(state.writer.clone()))
                        } else {
                            shared_file(MemFile::default())
                        };
                        files.insert(name.to_string(), file.clone());
                        file
                    }
                    None => {
                        return Err(VfsError::new(
                            VfsErrorCode::CantOpen,
                            format!("file not found: {name}").into(),
                        ));
                    }
                }
            }
        };

        Ok(OpenedFile {
            file: HybridFileHandle(file),
            access: options.access(),
        })
    }

    fn close_file(
        state: &HybridState,
        name: Option<&str>,
        file: HybridFileHandle,
        options: OpenOptions,
    ) -> VfsResult<()> {
        let Some(name) = name else {
            return Ok(());
        };
        if options.delete_on_close() {
            let mut files = state.files.borrow_mut();
            // Do not delete a replacement created under the same name.
            if files
                .get(name)
                .is_some_and(|current| Rc::ptr_eq(current, &file.0))
            {
                files.remove(name);
            }
        }

        // Otherwise, this file would count as open.
        drop(file);
        if state.release_on_close
            && is_main_sqlite_file(name)
            && !state.has_open_database()
            && let Some(mut writer) = state.take_writer()
        {
            writer
                .flush()
                .map_err(|e| VfsError::new(VfsErrorCode::Io, e.to_string().into()))?;
        }
        Ok(())
    }

    fn access(state: &HybridState, name: &str, _mode: AccessMode) -> VfsResult<bool> {
        Ok(state.files.borrow().contains_key(name))
    }

    fn full_pathname(_state: &HybridState, name: &str) -> VfsResult<String> {
        Ok(name.to_string())
    }

    fn delete_file(state: &HybridState, name: &str, _sync_dir: bool) -> VfsResult<()> {
        if state.files.borrow_mut().remove(name).is_none() {
            return Err(VfsError::new(
                VfsErrorCode::IoDeleteNoEntry,
                format!("{name} not found").into(),
            ));
        }
        Ok(())
    }
}

struct HybridIoMethods;

impl SQLiteIoMethods for HybridIoMethods {
    type Store = HybridStore;
}

struct HybridVfsImpl;

impl SQLiteVfs<HybridIoMethods> for HybridVfsImpl {
    type Os = WasmOsCallback;

    fn os(_state: &HybridState) -> &Self::Os {
        &WasmOsCallback
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ColumnSpec, ColumnType, GpkgAttributeTable, Value};
    use std::cell::Cell;
    use std::io::{self, Cursor, Seek, Write};
    use wasm_bindgen_test::wasm_bindgen_test;

    /// Test sink whose clones share the output, so that a test can keep a clone
    /// to inspect the output after the VFS has taken the writer.
    #[derive(Clone, Default)]
    struct SharedCursor {
        cursor: Rc<RefCell<Cursor<Vec<u8>>>>,
        /// Make the next `set_len()` fail.
        fail_set_len: Rc<Cell<bool>>,
        /// Set by `flush()`.
        is_flushed: Rc<Cell<bool>>,
    }

    impl SharedCursor {
        fn bytes(&self) -> Vec<u8> {
            self.cursor.borrow().get_ref().clone()
        }
    }

    impl Write for SharedCursor {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.cursor.borrow_mut().write(buf)
        }
        fn flush(&mut self) -> io::Result<()> {
            self.is_flushed.set(true);
            self.cursor.borrow_mut().flush()
        }
    }

    impl Seek for SharedCursor {
        fn seek(&mut self, pos: io::SeekFrom) -> io::Result<u64> {
            self.cursor.borrow_mut().seek(pos)
        }
    }

    impl SetLen for SharedCursor {
        fn set_len(&mut self, len: u64) -> io::Result<()> {
            if self.fail_set_len.take() {
                return Err(io::Error::other("cannot truncate"));
            }
            self.cursor.borrow_mut().set_len(len)
        }
    }

    /// `io::empty()` discards what is written.
    impl SetLen for io::Empty {
        fn set_len(&mut self, _len: u64) -> io::Result<()> {
            Ok(())
        }
    }

    fn shared_writer(builder: HybridVfsBuilder) -> SharedWriter {
        Rc::new(RefCell::new(WriterState::new(builder.writer)))
    }

    /// Create a table, and a row for it that takes several pages.
    fn blob_table(gpkg: &Gpkg) -> (GpkgAttributeTable, [Value; 1]) {
        let columns = [ColumnSpec {
            name: "data".to_string(),
            column_type: ColumnType::Blob,
        }];
        let table = gpkg
            .create_attribute_table("t", &columns)
            .expect("create table");
        (table, [Value::from(vec![7_u8; 16 * 1024])])
    }

    #[wasm_bindgen_test]
    fn identifies_main_sqlite_file_by_suffix() {
        assert!(is_main_sqlite_file("data.sqlite"));
        assert!(!is_main_sqlite_file("data.sqlite-wal"));
        assert!(is_main_sqlite_file("data.gpkg"));
    }

    #[wasm_bindgen_test]
    fn mem_file_read_pads_with_zero_when_beyond_end() {
        let mut file = MemFile::default();
        file.write(&[1, 2, 3], 0).expect("write should succeed");

        let mut buf = [9_u8; 5];
        let read_size = file.read(&mut buf, 1).expect("read should succeed");

        assert_eq!(read_size, 2);
        assert_eq!(buf, [2, 3, 0, 0, 0]);
    }

    #[wasm_bindgen_test]
    fn mem_file_supports_offset_write_and_truncate() {
        let mut file = MemFile::default();
        file.write(&[10, 20], 2).expect("write should succeed");
        assert_eq!(file.size().expect("size should succeed"), 4);

        let mut buf = [0_u8; 4];
        let read_size = file.read(&mut buf, 0).expect("read should succeed");
        assert_eq!(read_size, 4);
        assert_eq!(buf, [0, 0, 10, 20]);

        file.truncate(3).expect("truncate should succeed");
        assert_eq!(file.size().expect("size should succeed"), 3);
    }

    #[wasm_bindgen_test]
    fn deleting_a_missing_file_reports_no_entry() {
        let state = HybridState::new(Box::new(Cursor::new(Vec::new())), false);
        let name = "main.gpkg-journal";
        state
            .files
            .borrow_mut()
            .insert(name.to_string(), shared_file(MemFile::default()));

        HybridStore::delete_file(&state, name, false).expect("the file exists");
        let error = HybridStore::delete_file(&state, name, false).expect_err("already deleted");

        assert_eq!(error.code(), VfsErrorCode::IoDeleteNoEntry);
    }

    #[wasm_bindgen_test]
    fn main_file_writes_forward_to_writer_at_offset() {
        let output = SharedCursor::default();
        let writer = shared_writer(HybridVfsBuilder::new(output.clone()));
        let mut file = MainFile::new(writer);

        // The second write lands at offset 1, not appended at offset 3.
        file.write(&[1, 2, 3], 0).expect("write should succeed");
        file.write(&[9], 1).expect("write should succeed");
        file.flush().expect("flush should succeed");

        let mut buf = [0_u8; 4];
        let read_size = file.read(&mut buf, 0).expect("read should succeed");
        assert_eq!(read_size, 3);
        assert_eq!(buf, [1, 9, 3, 0]);
        assert_eq!(file.size().expect("size should succeed"), 3);
        assert_eq!(output.bytes(), [1, 9, 3]);
    }

    #[wasm_bindgen_test]
    fn main_file_writes_at_the_offset_after_truncate() {
        let output = SharedCursor::default();
        let writer = shared_writer(HybridVfsBuilder::new(output.clone()));
        let mut file = MainFile::new(writer);

        file.write(&[1, 2, 3, 4], 0).expect("write should succeed");
        file.truncate(2).expect("truncate should succeed");
        assert_eq!(output.bytes(), [1, 2]);

        // The cursor of the writer is still at 4.
        file.write(&[5, 6], 2).expect("write should succeed");
        assert_eq!(output.bytes(), [1, 2, 5, 6]);
        assert_eq!(file.size().expect("size should succeed"), 4);
    }

    /// Grow the database and shrink it again, by a rollback and by `VACUUM`. After
    /// each, `check` gets the database as SQLite sees it.
    fn shrink_database(gpkg: &Gpkg, check: impl Fn(&[u8])) {
        let (table, row) = blob_table(gpkg);
        let conn = &gpkg.conn;

        // With a tiny cache, SQLite writes the pages before the transaction ends.
        conn.execute_batch("PRAGMA cache_size = 1; BEGIN")
            .expect("begin");
        for _ in 0..20 {
            table.insert(&row).expect("insert");
        }
        conn.execute_batch("ROLLBACK").expect("rollback");
        check(&gpkg.to_bytes().expect("to_bytes"));

        for _ in 0..20 {
            table.insert(&row).expect("insert");
        }
        conn.execute_batch("DELETE FROM t; VACUUM").expect("vacuum");
        check(&gpkg.to_bytes().expect("to_bytes"));

        // The output is still written correctly after it was shrunk.
        table.insert(&row).expect("insert");
        check(&gpkg.to_bytes().expect("to_bytes"));
    }

    #[wasm_bindgen_test]
    fn output_is_shrunk_with_the_database() {
        let vfs = HybridVfsBuilder::new(Cursor::new(Vec::new()))
            .register_reusable("test-set-len", false)
            .expect("register");
        let output = SharedCursor::default();
        vfs.replace_writer(output.clone());
        let gpkg = vfs.open_gpkg("set_len.gpkg").expect("open");

        shrink_database(&gpkg, |database| {
            assert_eq!(output.bytes().len(), database.len());
            assert!(output.bytes() == database);
        });
    }

    #[wasm_bindgen_test]
    fn existing_content_of_the_writer_is_discarded() {
        let output = SharedCursor::default();
        *output.cursor.borrow_mut() = Cursor::new(vec![0xFF; 1024 * 1024]);
        let vfs = HybridVfsBuilder::new(output.clone())
            .register_reusable("test-existing-content", false)
            .expect("register");

        // Also when the same writer is used for another database
        for name in ["first.gpkg", "second.gpkg"] {
            let gpkg = vfs.open_gpkg(name).expect("open");
            assert!(output.bytes() == gpkg.to_bytes().expect("to_bytes"));
            blob_table(&gpkg);
        }
    }

    #[wasm_bindgen_test]
    fn rollback_is_tried_again_after_the_writer_fails_to_truncate() {
        let output = SharedCursor::default();
        let vfs = HybridVfsBuilder::new(output.clone())
            .register_reusable("test-retry-rollback", false)
            .expect("register");
        let gpkg = vfs.open_gpkg("retry.gpkg").expect("open");
        let (table, row) = blob_table(&gpkg);
        table.insert(&row).expect("insert");
        let before = gpkg.to_bytes().expect("to_bytes");

        // Change an existing page and grow the file. With a tiny cache, SQLite writes
        // the pages before the transaction ends.
        gpkg.conn
            .execute_batch("PRAGMA cache_size = 1; BEGIN; UPDATE t SET data = zeroblob(16384)")
            .expect("update");
        for _ in 0..20 {
            table.insert(&row).expect("insert");
        }
        assert!(output.bytes().len() > before.len());

        output.fail_set_len.set(true);
        // SQLite may or may not report the failure here.
        let _ = gpkg.conn.execute_batch("ROLLBACK");
        assert!(!output.fail_set_len.get(), "set_len() should be called");

        assert_eq!(table.rows().expect("rows").len(), 1);
        assert!(gpkg.to_bytes().expect("to_bytes") == before);
        assert!(output.bytes() == before);

        table.insert(&row).expect("insert after the rollback");
        assert!(output.bytes() == gpkg.to_bytes().expect("to_bytes"));
    }

    /// Whether the VFS still holds the writer that `output` is a clone of.
    fn is_held(output: &SharedCursor) -> bool {
        Rc::strong_count(&output.cursor) > 1
    }

    #[wasm_bindgen_test]
    fn open_with_writer_drops_the_writer_when_the_database_is_closed() {
        // Also when the VFS is reused, with the same filename
        for _ in 0..2 {
            let output = SharedCursor::default();
            let gpkg = Gpkg::open_with_writer("release.gpkg", output.clone()).expect("open");
            let (table, row) = blob_table(&gpkg);

            // The table keeps the connection open.
            drop(gpkg);
            assert!(is_held(&output));
            table.insert(&row).expect("insert");
            output.is_flushed.set(false);

            drop(table);
            assert!(!is_held(&output));
            assert!(output.is_flushed.get());

            // The memory is freed, too, and the output is complete.
            DEFAULT_HYBRID_VFS.with_borrow(|vfs| {
                let vfs = vfs.as_ref().expect("registered");
                assert!(vfs.state.files.borrow().is_empty());
            });
            let gpkg = Gpkg::from_bytes(output.bytes()).expect("from_bytes");
            let table = gpkg.get_attribute_table("t").expect("table");
            assert_eq!(table.rows().expect("rows").len(), 1);
        }
    }

    #[wasm_bindgen_test]
    fn open_with_writer_drops_the_writer_when_it_fails() {
        let output = SharedCursor::default();
        output.fail_set_len.set(true);
        assert!(Gpkg::open_with_writer("fail.gpkg", output.clone()).is_err());
        assert!(!is_held(&output));
    }

    #[wasm_bindgen_test]
    fn closing_a_replaced_database_keeps_the_new_writer() {
        let old = Gpkg::open_with_writer("replaced.gpkg", SharedCursor::default()).expect("open");
        let output = SharedCursor::default();
        let gpkg = Gpkg::open_with_writer("replaced.gpkg", output.clone()).expect("open");

        drop(old);
        assert!(is_held(&output));
        blob_table(&gpkg);
        assert!(output.bytes() == gpkg.to_bytes().expect("to_bytes"));

        drop(gpkg);
        assert!(!is_held(&output));
    }

    #[wasm_bindgen_test]
    fn registered_vfs_keeps_the_database_until_the_writer_is_replaced() {
        let output = SharedCursor::default();
        let vfs = HybridVfsBuilder::new(output.clone())
            .register_reusable("test-reopen", false)
            .expect("register");
        blob_table(&vfs.open_gpkg("reopen.gpkg").expect("open"));

        let gpkg = vfs.open_gpkg("reopen.gpkg").expect("open again");
        gpkg.get_attribute_table("t").expect("table");
        drop(gpkg);
        assert!(is_held(&output));

        vfs.replace_writer(io::empty());
        assert!(!is_held(&output));
    }

    struct CountingSeek {
        inner: Cursor<Vec<u8>>,
        seek_count: Rc<RefCell<usize>>,
    }

    impl Write for CountingSeek {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.inner.write(buf)
        }
        fn flush(&mut self) -> io::Result<()> {
            self.inner.flush()
        }
    }

    impl SetLen for CountingSeek {
        fn set_len(&mut self, len: u64) -> io::Result<()> {
            self.inner.set_len(len)
        }
    }

    impl Seek for CountingSeek {
        fn seek(&mut self, pos: io::SeekFrom) -> io::Result<u64> {
            *self.seek_count.borrow_mut() += 1;
            self.inner.seek(pos)
        }
    }

    #[wasm_bindgen_test]
    fn main_file_skips_seek_for_sequential_writes() {
        let seek_count = Rc::new(RefCell::new(0_usize));
        let writer = shared_writer(HybridVfsBuilder::new(CountingSeek {
            inner: Cursor::new(Vec::<u8>::new()),
            seek_count: seek_count.clone(),
        }));
        let mut file = MainFile::new(writer);

        file.write(&[1, 2, 3], 0).expect("first write");
        assert_eq!(*seek_count.borrow(), 1);

        // Sequential write at offset 3 should reuse the cursor position.
        file.write(&[4, 5, 6], 3).expect("sequential write");
        assert_eq!(*seek_count.borrow(), 1);

        // Non-sequential write must seek again.
        file.write(&[9], 0).expect("backward write");
        assert_eq!(*seek_count.borrow(), 2);
    }

    /// Take almost all the memory that the wasm instance can have, leaving about
    /// `free` bytes. The memory is only reserved, not touched, so this is cheap.
    fn exhaust_memory(free: usize) -> Vec<Vec<u8>> {
        let spare = Vec::<u8>::with_capacity(free);
        let mut ballast = Vec::with_capacity(1024);
        let mut size = 1 << 30;
        while size >= 1024 {
            let mut block = Vec::new();
            if ballast.len() < ballast.capacity() && block.try_reserve_exact(size).is_ok() {
                ballast.push(block);
            } else {
                size /= 2;
            }
        }
        drop(spare);
        ballast
    }

    #[wasm_bindgen_test]
    fn out_of_memory_is_an_error_and_the_database_stays_usable() {
        // The output is discarded, so only the VFS and SQLite use memory.
        let vfs = HybridVfsBuilder::new(io::empty())
            .register_reusable("test-out-of-memory", false)
            .expect("register");
        let gpkg = vfs.open_gpkg("oom.gpkg").expect("open");
        let (table, row) = blob_table(&gpkg);

        let ballast = exhaust_memory(16 * 1024 * 1024);
        let mut inserted = 0;
        let error = loop {
            match table.insert(&row) {
                Ok(_) => inserted += 1,
                Err(e) => break e,
            }
            assert!(inserted < 10_000, "memory should run out");
        };
        drop(ballast);

        assert!(
            matches!(
                &error,
                GpkgError::Sql(e) if e.sqlite_error_code() == Some(rusqlite::ErrorCode::OutOfMemory)
            ),
            "unexpected error: {error:?}"
        );
        assert!(inserted > 0);

        // Only the failed insert is lost.
        table.insert(&row).expect("insert after memory is freed");
        let rows = table.rows().expect("rows");
        assert_eq!(rows.len(), inserted + 1);
    }
}
