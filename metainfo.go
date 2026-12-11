package bolt

import (
	"fmt"
	"io"
	"os"
	"time"
	"unsafe"
)

// metaSize is the on-disk size of the meta structure stored in a meta page.
const metaSize = int(unsafe.Sizeof(meta{}))

// MetaSelectionReason explains why Bolt selected a particular meta page.
type MetaSelectionReason string

const (
	// MetaSelectionAlternating means both meta pages are valid and the page with
	// the highest transaction id was selected. This is the normal state of a
	// healthy database: commits alternate between the two meta pages and the
	// newest commit always has the highest transaction id.
	MetaSelectionAlternating MetaSelectionReason = "alternating-meta-pages"

	// MetaSelectionNewest means only the newest meta page is valid. The older
	// meta page is damaged, but the selected commit is still the latest one, so
	// no fallback to an earlier commit took place.
	MetaSelectionNewest MetaSelectionReason = "newest-meta-page"

	// MetaSelectionFallback means the meta page with the highest transaction id
	// is invalid and Bolt fell back to the older valid meta page. This is the
	// corruption case: the database opens at an earlier commit.
	MetaSelectionFallback MetaSelectionReason = "corrupt-meta-page-fallback"

	// MetaSelectionNone means neither meta page is usable. Diagnostics report
	// this reason together with ErrInvalid.
	MetaSelectionNone MetaSelectionReason = "no-valid-meta-page"
)

// String returns the reason as a human readable string.
func (r MetaSelectionReason) String() string { return string(r) }

// Aliases for the selection reasons using shorter, alternative names.
const (
	// MetaReasonAlternating is an alias for MetaSelectionAlternating.
	MetaReasonAlternating = MetaSelectionAlternating

	// MetaReasonNewest is an alias for MetaSelectionNewest.
	MetaReasonNewest = MetaSelectionNewest

	// MetaReasonFallback is an alias for MetaSelectionFallback.
	MetaReasonFallback = MetaSelectionFallback

	// MetaReasonNone is an alias for MetaSelectionNone.
	MetaReasonNone = MetaSelectionNone
)

// MetaPageInfo describes the validity of one of the two meta pages.
type MetaPageInfo struct {
	// PageID is the meta page number: 0 or 1.
	PageID int

	// TxID is the transaction id recorded in the page. When Valid is false the
	// value is whatever the damaged page contains and may be meaningless.
	TxID uint64

	// Valid reports whether the page passed magic, version and checksum
	// validation.
	Valid bool

	// Err is the validation error for the page, or nil when Valid is true.
	Err error
}

// String returns a human readable description of the meta page.
func (m MetaPageInfo) String() string {
	if m.Valid {
		return fmt.Sprintf("meta%d{txid:%d valid:true}", m.PageID, m.TxID)
	}
	return fmt.Sprintf("meta%d{txid:%d valid:false err:%v}", m.PageID, m.TxID, m.Err)
}

// MetaDiagnostics is a read-only snapshot of how Bolt chose the meta page to
// use for a database. It reports the validity of both meta pages, the
// transaction id that is actually being read, and the reason for the choice.
//
// MetaDiagnostics never rewrites the database: producing it only reads the two
// meta page headers (plus the first page needed to discover the page size) and
// never memory-maps or mutates data pages.
type MetaDiagnostics struct {
	// Meta0 describes meta page 0.
	Meta0 MetaPageInfo

	// Meta1 describes meta page 1.
	Meta1 MetaPageInfo

	// SelectedPageID is the id (0 or 1) of the meta page Bolt uses, or -1 when
	// neither meta page is valid.
	SelectedPageID int

	// SelectedTxID is the transaction id of the commit that is being read.
	SelectedTxID uint64

	// Reason explains why SelectedPageID was chosen.
	Reason MetaSelectionReason

	// Fallback is true when the newest meta page was corrupt and Bolt fell back
	// to the older valid page. A false value with a valid selection means the
	// newest valid page was used, which is the normal case.
	Fallback bool
}

// String returns a human readable summary of the diagnostics.
func (d *MetaDiagnostics) String() string {
	if d == nil {
		return "<nil>"
	}
	return fmt.Sprintf("%v %v selected:page:%d txid:%d reason:%s fallback:%t",
		d.Meta0, d.Meta1, d.SelectedPageID, d.SelectedTxID, d.Reason, d.Fallback)
}

// Selected returns the MetaPageInfo of the page that Bolt selected. When no
// page is valid it returns the MetaPageInfo of page 0.
func (d *MetaDiagnostics) Selected() MetaPageInfo {
	if d == nil {
		return MetaPageInfo{}
	}
	if d.SelectedPageID == 1 {
		return d.Meta1
	}
	return d.Meta0
}

// Valid reports whether a usable commit was selected. It is false only when
// both meta pages are invalid, which is also when Diagnostics returns
// ErrInvalid.
func (d *MetaDiagnostics) Valid() bool {
	return d != nil && (d.Meta0.Valid || d.Meta1.Valid)
}

// newMetaDiagnostics computes the diagnostics for a pair of meta pages. The
// pages are copied before validation so the result is a stable snapshot even
// if the underlying memory is modified concurrently.
//
// If both meta pages are invalid, the returned diagnostics still describe both
// pages (their validity and validation errors) and the returned error is
// ErrInvalid.
func newMetaDiagnostics(m0, m1 *meta) (*MetaDiagnostics, error) {
	var a, b meta
	if m0 != nil {
		a = *m0
	}
	if m1 != nil {
		b = *m1
	}

	d := &MetaDiagnostics{
		Meta0: MetaPageInfo{PageID: 0, TxID: uint64(a.txid)},
		Meta1: MetaPageInfo{PageID: 1, TxID: uint64(b.txid)},
	}
	d.Meta0.Err = a.validate()
	d.Meta0.Valid = d.Meta0.Err == nil
	d.Meta1.Err = b.validate()
	d.Meta1.Valid = d.Meta1.Err == nil

	// If neither page can be used there is no commit to read. ErrInvalid (also
	// exported as ErrMetaCorrupt) is the canonical error for "both meta pages
	// are invalid"; the per-page validation errors are still available in
	// Meta0.Err and Meta1.Err.
	if !d.Meta0.Valid && !d.Meta1.Valid {
		d.Reason = MetaSelectionNone
		d.SelectedPageID = -1
		return d, ErrMetaCorrupt
	}

	// Choose the page with the highest transaction id, breaking ties in favour
	// of page 0. This mirrors DB.meta() exactly.
	newer := &d.Meta0
	older := &d.Meta1
	if d.Meta1.TxID > d.Meta0.TxID {
		newer, older = &d.Meta1, &d.Meta0
	}

	if newer.Valid {
		// The newest commit is usable; no fallback is required.
		d.SelectedPageID = newer.PageID
		d.SelectedTxID = newer.TxID
		if older.Valid {
			d.Reason = MetaSelectionAlternating
		} else {
			d.Reason = MetaSelectionNewest
		}
		return d, nil
	}

	// The newest meta page is corrupt: fall back to the older valid page.
	d.SelectedPageID = older.PageID
	d.SelectedTxID = older.TxID
	d.Reason = MetaSelectionFallback
	d.Fallback = true
	return d, nil
}

// MetaDiagnostics returns a read-only snapshot of the meta pages of an open
// database: the validity of both pages, the transaction id that is being read
// and the reason Bolt selected it.
//
// The check takes the database's meta lock and a read lock on the memory map,
// so it is safe to call while other transactions are running. On a database
// opened with Options.ReadOnly the shared file lock is held for the lifetime of
// the DB, so repeated calls observe the same selection until the database is
// closed. On a writable database the selection can change when a writer
// commits.
//
// The method does not modify the database. If both meta pages are invalid (for
// example because the file was corrupted after it was opened) it returns the
// diagnostics together with ErrInvalid.
func (db *DB) MetaDiagnostics() (*MetaDiagnostics, error) {
	// Take the locks in the same order as Begin so we never deadlock with a
	// writer that is starting a transaction or remapping the file.
	db.metalock.Lock()
	defer db.metalock.Unlock()

	db.mmaplock.RLock()
	defer db.mmaplock.RUnlock()

	if !db.opened || db.meta0 == nil || db.meta1 == nil || db.data == nil {
		return nil, ErrDatabaseNotOpen
	}

	return newMetaDiagnostics(db.meta0, db.meta1)
}

// MetaInfo is an alias for MetaDiagnostics.
type MetaInfo = MetaDiagnostics

// MetaInfo returns the same information as MetaDiagnostics.
func (db *DB) MetaInfo() (*MetaInfo, error) {
	return db.MetaDiagnostics()
}

// Meta is a short alias for MetaDiagnostics.
func (db *DB) Meta() (*MetaDiagnostics, error) {
	return db.MetaDiagnostics()
}

// DiagnoseMeta opens the database file at path read-only and reports which
// meta page Bolt would use, without writing to the database and without
// initializing a new file. It is a convenience wrapper around MetaDiagnoser.
//
// Only the metadata required to make the recovery decision is read: the two
// meta page headers (and, when the first meta page is damaged, the first page
// used to discover the page size). Data pages, the freelist and the memory map
// are never touched.
//
// The file is held under a shared (read-only) file lock for the duration of the
// check, so the two meta pages are read as one consistent snapshot. options is
// only used for its Timeout; all other options are ignored. A zero timeout is
// replaced by a short, bounded default so that diagnosing a database held by a
// writer fails with ErrTimeout instead of blocking forever.
//
// If both meta pages are invalid, the diagnostics describing both pages are
// returned together with ErrInvalid (also exported as ErrMetaCorrupt).
func DiagnoseMeta(path string, options *Options) (*MetaDiagnostics, error) {
	d, err := OpenMetaDiagnoser(path, options)
	if err != nil {
		return nil, err
	}
	defer d.Close()
	return d.Diagnostics()
}

// MetaDiagnoser performs read-only meta page diagnostics against a database
// file. It holds a shared (read-only) file lock for its lifetime, so repeated
// calls to Diagnostics observe the same selection: a writer cannot commit while
// the lock is held. Create one with OpenMetaDiagnoser and always Close it.
type MetaDiagnoser struct {
	file   *os.File
	lock   *DB
	path   string
	closed bool
}

// OpenMetaDiagnoser opens the database file at path read-only under a shared
// file lock, without creating or modifying it. The returned diagnoser must be
// closed. options is only used for its Timeout; a zero timeout is replaced by a
// short, bounded default.
func OpenMetaDiagnoser(path string, options *Options) (*MetaDiagnoser, error) {
	// Opening read-only guarantees no file is created and no bytes are written.
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}

	timeout := time.Second
	if options != nil && options.Timeout > 0 {
		timeout = options.Timeout
	}
	// The minimal DB only supplies the fields flock needs.
	lockDB := &DB{file: f, path: path, readOnly: true}
	if err := flock(lockDB, 0600, false, timeout); err != nil {
		f.Close()
		return nil, err
	}

	return &MetaDiagnoser{file: f, lock: lockDB, path: path}, nil
}

// Diagnostics reads the two meta pages and reports the selection. It never
// writes to the database. If both meta pages are invalid it returns the
// diagnostics together with ErrInvalid.
func (d *MetaDiagnoser) Diagnostics() (*MetaDiagnostics, error) {
	if d.closed {
		return nil, ErrDatabaseNotOpen
	}
	m0, m1, err := readMetaPages(d.file)
	if err != nil {
		return nil, err
	}
	return newMetaDiagnostics(&m0, &m1)
}

// MetaDiagnostics is an alias for Diagnostics.
func (d *MetaDiagnoser) MetaDiagnostics() (*MetaDiagnostics, error) {
	return d.Diagnostics()
}

// Path returns the database path being diagnosed.
func (d *MetaDiagnoser) Path() string {
	return d.path
}

// Close releases the shared file lock and the file handle. It is safe to call
// more than once.
func (d *MetaDiagnoser) Close() error {
	if d.closed {
		return nil
	}
	d.closed = true
	if err := funlock(d.lock); err != nil {
		d.file.Close()
		return err
	}
	return d.file.Close()
}

// OpenMetaDiagnostics is an alias for DiagnoseMeta. It performs a read-only
// check and never opens or initializes the database for normal use.
func OpenMetaDiagnostics(path string, options *Options) (*MetaDiagnostics, error) {
	return DiagnoseMeta(path, options)
}

// OpenMetaInfo is an alias for DiagnoseMeta.
func OpenMetaInfo(path string, options *Options) (*MetaInfo, error) {
	return DiagnoseMeta(path, options)
}

// readMetaPages reads both meta pages from f without any writes.
//
// The page size is discovered the same way Open discovers it: from the first
// meta page when that page validates, and otherwise from the operating system
// page size. This keeps the diagnosis consistent with what Bolt itself would
// do when opening the file.
func readMetaPages(f *os.File) (m0, m1 meta, err error) {
	// Read the first meta page, which always starts at the beginning of the
	// file.
	if err = readMetaAt(f, 0, 0, &m0); err != nil {
		return m0, m1, err
	}

	// Determine the page size used to locate the second meta page. Only a
	// fully valid first meta page is trusted for its page size; otherwise fall
	// back to the OS page size, matching Open.
	pageSize := os.Getpagesize()
	if m0.validate() == nil && usablePageSize(m0.pageSize) {
		pageSize = int(m0.pageSize)
	}

	if err = readMetaAt(f, pageSize, 1, &m1); err != nil {
		return m0, m1, err
	}

	return m0, m1, nil
}

// readMetaAt reads the meta header of the page with the given id. A short read
// leaves *m zeroed so that validation reports the page as invalid; only real
// I/O errors are returned.
func readMetaAt(f *os.File, pageSize, id int, m *meta) error {
	// Read into the storage of a meta value so the target is correctly aligned
	// on every architecture.
	var raw meta
	buf := (*[metaSize]byte)(unsafe.Pointer(&raw))[:]
	offset := int64(pageSize*id + pageHeaderSize)
	n, err := f.ReadAt(buf, offset)
	if err != nil && err != io.EOF {
		return err
	}
	if n != metaSize {
		*m = meta{}
		return nil
	}
	*m = raw
	return nil
}

// usablePageSize reports whether ps is a plausible Bolt page size. It mirrors
// the sanity bound used when locating the second meta page; any page size large
// enough to hold a page header and a meta struct is accepted so that legitimate
// non power-of-two page sizes are not rejected.
func usablePageSize(ps uint32) bool {
	return ps >= uint32(pageHeaderSize+metaSize) && ps <= 1<<20
}
