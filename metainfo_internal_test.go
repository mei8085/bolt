package bolt

import (
	"bytes"
	"crypto/sha256"
	"io/ioutil"
	"os"
	"testing"
	"unsafe"
)

// metaTempfile returns a temporary file path that does not yet exist.
func metaTempfile(t *testing.T) string {
	t.Helper()

	f, err := ioutil.TempFile("", "bolt-meta-")
	if err != nil {
		t.Fatal(err)
	}
	path := f.Name()
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	return path
}

// readMetaFromFile reads the raw meta struct stored in the given meta page.
func readMetaFromFile(t *testing.T, f *os.File, pageSize, id int) meta {
	t.Helper()

	// Use the storage of a meta value so the read buffer is aligned.
	var m meta
	buf := (*[metaSize]byte)(unsafe.Pointer(&m))[:]
	if _, err := f.ReadAt(buf, int64(pageSize*id+pageHeaderSize)); err != nil {
		t.Fatal(err)
	}
	return m
}

// corruptMeta deliberately breaks the checksum of the meta page with the given
// id by bumping the page high water mark without updating the checksum.
func corruptMeta(t *testing.T, path string, id int) {
	t.Helper()

	f, err := os.OpenFile(path, os.O_RDWR, 0666)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	// Determine the page size from the first meta page.
	var head [0x1000]byte
	if _, err := f.ReadAt(head[:], 0); err != nil {
		t.Fatal(err)
	}
	pageSize := os.Getpagesize()
	if ps := *(*uint32)(unsafe.Pointer(&head[pageHeaderSize+8])); ps >= 512 && ps <= 1<<20 {
		pageSize = int(ps)
	}

	m := readMetaFromFile(t, f, pageSize, id)
	m.pgid++ // invalidate the checksum

	buf := (*[metaSize]byte)(unsafe.Pointer(&m))[:]
	if _, err := f.WriteAt(buf, int64(pageSize*id+pageHeaderSize)); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
}

// fileHash returns a stable hash of the entire database file.
func fileHash(t *testing.T, path string) [32]byte {
	t.Helper()

	buf, err := ioutil.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return sha256.Sum256(buf)
}

// commitN creates a bucket and then commits n plain writes so both meta pages
// carry a commit.
func commitN(t *testing.T, db *DB, n int) {
	t.Helper()

	if err := db.Update(func(tx *Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte("widgets"))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < n; i++ {
		if err := db.Update(func(tx *Tx) error {
			return tx.Bucket([]byte("widgets")).Put([]byte("k"), []byte{byte(i)})
		}); err != nil {
			t.Fatal(err)
		}
	}
}

// TestMetaDiagnostics_Healthy verifies that a normal database reports both meta
// pages as valid, selects the newest commit and reports the alternating reason.
func TestMetaDiagnostics_Healthy(t *testing.T) {
	path := metaTempfile(t)
	defer os.Remove(path)

	db, err := Open(path, 0666, nil)
	if err != nil {
		t.Fatal(err)
	}
	commitN(t, db, 1)

	d, err := db.MetaDiagnostics()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	db.Close()

	if !d.Meta0.Valid || !d.Meta1.Valid {
		t.Fatalf("expected both meta pages valid: %v", d)
	}
	if d.Reason != MetaSelectionAlternating {
		t.Fatalf("unexpected reason: %s", d.Reason)
	}
	if d.Fallback {
		t.Fatalf("unexpected fallback: %v", d)
	}
	// The newest commit must have been selected.
	newest := d.Meta0
	if d.Meta1.TxID > d.Meta0.TxID {
		newest = d.Meta1
	}
	if d.SelectedPageID != newest.PageID || d.SelectedTxID != newest.TxID {
		t.Fatalf("expected newest meta page %v, got %v", newest, d)
	}
	if d.Selected().TxID != d.SelectedTxID || !d.Selected().Valid {
		t.Fatalf("Selected() disagrees with selection: %v", d)
	}

	// Offline diagnosis must agree with the open database.
	off, err := DiagnoseMeta(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if off.SelectedPageID != d.SelectedPageID || off.SelectedTxID != d.SelectedTxID || off.Reason != d.Reason {
		t.Fatalf("offline diagnosis disagrees: %v vs %v", off, d)
	}
}

// TestMetaDiagnostics_Fallback verifies that a corrupt newest meta page is
// reported as a fallback to the previous commit.
func TestMetaDiagnostics_Fallback(t *testing.T) {
	path := metaTempfile(t)
	defer os.Remove(path)

	db, err := Open(path, 0666, nil)
	if err != nil {
		t.Fatal(err)
	}
	commitN(t, db, 1)
	before, err := db.MetaDiagnostics()
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Corrupt the page that holds the newest commit.
	corruptMeta(t, path, before.SelectedPageID)

	// The database still opens because the older meta page is valid.
	db, err = Open(path, 0666, nil)
	if err != nil {
		t.Fatalf("expected database to open via fallback: %v", err)
	}
	d, err := db.MetaDiagnostics()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	db.Close()

	if d.Reason != MetaSelectionFallback || !d.Fallback {
		t.Fatalf("expected fallback reason, got %v", d)
	}
	if d.SelectedPageID != 1-before.SelectedPageID {
		t.Fatalf("expected fallback to the older page, got %v", d)
	}
	if d.SelectedPageID == 0 && !d.Meta0.Valid {
		t.Fatalf("selected page must be valid: %v", d)
	}
	if d.SelectedPageID == 1 && !d.Meta1.Valid {
		t.Fatalf("selected page must be valid: %v", d)
	}
	// The selected commit is older than the corrupted newest commit.
	if d.SelectedTxID >= before.SelectedTxID {
		t.Fatalf("expected an older commit, got %d (before %d)", d.SelectedTxID, before.SelectedTxID)
	}

	off, err := DiagnoseMeta(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !off.Fallback || off.SelectedPageID != d.SelectedPageID || off.SelectedTxID != d.SelectedTxID {
		t.Fatalf("offline diagnosis disagrees: %v vs %v", off, d)
	}
}

// TestMetaDiagnostics_OlderCorrupt verifies that a corrupt older meta page with
// a valid newest page is not reported as a fallback.
func TestMetaDiagnostics_OlderCorrupt(t *testing.T) {
	path := metaTempfile(t)
	defer os.Remove(path)

	db, err := Open(path, 0666, nil)
	if err != nil {
		t.Fatal(err)
	}
	commitN(t, db, 1)
	before, err := db.MetaDiagnostics()
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// Corrupt the older page, leaving the newest commit readable.
	corruptMeta(t, path, 1-before.SelectedPageID)

	db, err = Open(path, 0666, nil)
	if err != nil {
		t.Fatalf("expected database to open: %v", err)
	}
	d, err := db.MetaDiagnostics()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	db.Close()

	if d.Reason != MetaSelectionNewest || d.Fallback {
		t.Fatalf("expected newest-meta-page without fallback, got %v", d)
	}
	if d.SelectedTxID != before.SelectedTxID || d.SelectedPageID != before.SelectedPageID {
		t.Fatalf("expected the same newest commit as before, got %v (before %v)", d, before)
	}
}

// TestMetaDiagnostics_BothInvalid verifies that a database whose two meta pages
// are invalid returns ErrInvalid together with the per-page diagnostics.
func TestMetaDiagnostics_BothInvalid(t *testing.T) {
	path := metaTempfile(t)
	defer os.Remove(path)

	db, err := Open(path, 0666, nil)
	if err != nil {
		t.Fatal(err)
	}
	commitN(t, db, 1)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	corruptMeta(t, path, 0)
	corruptMeta(t, path, 1)

	// Offline diagnosis returns ErrInvalid and still describes both pages.
	d, err := DiagnoseMeta(path, nil)
	if err != ErrInvalid {
		t.Fatalf("expected ErrInvalid, got %v", err)
	}
	if d == nil {
		t.Fatal("expected diagnostics alongside the error")
	}
	if d.Meta0.Valid || d.Meta1.Valid {
		t.Fatalf("expected both pages invalid: %v", d)
	}
	if d.Reason != MetaSelectionNone || d.SelectedPageID != -1 {
		t.Fatalf("expected no selection, got %v", d)
	}
	if d.Meta0.Err == nil || d.Meta1.Err == nil {
		t.Fatalf("expected validation errors recorded: %v", d)
	}

	// The database itself cannot be opened; Open reports the first meta page's
	// validation error.
	if _, err := Open(path, 0666, nil); err == nil {
		t.Fatal("expected Open to fail")
	} else if err != ErrInvalid && err != ErrChecksum && err != ErrVersionMismatch {
		t.Fatalf("unexpected Open error: %v", err)
	}
}

// TestMetaDiagnostics_ReadOnly verifies that repeated checks on a read-only
// database return the same selection and never modify the file.
func TestMetaDiagnostics_ReadOnly(t *testing.T) {
	path := metaTempfile(t)
	defer os.Remove(path)

	db, err := Open(path, 0666, nil)
	if err != nil {
		t.Fatal(err)
	}
	commitN(t, db, 2)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	before := fileHash(t, path)

	ro, err := Open(path, 0666, &Options{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	first, err := ro.MetaDiagnostics()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		got, err := ro.MetaDiagnostics()
		if err != nil {
			t.Fatal(err)
		}
		if got.SelectedPageID != first.SelectedPageID || got.SelectedTxID != first.SelectedTxID ||
			got.Reason != first.Reason || got.Fallback != first.Fallback {
			t.Fatalf("selection changed: %v vs %v", got, first)
		}
	}

	// Offline diagnosis under its own shared lock agrees.
	off, err := DiagnoseMeta(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if off.SelectedPageID != first.SelectedPageID || off.SelectedTxID != first.SelectedTxID {
		t.Fatalf("offline diagnosis disagrees: %v vs %v", off, first)
	}
	if err := ro.Close(); err != nil {
		t.Fatal(err)
	}

	// Neither the open check nor the offline check may rewrite the file.
	if after := fileHash(t, path); !bytes.Equal(before[:], after[:]) {
		t.Fatal("diagnostics modified the database file")
	}
}

// TestDiagnoseMeta_DoesNotCreate verifies that diagnosis of a missing file does
// not create it.
func TestDiagnoseMeta_DoesNotCreate(t *testing.T) {
	path := metaTempfile(t)
	os.Remove(path)

	if _, err := DiagnoseMeta(path, nil); err == nil {
		t.Fatal("expected error for missing file")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("diagnosis created the file: %v", err)
	}
}

// TestDiagnoseMeta_Garbage verifies that a file which is not a Bolt database is
// reported as ErrInvalid with both pages marked invalid.
func TestDiagnoseMeta_Garbage(t *testing.T) {
	path := metaTempfile(t)
	defer os.Remove(path)
	if err := ioutil.WriteFile(path, bytes.Repeat([]byte("not a database"), 4096), 0666); err != nil {
		t.Fatal(err)
	}

	d, err := DiagnoseMeta(path, nil)
	if err != ErrInvalid {
		t.Fatalf("expected ErrInvalid, got %v", err)
	}
	if d == nil || d.Meta0.Valid || d.Meta1.Valid {
		t.Fatalf("unexpected diagnostics: %v", d)
	}
}
