package bolt_test

import (
	"os"
	"testing"
	"time"

	"github.com/boltdb/bolt"
)

// Ensure the read-only meta diagnostics can be used through the public API and
// agree between an open database and an offline check.
func TestDB_MetaDiagnostics_Public(t *testing.T) {
	path := tempfile()
	defer os.Remove(path)

	db, err := bolt.Open(path, 0666, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucketIfNotExists([]byte("widgets"))
		if err != nil {
			return err
		}
		return b.Put([]byte("foo"), []byte("bar"))
	}); err != nil {
		t.Fatal(err)
	}

	d, err := db.MetaDiagnostics()
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	if !d.Meta0.Valid || !d.Meta1.Valid {
		t.Fatalf("expected both meta pages valid: %v", d)
	}
	if d.Reason != bolt.MetaSelectionAlternating {
		t.Fatalf("unexpected reason: %s", d.Reason)
	}
	if d.SelectedTxID == 0 || d.Selected().TxID != d.SelectedTxID {
		t.Fatalf("unexpected selection: %v", d)
	}

	// The offline check reports the same decision.
	off, err := bolt.DiagnoseMeta(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	if off.SelectedPageID != d.SelectedPageID || off.SelectedTxID != d.SelectedTxID {
		t.Fatalf("offline diagnosis disagrees: %v vs %v", off, d)
	}
}

// Ensure a MetaDiagnoser holds a single read-only lock so repeated checks see
// one stable selection.
func TestMetaDiagnoser_StableSelection(t *testing.T) {
	path := tempfile()
	defer os.Remove(path)

	db, err := bolt.Open(path, 0666, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte("widgets"))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	d, err := bolt.OpenMetaDiagnoser(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	first, err := d.Diagnostics()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		got, err := d.Diagnostics()
		if err != nil {
			t.Fatal(err)
		}
		if got.SelectedPageID != first.SelectedPageID || got.SelectedTxID != first.SelectedTxID ||
			got.Reason != first.Reason {
			t.Fatalf("selection changed under one lock: %v vs %v", got, first)
		}
	}

	// While the shared lock is held a writable open must time out.
	if _, err := bolt.Open(path, 0666, &bolt.Options{Timeout: 100 * time.Millisecond}); err != bolt.ErrTimeout {
		t.Fatalf("expected ErrTimeout while diagnosed, got %v", err)
	}

	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	// Closing twice is safe.
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	// A closed diagnoser reports the database as not open.
	if _, err := d.Diagnostics(); err != bolt.ErrDatabaseNotOpen {
		t.Fatalf("expected ErrDatabaseNotOpen after Close, got %v", err)
	}
}

// Ensure diagnosing a database held open for writing does not block forever and
// returns ErrTimeout once the configured timeout expires.
func TestDiagnoseMeta_Timeout(t *testing.T) {
	path := tempfile()
	defer os.Remove(path)

	db, err := bolt.Open(path, 0666, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	start := time.Now()
	_, err = bolt.DiagnoseMeta(path, &bolt.Options{Timeout: 100 * time.Millisecond})
	if err != bolt.ErrTimeout {
		t.Fatalf("expected ErrTimeout, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("diagnosis blocked for too long: %v", elapsed)
	}
}
