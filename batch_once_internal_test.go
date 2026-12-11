package bolt

import (
	"errors"
	"path/filepath"
	"testing"
)

// errBatchOnceInjectedWrite is returned by the fault-injecting writeAt.
var errBatchOnceInjectedWrite = errors.New("batch-once-internal: injected write failure")

// TestBatchOnce_CommitFailureReported ensures that when a request's callback
// succeeds but its transaction cannot be written/committed (here the data
// write path fails), BatchOnce delivers the commit error to that caller
// instead of nil. The failed commit must not publish the request's changes,
// and the batch runner must remain usable after restoring the write path.
func TestBatchOnce_CommitFailureReported(t *testing.T) {
	path := filepath.Join(t.TempDir(), "batch-once-commit-fail.db")
	db, err := Open(path, 0o666, nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	if err := db.Update(func(tx *Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte("widgets"))
		return err
	}); err != nil {
		t.Fatalf("create bucket: %v", err)
	}

	// Inject a permanent write failure for the duration of one BatchOnce
	// request. The callback itself returns nil; the failure happens during
	// the commit's dirty-page write.
	realWriteAt := db.ops.writeAt
	db.ops.writeAt = func(b []byte, off int64) (int, error) {
		return 0, errBatchOnceInjectedWrite
	}

	err = db.BatchOnce(func(tx *Tx) error {
		return tx.Bucket([]byte("widgets")).Put([]byte("should-not-commit"), []byte("x"))
	})
	if !errors.Is(err, errBatchOnceInjectedWrite) {
		t.Fatalf("BatchOnce commit failure error = %v, want %v", err, errBatchOnceInjectedWrite)
	}

	// Restore the real write path; the database must still be usable and the
	// failed request's key must not be visible.
	db.ops.writeAt = realWriteAt

	if err := db.View(func(tx *Tx) error {
		if v := tx.Bucket([]byte("widgets")).Get([]byte("should-not-commit")); v != nil {
			t.Fatalf("failed-commit key was published: %q", v)
		}
		return nil
	}); err != nil {
		t.Fatalf("view after failed commit: %v", err)
	}

	if err := db.BatchOnce(func(tx *Tx) error {
		return tx.Bucket([]byte("widgets")).Put([]byte("after-failed-commit"), []byte("ok"))
	}); err != nil {
		t.Fatalf("BatchOnce after commit failure: %v", err)
	}
	if err := db.View(func(tx *Tx) error {
		if v := tx.Bucket([]byte("widgets")).Get([]byte("after-failed-commit")); string(v) != "ok" {
			t.Fatalf("recovery write value = %q, want ok", v)
		}
		return nil
	}); err != nil {
		t.Fatalf("view after recovery: %v", err)
	}
}

// TestBatchOnce_DatabaseClosed reports ErrDatabaseNotOpen instead of a false
// success when the DB is closed before a request can run.
func TestBatchOnce_DatabaseClosed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "batch-once-closed.db")
	db, err := Open(path, 0o666, nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	err = db.BatchOnce(func(tx *Tx) error {
		t.Fatal("callback must not run on a closed database")
		return nil
	})
	if !errors.Is(err, ErrDatabaseNotOpen) {
		t.Fatalf("BatchOnce on closed db error = %v, want ErrDatabaseNotOpen", err)
	}
}
