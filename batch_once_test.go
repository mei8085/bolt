package bolt_test

import (
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/boltdb/bolt"
)

// errBatchOnceTestFail is the deliberate failure returned by the failing
// request in the batch-once tests.
var errBatchOnceTestFail = errors.New("batch-once-test: deliberate failure")

// openBatchOnceRawDB opens a real bolt database at a fresh temporary path and
// creates the "widgets" bucket. Unlike MustOpenDB it does not delete the file
// on close, so persistence across reopen can be exercised.
func openBatchOnceRawDB(t *testing.T) (*bolt.DB, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "batch-once.db")
	db, err := bolt.Open(path, 0o666, nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if err := db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte("widgets"))
		return err
	}); err != nil {
		t.Fatalf("create bucket: %v", err)
	}
	return db, path
}

// batchOnceGet reads a key from the widgets bucket inside a View and returns
// a copy-safe string value.
func batchOnceGet(t *testing.T, db *bolt.DB, key string) string {
	t.Helper()
	var got string
	if err := db.View(func(tx *bolt.Tx) error {
		if v := tx.Bucket([]byte("widgets")).Get([]byte(key)); v != nil {
			got = string(v)
		}
		return nil
	}); err != nil {
		t.Fatalf("view: %v", err)
	}
	return got
}

// Ensure many concurrent BatchOnce requests in one coalesced group all
// succeed and their writes are visible afterwards.
func TestBatchOnce_BasicConcurrent(t *testing.T) {
	db := MustOpenDB()
	defer db.MustClose()
	if err := db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucket([]byte("widgets"))
		return err
	}); err != nil {
		t.Fatal(err)
	}

	const n = 32
	// Force every request into a single queue group via the size trigger;
	// the long delay ensures the timer never fires first.
	db.MaxBatchSize = n
	db.MaxBatchDelay = time.Hour

	var wg sync.WaitGroup
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = db.BatchOnce(func(tx *bolt.Tx) error {
				return tx.Bucket([]byte("widgets")).Put(u64tob(uint64(i)), []byte("v"))
			})
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("BatchOnce call %d returned error: %v", i, err)
		}
	}

	if err := db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("widgets"))
		for i := 0; i < n; i++ {
			if v := b.Get(u64tob(uint64(i))); v == nil {
				t.Errorf("key %d not found after batch", i)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// Ensure that when one request in a batch fails after performing writes:
//   - every logical callback executes exactly once (no replay);
//   - the failing caller receives the failure and no caller gets a false
//     success;
//   - the failing request's modifications are rolled back;
//   - all other requests commit and remain visible.
func TestBatchOnce_FailureIsolationAndOnceOnly(t *testing.T) {
	db := MustOpenDB()
	defer db.MustClose()
	if err := db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucket([]byte("widgets"))
		return err
	}); err != nil {
		t.Fatal(err)
	}

	const n = 16
	const failIdx = 7
	db.MaxBatchSize = n
	db.MaxBatchDelay = time.Hour

	var calls [n]int32
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = db.BatchOnce(func(tx *bolt.Tx) error {
				// Count the single logical execution of this callback.
				atomic.AddInt32(&calls[i], 1)

				b := tx.Bucket([]byte("widgets"))
				key := u64tob(uint64(1000 + i))
				if err := b.Put(key, []byte(fmt.Sprintf("val-%d", i))); err != nil {
					return err
				}
				if i == failIdx {
					// The callback performed a write above, then fails.
					return errBatchOnceTestFail
				}
				return nil
			})
		}(i)
	}
	wg.Wait()

	// Notifications must match the real per-request outcomes.
	for i, err := range errs {
		switch {
		case i == failIdx:
			if !errors.Is(err, errBatchOnceTestFail) {
				t.Fatalf("failing call %d error = %v, want %v", i, err, errBatchOnceTestFail)
			}
		case err != nil:
			t.Fatalf("surviving call %d unexpectedly failed: %v", i, err)
		}
	}

	// Each logical callback ran at most (and exactly) once.
	var total int32
	for i := 0; i < n; i++ {
		got := atomic.LoadInt32(&calls[i])
		total += got
		if got != 1 {
			t.Fatalf("callback %d executed %d times, want exactly 1", i, got)
		}
	}
	if total != n {
		t.Fatalf("total callback executions = %d, want %d (no replay)", total, n)
	}

	// Database state: failed request's writes are absent, survivors present.
	if err := db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("widgets"))
		for i := 0; i < n; i++ {
			key := u64tob(uint64(1000 + i))
			v := b.Get(key)
			if i == failIdx {
				if v != nil {
					t.Errorf("failed request key %d was published: %q", 1000+i, v)
				}
				continue
			}
			want := []byte(fmt.Sprintf("val-%d", i))
			if string(v) != string(want) {
				t.Errorf("surviving key %d value = %q, want %q", 1000+i, v, want)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// Ensure a panicking callback is captured as an error for that caller, runs
// exactly once, its writes roll back, the rest of the group commits, and the
// batch runner keeps serving subsequent requests.
func TestBatchOnce_PanicCapturedOnce(t *testing.T) {
	db := MustOpenDB()
	defer db.MustClose()
	if err := db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucket([]byte("widgets"))
		return err
	}); err != nil {
		t.Fatal(err)
	}

	const n = 8
	const panicIdx = 3
	const panicMarker = "batch-once-panic-marker"
	db.MaxBatchSize = n
	db.MaxBatchDelay = time.Hour

	var calls [n]int32
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = db.BatchOnce(func(tx *bolt.Tx) error {
				atomic.AddInt32(&calls[i], 1)
				if err := tx.Bucket([]byte("widgets")).Put(u64tob(uint64(3000+i)), []byte("x")); err != nil {
					return err
				}
				if i == panicIdx {
					panic(panicMarker)
				}
				return nil
			})
		}(i)
	}
	wg.Wait()

	if errs[panicIdx] == nil || !strings.Contains(errs[panicIdx].Error(), panicMarker) {
		t.Fatalf("panicking caller error = %v, want error containing %q", errs[panicIdx], panicMarker)
	}
	for i, err := range errs {
		if i != panicIdx && err != nil {
			t.Fatalf("non-panicking call %d returned error: %v", i, err)
		}
	}
	for i := 0; i < n; i++ {
		if got := atomic.LoadInt32(&calls[i]); got != 1 {
			t.Fatalf("callback %d executed %d times, want exactly 1", i, got)
		}
	}

	if err := db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("widgets"))
		if v := b.Get(u64tob(uint64(3000 + panicIdx))); v != nil {
			t.Errorf("panicking request key was published: %q", v)
		}
		for i := 0; i < n; i++ {
			if i == panicIdx {
				continue
			}
			if v := b.Get(u64tob(uint64(3000 + i))); v == nil {
				t.Errorf("surviving key %d missing", 3000+i)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// The runner goroutine must have survived the panic and still serve.
	db.MaxBatchSize = 1
	db.MaxBatchDelay = time.Hour
	if err := db.BatchOnce(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte("widgets")).Put([]byte("after-panic"), []byte("ok"))
	}); err != nil {
		t.Fatalf("BatchOnce after panic failed: %v", err)
	}
	if got := batchOnceGet(t, db.DB, "after-panic"); got != "ok" {
		t.Fatalf("post-panic write value = %q, want ok", got)
	}
}

// Ensure successful requests from a mixed batch are durable across a full
// close/reopen, while the failed request stays absent.
func TestBatchOnce_DurableAcrossReopen(t *testing.T) {
	db, path := openBatchOnceRawDB(t)

	const n = 10
	const failIdx = 4
	db.MaxBatchSize = n
	db.MaxBatchDelay = time.Hour

	var wg sync.WaitGroup
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = db.BatchOnce(func(tx *bolt.Tx) error {
				b := tx.Bucket([]byte("widgets"))
				if err := b.Put(u64tob(uint64(2000+i)), []byte(fmt.Sprintf("durable-%d", i))); err != nil {
					return err
				}
				if i == failIdx {
					return errBatchOnceTestFail
				}
				return nil
			})
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if i == failIdx {
			if !errors.Is(err, errBatchOnceTestFail) {
				t.Fatalf("failing call error = %v", err)
			}
		} else if err != nil {
			t.Fatalf("surviving call %d: %v", i, err)
		}
	}

	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// Reopen and verify the persistent state.
	db2, err := bolt.Open(path, 0o666, nil)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer db2.Close()

	if err := db2.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("widgets"))
		for i := 0; i < n; i++ {
			v := b.Get(u64tob(uint64(2000 + i)))
			switch {
			case i == failIdx:
				if v != nil {
					t.Errorf("failed key %d survived reopen: %q", 2000+i, v)
				}
			case string(v) != fmt.Sprintf("durable-%d", i):
				t.Errorf("key %d after reopen = %q, want durable-%d", 2000+i, v, i)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// The new mode must keep working on the reopened database.
	if err := db2.BatchOnce(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte("widgets")).Put([]byte("reopened"), []byte("yes"))
	}); err != nil {
		t.Fatalf("BatchOnce on reopened db: %v", err)
	}
	if err := db2.View(func(tx *bolt.Tx) error {
		if v := tx.Bucket([]byte("widgets")).Get([]byte("reopened")); string(v) != "yes" {
			t.Fatalf("reopened write = %q, want yes", v)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// Ensure long-running read transactions keep their own snapshot versions
// while BatchOnce groups commit newer versions concurrently.
func TestBatchOnce_ReadSnapshotsKeepVersions(t *testing.T) {
	// Use a large initial mmap so the many independent per-request commits
	// below never exhaust the mapping and trigger a remap. Bolt cannot remap
	// while a read transaction holds the mmap read lock; the pinned snapshots
	// are the subject of this test, so they must stay open across the commits.
	path := filepath.Join(t.TempDir(), "snapshots.db")
	db, err := bolt.Open(path, 0o666, &bolt.Options{InitialMmapSize: 64 << 20})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	if err := db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucket([]byte("snap"))
		return err
	}); err != nil {
		t.Fatal(err)
	}
	mustPut := func(k, v string) {
		t.Helper()
		if err := db.Update(func(tx *bolt.Tx) error {
			return tx.Bucket([]byte("snap")).Put([]byte(k), []byte(v))
		}); err != nil {
			t.Fatal(err)
		}
	}
	mustPut("ver", "v0")

	// Snapshot A is pinned at version v0.
	snapA, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	defer snapA.Rollback()
	if v := snapA.Bucket([]byte("snap")).Get([]byte("ver")); string(v) != "v0" {
		t.Fatalf("snapshot A initial ver = %q, want v0", v)
	}

	// Group 1: advance ver to v1 and add keys a0..a9.
	db.MaxBatchSize = 11
	db.MaxBatchDelay = time.Hour
	runGroup := func(n int, fn func(i int, tx *bolt.Tx) error) []error {
		t.Helper()
		errs := make([]error, n)
		var wg sync.WaitGroup
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				errs[i] = db.BatchOnce(func(tx *bolt.Tx) error { return fn(i, tx) })
			}(i)
		}
		wg.Wait()
		return errs
	}

	errs := runGroup(11, func(i int, tx *bolt.Tx) error {
		b := tx.Bucket([]byte("snap"))
		if i == 0 {
			return b.Put([]byte("ver"), []byte("v1"))
		}
		return b.Put([]byte(fmt.Sprintf("a%d", i-1)), []byte("a"))
	})
	for i, err := range errs {
		if err != nil {
			t.Fatalf("group1 call %d: %v", i, err)
		}
	}

	// Snapshot B starts after group 1: it sees v1 and the a-keys.
	snapB, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	defer snapB.Rollback()
	if v := snapB.Bucket([]byte("snap")).Get([]byte("ver")); string(v) != "v1" {
		t.Fatalf("snapshot B ver = %q, want v1", v)
	}

	// Group 2: advance ver to v2 and add keys b0..b3.
	db.MaxBatchSize = 5
	errs = runGroup(5, func(i int, tx *bolt.Tx) error {
		b := tx.Bucket([]byte("snap"))
		if i == 0 {
			return b.Put([]byte("ver"), []byte("v2"))
		}
		return b.Put([]byte(fmt.Sprintf("b%d", i-1)), []byte("b"))
	})
	for i, err := range errs {
		if err != nil {
			t.Fatalf("group2 call %d: %v", i, err)
		}
	}

	// Snapshot A must still see v0 and none of the later keys.
	bA := snapA.Bucket([]byte("snap"))
	if v := bA.Get([]byte("ver")); string(v) != "v0" {
		t.Errorf("snapshot A ver changed to %q, want v0", v)
	}
	for i := 0; i < 10; i++ {
		if v := bA.Get([]byte(fmt.Sprintf("a%d", i))); v != nil {
			t.Errorf("snapshot A sees group1 key a%d=%q", i, v)
		}
		if v := bA.Get([]byte(fmt.Sprintf("b%d", i))); v != nil {
			t.Errorf("snapshot A sees group2 key b%d=%q", i, v)
		}
	}

	// Snapshot B must still see v1 and the a-keys, but not group 2 b-keys.
	bB := snapB.Bucket([]byte("snap"))
	if v := bB.Get([]byte("ver")); string(v) != "v1" {
		t.Errorf("snapshot B ver changed to %q, want v1", v)
	}
	for i := 0; i < 10; i++ {
		if i < 10 {
			if v := bB.Get([]byte(fmt.Sprintf("a%d", i))); string(v) != "a" {
				t.Errorf("snapshot B missing/wrong a%d = %q", i, v)
			}
		}
		if i < 4 {
			if v := bB.Get([]byte(fmt.Sprintf("b%d", i))); v != nil {
				t.Errorf("snapshot B sees group2 key b%d=%q", i, v)
			}
		}
	}

	// A fresh transaction sees the latest version.
	if err := db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("snap"))
		if v := b.Get([]byte("ver")); string(v) != "v2" {
			t.Errorf("fresh view ver = %q, want v2", v)
		}
		for i := 0; i < 10; i++ {
			if v := b.Get([]byte(fmt.Sprintf("a%d", i))); string(v) != "a" {
				t.Errorf("fresh view a%d = %q", i, v)
			}
		}
		for i := 0; i < 4; i++ {
			if v := b.Get([]byte(fmt.Sprintf("b%d", i))); string(v) != "b" {
				t.Errorf("fresh view b%d = %q", i, v)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	_ = snapA.Rollback()
	_ = snapB.Rollback()
}

// Ensure sequential BatchOnce calls driven by the time delay each execute
// once and commit (covers the timer-triggered single-request path).
func TestBatchOnce_SequentialTimerPath(t *testing.T) {
	db := MustOpenDB()
	defer db.MustClose()
	if err := db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucket([]byte("widgets"))
		return err
	}); err != nil {
		t.Fatal(err)
	}

	db.MaxBatchSize = 1000
	db.MaxBatchDelay = 0 // trigger by time immediately

	for i := 0; i < 20; i++ {
		idx := i
		var execs int32
		err := db.BatchOnce(func(tx *bolt.Tx) error {
			atomic.AddInt32(&execs, 1)
			return tx.Bucket([]byte("widgets")).Put(u64tob(uint64(4000+idx)), []byte("seq"))
		})
		if err != nil {
			t.Fatalf("sequential call %d: %v", i, err)
		}
		if got := atomic.LoadInt32(&execs); got != 1 {
			t.Fatalf("sequential callback %d executions = %d, want 1", i, got)
		}
	}

	if err := db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("widgets"))
		for i := 0; i < 20; i++ {
			if v := b.Get(u64tob(uint64(4000 + i))); string(v) != "seq" {
				t.Errorf("sequential key %d = %q", 4000+i, v)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// Ensure the BatchNoReplay synonym behaves identically to BatchOnce.
func TestBatchOnce_BatchNoReplayAlias(t *testing.T) {
	db := MustOpenDB()
	defer db.MustClose()
	if err := db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucket([]byte("widgets"))
		return err
	}); err != nil {
		t.Fatal(err)
	}

	var execs int32
	err := db.BatchNoReplay(func(tx *bolt.Tx) error {
		atomic.AddInt32(&execs, 1)
		return tx.Bucket([]byte("widgets")).Put([]byte("alias"), []byte("works"))
	})
	if err != nil {
		t.Fatalf("BatchNoReplay: %v", err)
	}
	if got := atomic.LoadInt32(&execs); got != 1 {
		t.Fatalf("alias callback executions = %d, want 1", got)
	}
	if got := batchOnceGet(t, db.DB, "alias"); got != "works" {
		t.Fatalf("alias write = %q", got)
	}
}

// Characterization test: the original Batch mode keeps its replay recovery
// semantics. The deliberately failing callback runs once in the merged attempt
// and once more via the trySolo solo re-run, unlike BatchOnce which runs it
// exactly once. This guards the requirement that the original batch writing
// mode continue to be retained unchanged.
func TestBatch_LegacyReplaySemanticsPreserved(t *testing.T) {
	db := MustOpenDB()
	defer db.MustClose()
	if err := db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucket([]byte("widgets"))
		return err
	}); err != nil {
		t.Fatal(err)
	}

	const n = 4
	const failIdx = 2
	db.MaxBatchSize = n
	db.MaxBatchDelay = time.Hour

	var calls [n]int32
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs[i] = db.Batch(func(tx *bolt.Tx) error {
				atomic.AddInt32(&calls[i], 1)
				if err := tx.Bucket([]byte("widgets")).Put(u64tob(uint64(5000+i)), []byte("legacy")); err != nil {
					return err
				}
				if i == failIdx {
					return errBatchOnceTestFail
				}
				return nil
			})
		}(i)
	}
	wg.Wait()

	if !errors.Is(errs[failIdx], errBatchOnceTestFail) {
		t.Fatalf("legacy Batch failing caller error = %v, want %v", errs[failIdx], errBatchOnceTestFail)
	}
	for i, err := range errs {
		if i != failIdx && err != nil {
			t.Fatalf("legacy Batch survivor %d error: %v", i, err)
		}
	}

	// The failing callback is re-executed solo after the merged failure:
	// this is the replay behavior the new mode removes.
	if got := atomic.LoadInt32(&calls[failIdx]); got != 2 {
		t.Fatalf("legacy Batch failing callback executions = %d, want 2 (replay retained)", got)
	}
	var total int32
	for i := range calls {
		total += atomic.LoadInt32(&calls[i])
	}
	if total <= n {
		t.Fatalf("legacy Batch total executions = %d, want > %d (replay occurred)", total, n)
	}

	if err := db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("widgets"))
		for i := 0; i < n; i++ {
			v := b.Get(u64tob(uint64(5000 + i)))
			if i == failIdx {
				if v != nil {
					t.Errorf("legacy failed key %d published: %q", 5000+i, v)
				}
				continue
			}
			if string(v) != "legacy" {
				t.Errorf("legacy survivor key %d = %q", 5000+i, v)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// Ensure concurrent short-lived read snapshots stay internally consistent
// while BatchOnce writers commit continuously. Each reader observes a single
// transaction version (no torn reads), and every writer receives its own
// result.
func TestBatchOnce_ConcurrentReaders(t *testing.T) {
	db := MustOpenDB()
	defer db.MustClose()
	if err := db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucket([]byte("cw"))
		return err
	}); err != nil {
		t.Fatal(err)
	}

	const writers = 64
	const readers = 8
	const readsPerReader = 200

	// Force all writer requests into one coalesced group via the size trigger.
	db.MaxBatchSize = writers
	db.MaxBatchDelay = time.Hour

	stop := make(chan struct{})
	var readerWG sync.WaitGroup
	var readerErrors int32
	for r := 0; r < readers; r++ {
		readerWG.Add(1)
		go func(r int) {
			defer readerWG.Done()
			for i := 0; i < readsPerReader; i++ {
				select {
				case <-stop:
					return
				default:
				}
				err := db.View(func(tx *bolt.Tx) error {
					b := tx.Bucket([]byte("cw"))
					// The shared seq key is always written as a decimal int.
					if v := b.Get([]byte("seq")); v != nil {
						if _, err := strconv.Atoi(string(v)); err != nil {
							return fmt.Errorf("bad seq value %q: %w", v, err)
						}
					}
					// Every visible key must carry a non-empty value.
					return b.ForEach(func(k, v []byte) error {
						if len(v) == 0 {
							return fmt.Errorf("empty value for key %q", k)
						}
						return nil
					})
				})
				if err != nil {
					atomic.AddInt32(&readerErrors, 1)
					t.Errorf("reader %d iteration %d: %v", r, i, err)
					return
				}
			}
		}(r)
	}

	var writerWG sync.WaitGroup
	errs := make([]error, writers)
	for i := 0; i < writers; i++ {
		writerWG.Add(1)
		go func(i int) {
			defer writerWG.Done()
			errs[i] = db.BatchOnce(func(tx *bolt.Tx) error {
				b := tx.Bucket([]byte("cw"))
				if err := b.Put(u64tob(uint64(7000+i)), []byte(fmt.Sprintf("w-%d", i))); err != nil {
					return err
				}
				return b.Put([]byte("seq"), []byte(fmt.Sprintf("%d", i)))
			})
		}(i)
	}
	writerWG.Wait()
	close(stop)
	readerWG.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("writer %d returned error: %v", i, err)
		}
	}
	if got := atomic.LoadInt32(&readerErrors); got != 0 {
		t.Fatalf("concurrent readers reported %d errors", got)
	}

	if err := db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("cw"))
		for i := 0; i < writers; i++ {
			if v := b.Get(u64tob(uint64(7000 + i))); string(v) != fmt.Sprintf("w-%d", i) {
				t.Errorf("writer key %d = %q, want w-%d", 7000+i, v, i)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
