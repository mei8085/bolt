package bolt

import (
	"sync"
	"time"
)

// BatchOnce calls fn as part of a coalesced batch, similar to Batch, but in
// a non-replaying mode: every submitted function is invoked exactly once and
// each request is committed or rolled back in its own transaction.
//
// Concurrent BatchOnce calls are opportunistically combined into one batch
// group using the same DB.MaxBatchSize and DB.MaxBatchDelay limits as Batch.
// The group is only a scheduling coalescing mechanism; unlike Batch, the
// requests do not share a single transaction and the batch runner never
// re-executes a callback.
//
// Failure isolation and notifications:
//
//   - If fn returns an error or panics, only that request's transaction is
//     rolled back. Its modifications are never published and the caller of
//     that BatchOnce call receives the error (a recovered panic is returned
//     as an error instead of crashing the batch runner).
//
//   - Every other request in the same coalesced batch runs in its own
//     transaction and is committed independently. A successful return from
//     BatchOnce means that request's transaction committed durably, so the
//     written data is visible to new transactions and remains visible after
//     the database is closed and reopened.
//
//   - A caller only receives nil after its own transaction has committed
//     successfully. A callback failure, a rollback, or a commit (for example
//     disk I/O) error is always reported to that caller; a rolled-back group
//     can therefore never produce a false success notification.
//
// Because each logical callback executes at most once, callbacks may perform
// non-idempotent external actions (sending a message, incrementing an external
// counter, calling another service) without risking duplication when another
// request in the same batch fails.
//
// Read-only transactions keep their own snapshot version regardless of the
// commits made by concurrently running BatchOnce groups; Bolt's multi-version
// concurrency control and mmap reference counting ensure that a long-running
// reader continues to see the database version it started with.
//
// The original Batch method, including its callback replay behavior and its
// idempotency requirement, is unchanged and remains available. BatchNoReplay
// is an explicit synonym for BatchOnce.
func (db *DB) BatchOnce(fn func(*Tx) error) error {
	errCh := make(chan error, 1)

	db.batchOnceMu.Lock()
	if db.batchOnce == nil || len(db.batchOnce.calls) >= db.MaxBatchSize {
		// There is no existing batch, or the existing batch is full; start
		// a new one.
		db.batchOnce = &batchOnce{db: db}
		db.batchOnce.timer = time.AfterFunc(db.MaxBatchDelay, db.batchOnce.trigger)
	}
	db.batchOnce.calls = append(db.batchOnce.calls, call{fn: fn, err: errCh})
	if len(db.batchOnce.calls) >= db.MaxBatchSize {
		// Wake up the batch, it is ready to run.
		go db.batchOnce.trigger()
	}
	db.batchOnceMu.Unlock()

	// Each request gets exactly one result, produced by the batch runner.
	return <-errCh
}

// BatchNoReplay is an explicit synonym for BatchOnce: the coalesced batch
// write mode in which every logical callback is executed at most once and a
// failed request is isolated by rolling back its own transaction.
func (db *DB) BatchNoReplay(fn func(*Tx) error) error {
	return db.BatchOnce(fn)
}

// batchOnce is a coalesced group of BatchOnce requests.
type batchOnce struct {
	db    *DB
	timer *time.Timer
	start sync.Once
	calls []call
}

// trigger runs the batch if it has not already been run.
func (b *batchOnce) trigger() {
	b.start.Do(b.run)
}

// run executes the batch. Each collected callback is invoked exactly once in
// its own managed write transaction, and the outcome of that transaction is
// delivered to the corresponding caller. There is no retry or replay path.
func (b *batchOnce) run() {
	b.db.batchOnceMu.Lock()
	b.timer.Stop()
	// Make sure no new work is added to this batch, but don't break other
	// batches.
	if b.db.batchOnce == b {
		b.db.batchOnce = nil
	}
	// Detach the queue: it is no longer reachable from the DB and no new
	// calls can be appended to it.
	calls := b.calls
	b.db.batchOnceMu.Unlock()

	// Last-resort safety net: an unexpected panic outside the per-call
	// callback guard (for example a strict-mode consistency panic during
	// commit) must not kill the runner goroutine and leave callers waiting
	// forever. Deliver a real error to every caller that has not already
	// received its result. Already answered channels hold their buffered
	// result, so the non-blocking send skips them.
	defer func() {
		if r := recover(); r != nil {
			for _, c := range calls {
				select {
				case c.err <- panicked{reason: r}:
				default:
				}
			}
		}
	}()

	for _, c := range calls {
		// safelyCall converts a callback panic into a returned error so that
		// db.Update rolls back only this request's transaction. The callback
		// itself has now run its single, guaranteed execution.
		err := b.db.Update(func(tx *Tx) error {
			return safelyCall(c.fn, tx)
		})
		// err is the callback error/panic or the transaction commit error;
		// nil means this request's changes were durably committed.
		c.err <- err
	}
}
