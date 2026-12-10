package bolt

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"unsafe"
)

// backupCopyChunkSize is the maximum number of snapshot bytes copied in a
// single read/write iteration. Checking the context between chunks keeps a
// canceled backup responsive even for very large databases.
const backupCopyChunkSize = 1 << 20 // 1 MiB

// writeSnapshot writes the transaction's consistent snapshot to w.
//
// The bytes produced are exactly the same snapshot that Tx.WriteTo writes:
// two synthesized meta pages describing this transaction's view (the second
// meta page carries the previous transaction id so that either meta page is
// valid when the copy is opened) followed by the data pages as laid out in
// the source file up to tx.Size(). The snapshot is anchored by the read
// transaction that created it, so concurrent writer transactions may commit
// new pages while the copy is in progress without affecting the bytes written
// here.
//
// Unlike Tx.WriteTo, the copy is performed in bounded chunks and ctx is
// checked between chunks. If ctx is canceled (or its deadline expires) the
// copy stops and the context error is returned without wrapping.
func (tx *Tx) writeSnapshot(ctx context.Context, w io.Writer) (n int64, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err = ctx.Err(); err != nil {
		return 0, err
	}
	if tx.db == nil {
		return 0, ErrTxClosed
	}

	// Attempt to open reader with WriteFlag.
	f, err := os.OpenFile(tx.db.path, os.O_RDONLY|tx.WriteFlag, 0)
	if err != nil {
		return 0, err
	}
	defer func() { _ = f.Close() }()

	// Generate a meta page. We use the same page data for both meta pages.
	buf := make([]byte, tx.db.pageSize)
	page := (*page)(unsafe.Pointer(&buf[0]))
	page.flags = metaPageFlag
	*page.meta() = *tx.meta

	// Write meta 0.
	page.id = 0
	page.meta().checksum = page.meta().sum64()
	nn, err := w.Write(buf)
	n += int64(nn)
	if err != nil {
		return n, fmt.Errorf("meta 0 copy: %s", err)
	}

	// Write meta 1 with a lower transaction id.
	page.id = 1
	page.meta().txid -= 1
	page.meta().checksum = page.meta().sum64()
	nn, err = w.Write(buf)
	n += int64(nn)
	if err != nil {
		return n, fmt.Errorf("meta 1 copy: %s", err)
	}

	// Stop promptly if the context was canceled while the meta pages were
	// being written.
	if err = ctx.Err(); err != nil {
		return n, err
	}

	// Move past the meta pages in the file.
	if _, err = f.Seek(int64(tx.db.pageSize*2), os.SEEK_SET); err != nil {
		return n, fmt.Errorf("seek: %s", err)
	}

	// Copy data pages in chunks so cancellation is observed without waiting
	// for the whole database to be copied.
	dataSize := tx.Size() - int64(tx.db.pageSize*2)
	if dataSize < 0 {
		return n, fmt.Errorf("invalid transaction size: %d", tx.Size())
	}

	chunk := make([]byte, backupCopyChunkSize)
	var copied int64
	for copied < dataSize {
		if err = ctx.Err(); err != nil {
			return n, err
		}

		want := dataSize - copied
		if want > int64(len(chunk)) {
			want = int64(len(chunk))
		}

		nr, readErr := f.Read(chunk[:want])
		if nr > 0 {
			nw, writeErr := w.Write(chunk[:nr])
			n += int64(nw)
			if writeErr != nil {
				return n, writeErr
			}
			if nw != nr {
				return n, io.ErrShortWrite
			}
			copied += int64(nr)
		}

		if readErr != nil {
			if readErr == io.EOF {
				// The source file ended before the snapshot range was fully
				// copied. io.CopyN would report this as a short write.
				if copied < dataSize {
					return n, io.ErrShortWrite
				}
				break
			}
			return n, readErr
		}
	}

	return n, f.Close()
}

// Backup publishes a consistent snapshot of the transaction to the file at
// path atomically and cancellably.
//
// The snapshot is exactly the view of this transaction: the bytes produced
// are anchored to tx and are not affected by commits made by other writer
// transactions while the backup runs.
//
// The database is first copied into a uniquely named temporary file located
// in the same directory as path. Only after the full snapshot has been copied
// and synced is the temporary file renamed over path, which is an atomic
// replacement on POSIX systems. Consequently:
//
//   - A successful Backup leaves path openable as the complete new backup.
//   - If ctx is canceled, or if any copy/sync/write step fails, the temporary
//     file is removed and path (and therefore any previously existing backup
//     at path) is left untouched and remains openable as the complete old
//     backup.
//   - A reader opening path concurrently either sees the previous complete
//     backup or the new complete backup, never a partially written database.
//
// The file at path is created with mode (defaulting to 0600 when omitted),
// subject to the process umask, as with os.OpenFile. The context is checked
// between copy chunks; canceling it returns the context error (typically
// context.Canceled) without publishing anything.
//
// The transaction remains the caller's responsibility: pass an open
// read-only transaction (for example from DB.Begin(false) or inside
// DB.View) and roll it back after Backup returns.
func (tx *Tx) Backup(ctx context.Context, path string, modes ...os.FileMode) error {
	mode := os.FileMode(0600)
	if len(modes) > 0 {
		mode = modes[0]
	}
	if tx == nil || tx.db == nil {
		return ErrTxClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if path == "" {
		return fmt.Errorf("bolt: backup path must not be empty")
	}

	dir := filepath.Dir(path)
	tmp, tmpPath, err := createBackupTempFile(dir, mode)
	if err != nil {
		return err
	}

	// published is set only after the atomic rename has succeeded. Until
	// then the temporary file is owned by this call and must be removed.
	published := false
	defer func() {
		if !published {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	// Copy the transaction snapshot into the staging file.
	if _, err := tx.writeSnapshot(ctx, tmp); err != nil {
		return err
	}

	// Do not publish if cancellation was requested at the very end of the
	// copy; the deferred cleanup removes the complete staging file and the
	// existing backup at path is preserved.
	if err := ctx.Err(); err != nil {
		return err
	}

	// Durably persist the complete staging file before publishing it.
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("bolt: sync backup temporary file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("bolt: close backup temporary file: %w", err)
	}

	// Atomically publish the complete backup at the requested path.
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("bolt: publish backup %q: %w", path, err)
	}

	// Best-effort persistence of the directory entry so the rename survives
	// a crash. Failures here do not invalidate the published backup.
	syncBackupDirectory(dir)

	published = true
	return nil
}

// CopyFileContext is the context-aware, atomically publishing equivalent of
// Tx.CopyFile. It is provided for callers that prefer the CopyFile naming.
// See Tx.Backup for the full semantics.
func (tx *Tx) CopyFileContext(ctx context.Context, path string, modes ...os.FileMode) error {
	return tx.Backup(ctx, path, backupMode(modes))
}

// SnapshotBackup is an alias for Tx.Backup emphasizing that the published
// file is the exact snapshot of the initiating transaction.
func (tx *Tx) SnapshotBackup(ctx context.Context, path string, modes ...os.FileMode) error {
	return tx.Backup(ctx, path, backupMode(modes))
}

// PublishBackup is an alias for Tx.Backup.
func (tx *Tx) PublishBackup(ctx context.Context, path string, modes ...os.FileMode) error {
	return tx.Backup(ctx, path, backupMode(modes))
}

// BackupSnapshot is an alias for Tx.Backup.
func (tx *Tx) BackupSnapshot(ctx context.Context, path string, modes ...os.FileMode) error {
	return tx.Backup(ctx, path, backupMode(modes))
}

// BackupFile is a convenience wrapper around Tx.Backup that creates the backup
// file with mode 0600.
func (tx *Tx) BackupFile(ctx context.Context, path string) error {
	return tx.Backup(ctx, path, 0600)
}

// PublishSnapshot is an alias for Tx.Backup.
func (tx *Tx) PublishSnapshot(ctx context.Context, path string, modes ...os.FileMode) error {
	return tx.Backup(ctx, path, backupMode(modes))
}

// CopySnapshot is an alias for Tx.Backup.
func (tx *Tx) CopySnapshot(ctx context.Context, path string, modes ...os.FileMode) error {
	return tx.Backup(ctx, path, backupMode(modes))
}

// backupMode resolves the optional file mode argument, defaulting to 0600.
func backupMode(modes []os.FileMode) os.FileMode {
	if len(modes) > 0 {
		return modes[0]
	}
	return 0600
}

// Backup publishes a consistent snapshot of the database's current committed
// state to path atomically and cancellably.
//
// It is a convenience wrapper that opens a managed read-only transaction and
// calls Tx.Backup. The published backup corresponds exactly to the read
// transaction started by this call. If ctx is canceled or the copy fails, the
// existing file at path is preserved. See Tx.Backup for the semantics and
// for using a caller-owned transaction when the backup must correspond to a
// specific snapshot.
func (db *DB) Backup(ctx context.Context, path string, modes ...os.FileMode) error {
	if db == nil {
		return ErrDatabaseNotOpen
	}
	if ctx == nil {
		ctx = context.Background()
	}
	mode := backupMode(modes)
	return db.View(func(tx *Tx) error {
		return tx.Backup(ctx, path, mode)
	})
}

// SnapshotBackup is an alias for DB.Backup.
func (db *DB) SnapshotBackup(ctx context.Context, path string, modes ...os.FileMode) error {
	return db.Backup(ctx, path, backupMode(modes))
}

// BackupToFile is a convenience wrapper around DB.Backup that creates the
// backup file with mode 0600.
func (db *DB) BackupToFile(ctx context.Context, path string) error {
	return db.Backup(ctx, path, 0600)
}

// BackupFile is a convenience wrapper around DB.Backup that creates the
// backup file with mode 0600.
func (db *DB) BackupFile(ctx context.Context, path string) error {
	return db.Backup(ctx, path, 0600)
}

// createBackupTempFile creates a unique, exclusively-created staging file in
// dir with the requested mode. The file is created with O_EXCL so concurrent
// backup calls never share a staging path, and the mode argument is subject
// to the process umask exactly like a direct os.OpenFile call.
func createBackupTempFile(dir string, mode os.FileMode) (*os.File, string, error) {
	var random [8]byte
	for attempt := 0; attempt < 16; attempt++ {
		if _, err := rand.Read(random[:]); err != nil {
			return nil, "", fmt.Errorf("bolt: generate backup temporary name: %w", err)
		}
		name := filepath.Join(dir, ".bolt-backup-"+hex.EncodeToString(random[:])+".tmp")
		f, err := os.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, mode)
		if err == nil {
			return f, name, nil
		}
		if !os.IsExist(err) {
			return nil, "", fmt.Errorf("bolt: create backup temporary file: %w", err)
		}
	}
	return nil, "", fmt.Errorf("bolt: could not allocate unique backup temporary file in %q", dir)
}

// syncBackupDirectory fsyncs a directory so that a recently renamed backup
// entry is durable. It is best-effort and supported on Unix-like platforms;
// errors are ignored because the rename itself has already published the
// backup and directory sync is only a crash-consistency enhancement.
func syncBackupDirectory(dir string) {
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
}
