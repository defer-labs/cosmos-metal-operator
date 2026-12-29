package cosmosdb

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/opt"
	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/encoding/protowire"
)

// Backend identifies the Cosmos SDK application database backend.
type Backend string

const (
	BackendPebbleDB  Backend = "pebbledb"
	BackendGoLevelDB Backend = "goleveldb"

	// ApplicationDBName is the Cosmos SDK rootmulti database directory name under DATA_DIR.
	ApplicationDBName = "application.db"

	// LatestVersionKey is the key written by cosmossdk.io/store/rootmulti for the committed height.
	LatestVersionKey = "s/latest"
)

var (
	// ErrDatabaseLocked indicates another process currently holds a write lock on the database.
	ErrDatabaseLocked = errors.New("database is locked by another process")

	// ErrLockFileMissing indicates the backend LOCK file is absent on disk, so writer
	// exclusion cannot be verified safely on a read-only mount.
	ErrLockFileMissing = errors.New("database LOCK file missing")

	// ErrLatestVersionNotFound indicates the s/latest key is absent from application.db.
	ErrLatestVersionNotFound = errors.New("s/latest key not found in application.db")

	// ErrUnsupportedBackend indicates an unknown or unsupported DB backend.
	ErrUnsupportedBackend = errors.New("unsupported database backend")
)

// ReadApplicationHeight opens <dataDir>/application.db strictly read-only (safe on
// readOnly: true Kubernetes mounts) and returns the latest committed application height.
func ReadApplicationHeight(dataDir string, backend Backend) (int64, error) {
	dbPath := filepath.Join(dataDir, ApplicationDBName)
	fi, err := os.Stat(dbPath)
	if err != nil {
		return 0, fmt.Errorf("stat %s: %w", dbPath, err)
	}
	if !fi.IsDir() {
		return 0, fmt.Errorf("%s is not a directory", dbPath)
	}

	var raw []byte
	switch backend {
	case BackendPebbleDB:
		raw, err = readKeyPebbleRO(dbPath, []byte(LatestVersionKey))
	case BackendGoLevelDB:
		raw, err = readKeyGoLevelDBRO(dbPath, []byte(LatestVersionKey))
	default:
		return 0, fmt.Errorf("%w: %q", ErrUnsupportedBackend, backend)
	}
	if err != nil {
		return 0, err
	}

	height, err := DecodeStdInt64(raw)
	if err != nil {
		return 0, fmt.Errorf("decode %s: %w", LatestVersionKey, err)
	}
	if height < 0 {
		return 0, fmt.Errorf("invalid negative application height: %d", height)
	}
	return height, nil
}

// DecodeStdInt64 decodes the protobuf Int64Value wire format used by
// cosmossdk.io/store/rootmulti (gogotypes.StdInt64Marshal).
func DecodeStdInt64(data []byte) (int64, error) {
	if len(data) == 0 {
		return 0, nil
	}
	var val int64
	b := data
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return 0, fmt.Errorf("invalid protobuf tag: %w", protowire.ParseError(n))
		}
		b = b[n:]
		if num == 1 && typ == protowire.VarintType {
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return 0, fmt.Errorf("invalid int64 varint: %w", protowire.ParseError(m))
			}
			val = int64(v)
			b = b[m:]
			continue
		}
		m := protowire.ConsumeFieldValue(num, typ, b)
		if m < 0 {
			return 0, fmt.Errorf("invalid field %d: %w", num, protowire.ParseError(m))
		}
		b = b[m:]
	}
	return val, nil
}

// EncodeStdInt64 encodes an int64 in the protobuf Int64Value wire format
// matching gogotypes.StdInt64Marshal (used in tests and fixtures).
func EncodeStdInt64(v int64) []byte {
	if v == 0 {
		return nil
	}
	var b []byte
	b = protowire.AppendTag(b, 1, protowire.VarintType)
	b = protowire.AppendVarint(b, uint64(v))
	return b
}

func readKeyPebbleRO(dbPath string, key []byte) ([]byte, error) {
	opts := &pebble.Options{
		FS:       &readOnlyPebbleFS{FS: vfs.Default},
		ReadOnly: true,
		Logger:   noopPebbleLogger{},
	}
	db, err := pebble.Open(dbPath, opts)
	if err != nil {
		if errors.Is(err, ErrDatabaseLocked) || errors.Is(err, ErrLockFileMissing) {
			return nil, err
		}
		return nil, fmt.Errorf("open pebble read-only %s: %w", dbPath, err)
	}
	defer db.Close()

	val, closer, err := db.Get(key)
	if err != nil {
		if errors.Is(err, pebble.ErrNotFound) {
			return nil, ErrLatestVersionNotFound
		}
		return nil, fmt.Errorf("pebble get %q: %w", string(key), err)
	}
	defer closer.Close()

	out := make([]byte, len(val))
	copy(out, val)
	return out, nil
}

func readKeyGoLevelDBRO(dbPath string, key []byte) ([]byte, error) {
	// Check LOCK file existence first: syndtr/goleveldb falls back to O_CREATE
	// if LOCK is absent, which fails with EROFS on a read-only mount.
	lockPath := filepath.Join(dbPath, "LOCK")
	if _, err := os.Stat(lockPath); errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("%w: %s", ErrLockFileMissing, lockPath)
	}

	db, err := leveldb.OpenFile(dbPath, &opt.Options{
		ReadOnly:       true,
		ErrorIfMissing: true,
	})
	if err != nil {
		if errors.Is(err, syscall.EAGAIN) || errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, fmt.Errorf("%w: %v", ErrDatabaseLocked, err)
		}
		return nil, fmt.Errorf("open goleveldb read-only %s: %w", dbPath, err)
	}
	defer db.Close()

	val, err := db.Get(key, nil)
	if err != nil {
		if errors.Is(err, leveldb.ErrNotFound) {
			return nil, ErrLatestVersionNotFound
		}
		return nil, fmt.Errorf("goleveldb get %q: %w", string(key), err)
	}
	return val, nil
}

// readOnlyPebbleFS wraps vfs.FS so Pebble can open a database on a kernel-enforced
// read-only mount without attempting os.Create("LOCK") or any other filesystem write.
type readOnlyPebbleFS struct {
	vfs.FS
}

func (r *readOnlyPebbleFS) Create(string) (vfs.File, error) { return nil, syscall.EROFS }
func (r *readOnlyPebbleFS) Link(string, string) error       { return syscall.EROFS }
func (r *readOnlyPebbleFS) OpenReadWrite(string, ...vfs.OpenOption) (vfs.File, error) {
	return nil, syscall.EROFS
}
func (r *readOnlyPebbleFS) Remove(string) error         { return syscall.EROFS }
func (r *readOnlyPebbleFS) RemoveAll(string) error      { return syscall.EROFS }
func (r *readOnlyPebbleFS) Rename(string, string) error { return syscall.EROFS }
func (r *readOnlyPebbleFS) ReuseForWrite(string, string) (vfs.File, error) {
	return nil, syscall.EROFS
}
func (r *readOnlyPebbleFS) MkdirAll(string, os.FileMode) error { return syscall.EROFS }

// Lock acquires a non-blocking shared POSIX fcntl read lock (F_RDLCK) on an existing
// LOCK file opened O_RDONLY. This succeeds on readOnly: true mounts while still
// detecting any active Pebble writer holding F_WRLCK.
func (r *readOnlyPebbleFS) Lock(name string) (io.Closer, error) {
	f, err := os.OpenFile(name, os.O_RDONLY, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: %s", ErrLockFileMissing, name)
		}
		return nil, err
	}

	spec := unix.Flock_t{
		Type:   unix.F_RDLCK,
		Whence: io.SeekStart,
		Start:  0,
		Len:    0,
	}
	if err := unix.FcntlFlock(f.Fd(), unix.F_SETLK, &spec); err != nil {
		_ = f.Close()
		if errors.Is(err, unix.EAGAIN) || errors.Is(err, unix.EACCES) {
			return nil, fmt.Errorf("%w: %s", ErrDatabaseLocked, name)
		}
		return nil, fmt.Errorf("acquire shared lock on %s: %w", name, err)
	}
	return f, nil
}

type noopPebbleLogger struct{}

func (noopPebbleLogger) Infof(string, ...interface{})  {}
func (noopPebbleLogger) Errorf(string, ...interface{}) {}
func (noopPebbleLogger) Fatalf(string, ...interface{}) {}
