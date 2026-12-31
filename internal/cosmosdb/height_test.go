package cosmosdb

import (
	"bytes"
	"errors"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/syndtr/goleveldb/leveldb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestEncodeDecodeStdInt64(t *testing.T) {
	cases := []int64{math.MinInt64, -1, 0, 1, 42, 8400000, math.MaxInt64}
	for _, want := range cases {
		enc := EncodeStdInt64(want)
		stdEnc, err := proto.Marshal(wrapperspb.Int64(want))
		if err != nil {
			t.Fatalf("wrapperspb marshal(%d): %v", want, err)
		}
		if !bytes.Equal(enc, stdEnc) {
			t.Fatalf("EncodeStdInt64(%d) = %x, want standard protobuf %x", want, enc, stdEnc)
		}
		got, err := DecodeStdInt64(stdEnc)
		if err != nil {
			t.Fatalf("DecodeStdInt64(%d) unexpected err: %v", want, err)
		}
		if got != want {
			t.Fatalf("DecodeStdInt64 round-trip: got %d, want %d", got, want)
		}
	}
}

func TestReadApplicationHeight_RejectsNegativeHeight(t *testing.T) {
	dataDir := t.TempDir()
	dbPath := filepath.Join(dataDir, ApplicationDBName)

	db, err := pebble.Open(dbPath, &pebble.Options{Logger: noopPebbleLogger{}})
	if err != nil {
		t.Fatal(err)
	}
	negBytes, err := proto.Marshal(wrapperspb.Int64(-1))
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Set([]byte(LatestVersionKey), negBytes, pebble.Sync); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	if _, err := ReadApplicationHeight(dataDir, BackendPebbleDB); err == nil {
		t.Fatalf("expected error for negative application height (-1), got nil")
	}
}

func TestReadApplicationHeight_PebbleDB_ReadOnlyDir(t *testing.T) {
	dataDir := t.TempDir()
	dbPath := filepath.Join(dataDir, ApplicationDBName)

	db, err := pebble.Open(dbPath, &pebble.Options{Logger: noopPebbleLogger{}})
	if err != nil {
		t.Fatalf("open pebble rw: %v", err)
	}
	const wantHeight int64 = 8400123
	if err := db.Set([]byte(LatestVersionKey), EncodeStdInt64(wantHeight), pebble.Sync); err != nil {
		t.Fatalf("pebble set: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("pebble close: %v", err)
	}

	// Make directory and files read-only to simulate a non-writable mount.
	makeReadOnly(t, dbPath)
	t.Cleanup(func() { makeWritable(dbPath) })

	before := snapshotDirMeta(t, dbPath)

	got, err := ReadApplicationHeight(dataDir, BackendPebbleDB)
	if err != nil {
		t.Fatalf("ReadApplicationHeight(pebbledb): %v", err)
	}
	if got != wantHeight {
		t.Fatalf("got height %d, want %d", got, wantHeight)
	}

	after := snapshotDirMeta(t, dbPath)
	if len(before) != len(after) {
		t.Fatalf("directory file count mutated: before=%d after=%d", len(before), len(after))
	}
	for k, v := range before {
		if after[k] != v {
			t.Fatalf("file %s mutated: before=%+v after=%+v", k, v, after[k])
		}
	}

	// Prove that stock Pebble ReadOnly: true WITHOUT our readOnlyPebbleFS shim fails
	// on a non-writable directory because defaultFS.Lock calls os.Create("LOCK").
	if stockDB, err := pebble.Open(dbPath, &pebble.Options{ReadOnly: true, Logger: noopPebbleLogger{}}); err == nil {
		_ = stockDB.Close()
		t.Fatalf("expected stock pebble.Open(ReadOnly: true) to fail on read-only dir, but it succeeded")
	}
}

// TestHelperHoldDBLock is invoked as a subprocess by TestReadApplicationHeight_DetectsLiveWriter
// so POSIX fcntl (per-process) and flock locks are genuinely tested across OS processes.
func TestHelperHoldDBLock(t *testing.T) {
	backend := os.Getenv("TEST_HOLD_LOCK_BACKEND")
	dbPath := os.Getenv("TEST_HOLD_LOCK_PATH")
	readyFile := os.Getenv("TEST_HOLD_LOCK_READY")
	if backend == "" || dbPath == "" || readyFile == "" {
		return
	}

	switch Backend(backend) {
	case BackendPebbleDB:
		db, err := pebble.Open(dbPath, &pebble.Options{Logger: noopPebbleLogger{}})
		if err != nil {
			t.Fatalf("helper pebble open: %v", err)
		}
		defer func() { _ = db.Close() }()
		if err := db.Set([]byte(LatestVersionKey), EncodeStdInt64(100), pebble.Sync); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(readyFile, []byte("ok"), 0o644); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Second)
	case BackendGoLevelDB:
		db, err := leveldb.OpenFile(dbPath, nil)
		if err != nil {
			t.Fatalf("helper goleveldb open: %v", err)
		}
		defer func() { _ = db.Close() }()
		if err := db.Put([]byte(LatestVersionKey), EncodeStdInt64(100), nil); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(readyFile, []byte("ok"), 0o644); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Second)
	}
}

func TestReadApplicationHeight_DetectsLiveWriter(t *testing.T) {
	for _, backend := range []Backend{BackendPebbleDB, BackendGoLevelDB} {
		t.Run(string(backend), func(t *testing.T) {
			dataDir := t.TempDir()
			dbPath := filepath.Join(dataDir, ApplicationDBName)
			readyFile := filepath.Join(t.TempDir(), "ready")

			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestHelperHoldDBLock$")
			cmd.Env = append(os.Environ(),
				"TEST_HOLD_LOCK_BACKEND="+string(backend),
				"TEST_HOLD_LOCK_PATH="+dbPath,
				"TEST_HOLD_LOCK_READY="+readyFile,
			)
			if err := cmd.Start(); err != nil {
				t.Fatalf("start lock holder: %v", err)
			}
			t.Cleanup(func() {
				_ = cmd.Process.Kill()
				_, _ = cmd.Process.Wait()
			})

			deadline := time.Now().Add(5 * time.Second)
			for {
				if _, err := os.Stat(readyFile); err == nil {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("timed out waiting for lock holder subprocess")
				}
				time.Sleep(25 * time.Millisecond)
			}

			_, err := ReadApplicationHeight(dataDir, backend)
			if !errors.Is(err, ErrDatabaseLocked) {
				t.Fatalf("expected ErrDatabaseLocked while writer is active, got %v", err)
			}
		})
	}
}

func TestReadApplicationHeight_GoLevelDB_ReadOnlyDir(t *testing.T) {
	dataDir := t.TempDir()
	dbPath := filepath.Join(dataDir, ApplicationDBName)

	db, err := leveldb.OpenFile(dbPath, nil)
	if err != nil {
		t.Fatalf("open goleveldb rw: %v", err)
	}
	const wantHeight int64 = 9100456
	if err := db.Put([]byte(LatestVersionKey), EncodeStdInt64(wantHeight), nil); err != nil {
		t.Fatalf("goleveldb put: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("goleveldb close: %v", err)
	}

	makeReadOnly(t, dbPath)
	t.Cleanup(func() { makeWritable(dbPath) })

	before := snapshotDirMeta(t, dbPath)

	got, err := ReadApplicationHeight(dataDir, BackendGoLevelDB)
	if err != nil {
		t.Fatalf("ReadApplicationHeight(goleveldb): %v", err)
	}
	if got != wantHeight {
		t.Fatalf("got height %d, want %d", got, wantHeight)
	}

	after := snapshotDirMeta(t, dbPath)
	if len(before) != len(after) {
		t.Fatalf("directory file count mutated: before=%d after=%d", len(before), len(after))
	}
	for k, v := range before {
		if after[k] != v {
			t.Fatalf("file %s mutated: before=%+v after=%+v", k, v, after[k])
		}
	}
}

func TestReadApplicationHeight_MissingKeyFails(t *testing.T) {
	for _, backend := range []Backend{BackendPebbleDB, BackendGoLevelDB} {
		t.Run(string(backend), func(t *testing.T) {
			dataDir := t.TempDir()
			dbPath := filepath.Join(dataDir, ApplicationDBName)
			switch backend {
			case BackendPebbleDB:
				db, err := pebble.Open(dbPath, &pebble.Options{Logger: noopPebbleLogger{}})
				if err != nil {
					t.Fatal(err)
				}
				_ = db.Close()
			case BackendGoLevelDB:
				db, err := leveldb.OpenFile(dbPath, nil)
				if err != nil {
					t.Fatal(err)
				}
				_ = db.Close()
			}
			_, err := ReadApplicationHeight(dataDir, backend)
			if !errors.Is(err, ErrLatestVersionNotFound) {
				t.Fatalf("expected ErrLatestVersionNotFound, got %v", err)
			}
		})
	}
}

func TestReadApplicationHeight_MissingLockFileFails(t *testing.T) {
	for _, backend := range []Backend{BackendPebbleDB, BackendGoLevelDB} {
		t.Run(string(backend), func(t *testing.T) {
			dataDir := t.TempDir()
			dbPath := filepath.Join(dataDir, ApplicationDBName)
			switch backend {
			case BackendPebbleDB:
				db, err := pebble.Open(dbPath, &pebble.Options{Logger: noopPebbleLogger{}})
				if err != nil {
					t.Fatal(err)
				}
				if err := db.Set([]byte(LatestVersionKey), EncodeStdInt64(42), pebble.Sync); err != nil {
					t.Fatal(err)
				}
				_ = db.Close()
			case BackendGoLevelDB:
				db, err := leveldb.OpenFile(dbPath, nil)
				if err != nil {
					t.Fatal(err)
				}
				if err := db.Put([]byte(LatestVersionKey), EncodeStdInt64(42), nil); err != nil {
					t.Fatal(err)
				}
				_ = db.Close()
			}

			if err := os.Remove(filepath.Join(dbPath, "LOCK")); err != nil {
				t.Fatalf("remove LOCK: %v", err)
			}

			_, err := ReadApplicationHeight(dataDir, backend)
			if !errors.Is(err, ErrLockFileMissing) {
				t.Fatalf("expected ErrLockFileMissing when LOCK is absent, got %v", err)
			}
		})
	}
}

type fileMeta struct {
	size  int64
	mtime int64
}

func snapshotDirMeta(t *testing.T, dir string) map[string]fileMeta {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("readdir %s: %v", dir, err)
	}
	out := make(map[string]fileMeta, len(entries))
	for _, e := range entries {
		fi, err := e.Info()
		if err != nil {
			t.Fatalf("info %s: %v", e.Name(), err)
		}
		out[e.Name()] = fileMeta{size: fi.Size(), mtime: fi.ModTime().UnixNano()}
	}
	return out
}

func makeReadOnly(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if err := os.Chmod(filepath.Join(dir, e.Name()), 0o444); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chmod(dir, 0o555); err != nil {
		t.Fatal(err)
	}
}

func makeWritable(dir string) {
	_ = os.Chmod(dir, 0o755)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		_ = os.Chmod(filepath.Join(dir, e.Name()), 0o644)
	}
}
