package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/defer-labs/cosmos-metal-operator/internal/bootstrap"
	"github.com/defer-labs/cosmos-metal-operator/internal/config"
)

func testLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

func TestNodeAgent_BootstrapAndConfigMerge(t *testing.T) {
	ctx := context.Background()
	genesis := []byte(`{"chain_id":"cosmoshub-4"}`)
	addrbook := []byte(`{"key":"k","addrs":[]}`)
	sum := sha256.Sum256(genesis)
	genesisSHA := hex.EncodeToString(sum[:])

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/genesis.json":
			_, _ = w.Write(genesis)
		case "/addrbook.json":
			_, _ = w.Write(addrbook)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	home := t.TempDir()
	err := run(ctx, []string{
		"bootstrap",
		"--home", home,
		"--chain-id", "cosmoshub-4",
		"--genesis-url", srv.URL + "/genesis.json",
		"--genesis-sha256", genesisSHA,
		"--addrbook-url", srv.URL + "/addrbook.json",
	}, testLogger())
	if err != nil {
		t.Fatalf("bootstrap subcommand: %v", err)
	}

	gotGenesis, err := os.ReadFile(filepath.Join(home, "config", "genesis.json"))
	if err != nil || string(gotGenesis) != string(genesis) {
		t.Fatalf("unexpected genesis.json: got=%q err=%v", gotGenesis, err)
	}
	gotAddrbook, err := os.ReadFile(filepath.Join(home, "config", "addrbook.json"))
	if err != nil || string(gotAddrbook) != string(addrbook) {
		t.Fatalf("unexpected addrbook.json: got=%q err=%v", gotAddrbook, err)
	}

	// Verify config-merge subcommand with matching --expected-hash.
	defaultsDir := filepath.Join(t.TempDir(), "defaults")
	overlayDir := filepath.Join(t.TempDir(), "overlays")
	targetDir := filepath.Join(home, "config")
	if err := os.MkdirAll(defaultsDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(overlayDir, 0o750); err != nil {
		t.Fatal(err)
	}
	cfgOverlay := []byte("db_backend = \"goleveldb\"\n")
	appOverlay := []byte("app-db-backend = \"pebbledb\"\n")
	wantHash := config.HashOverlays(cfgOverlay, appOverlay)

	if err := os.WriteFile(filepath.Join(defaultsDir, "config.toml"), []byte("moniker = \"node-0\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(defaultsDir, "app.toml"), []byte("minimum-gas-prices = \"0uatom\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(overlayDir, config.ConfigOverlayKey), cfgOverlay, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(overlayDir, config.AppOverlayKey), appOverlay, 0o600); err != nil {
		t.Fatal(err)
	}

	// Mismatched hash returns ErrConfigHashMismatch and maps to ExitCodeConfigHashMismatch.
	err = run(ctx, []string{
		"config-merge",
		"--defaults-dir", defaultsDir,
		"--overlay-dir", overlayDir,
		"--target-dir", targetDir,
		"--expected-hash", strings.Repeat("0", 64),
	}, testLogger())
	if !errors.Is(err, bootstrap.ErrConfigHashMismatch) {
		t.Fatalf("expected ErrConfigHashMismatch, got %v", err)
	}
	if code := exitCodeForError(err); code != ExitCodeConfigHashMismatch {
		t.Fatalf("exitCodeForError = %d, want %d", code, ExitCodeConfigHashMismatch)
	}

	err = run(ctx, []string{
		"config-merge",
		"--defaults-dir", defaultsDir,
		"--overlay-dir", overlayDir,
		"--target-dir", targetDir,
		"--expected-hash", wantHash,
	}, testLogger())
	if err != nil {
		t.Fatalf("config-merge subcommand: %v", err)
	}

	gotConfig, err := os.ReadFile(filepath.Join(targetDir, "config.toml"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(gotConfig), `moniker = "node-0"`) ||
		!strings.Contains(string(gotConfig), `db_backend = "goleveldb"`) {
		t.Fatalf("unexpected merged config.toml:\n%s", gotConfig)
	}
	gotApp, err := os.ReadFile(filepath.Join(targetDir, "app.toml"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(gotApp), `app-db-backend = "pebbledb"`) {
		t.Fatalf("unexpected merged app.toml:\n%s", gotApp)
	}
}

func TestNodeAgent_UsageErrors(t *testing.T) {
	ctx := context.Background()
	cases := [][]string{
		nil,
		{"unknown"},
		{"bootstrap"},
		{"bootstrap", "--home", "/chain", "--genesis-url", "https://example.com/genesis.json"},
		{"bootstrap", "--home", "/chain", "--genesis-sha256", strings.Repeat("a", 64)},
		{"config-merge", "--defaults-dir", "/a"},
	}
	for _, args := range cases {
		if err := run(ctx, args, testLogger()); err == nil {
			t.Fatalf("expected error for args %q, got nil", args)
		}
	}
}
