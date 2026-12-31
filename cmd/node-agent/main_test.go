package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/defer-labs/cosmos-metal-operator/internal/bootstrap"
	"github.com/defer-labs/cosmos-metal-operator/internal/comet"
	"github.com/defer-labs/cosmos-metal-operator/internal/config"
	"github.com/defer-labs/cosmos-metal-operator/internal/sidecar"
)

func testLogger() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

func TestNodeAgent_BootstrapAndConfigMerge(t *testing.T) {
	ctx := t.Context()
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

func TestNodeAgent_HealthcheckSubcommandServesEndpointsAndShutsDown(t *testing.T) {
	rpcSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/status":
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","result":{"node_info":{"id":"abc","network":"cosmoshub-4"},"sync_info":{"latest_block_height":"42","catching_up":false}}}`))
		case "/abci_info":
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","result":{"response":{"last_block_height":"42","app_version":"1"}}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer rpcSrv.Close()

	home := t.TempDir()
	dataDir := filepath.Join(home, "data")
	if err := os.MkdirAll(dataDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dataDir, comet.UpgradeInfoFilename), []byte(`{"name":"v28","height":40}`), 0o600); err != nil {
		t.Fatal(err)
	}

	lc := &net.ListenConfig{}
	probeLn, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := probeLn.Addr().String()
	_ = probeLn.Close()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- run(ctx, []string{
			"healthcheck",
			"--listen", addr,
			"--rpc-url", rpcSrv.URL,
			"--home", home,
			"--chain-id", "cosmoshub-4",
			"--require-synced=true",
		}, testLogger())
	}()

	httpClient := &http.Client{Timeout: 2 * time.Second}
	var readyResp *http.Response
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+addr+sidecar.PathReady, http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := httpClient.Do(req)
		if err == nil {
			readyResp = resp
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if readyResp == nil {
		t.Fatalf("healthcheck sidecar did not start listening on %s", addr)
	}
	if readyResp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(readyResp.Body)
		_ = readyResp.Body.Close()
		t.Fatalf("GET /ready status = %d, want 200; body=%s", readyResp.StatusCode, body)
	}
	var readyBody sidecar.ReadyResponse
	if err := json.UnmarshalRead(readyResp.Body, &readyBody); err != nil {
		_ = readyResp.Body.Close()
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, readyResp.Body)
	_ = readyResp.Body.Close()
	if !readyBody.Ready || readyBody.ABCILastBlockHeight != 42 {
		t.Fatalf("unexpected /ready payload: %+v", readyBody)
	}

	// Verify /disk and /upgrade-info over real TCP listener.
	diskReq, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+addr+sidecar.PathDisk, http.NoBody)
	diskResp, err := httpClient.Do(diskReq)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, diskResp.Body)
	_ = diskResp.Body.Close()
	if diskResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /disk status = %d, want 200", diskResp.StatusCode)
	}

	upgReq, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+addr+sidecar.PathUpgradeInfo, http.NoBody)
	upgResp, err := httpClient.Do(upgReq)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, upgResp.Body)
	_ = upgResp.Body.Close()
	if upgResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /upgrade-info status = %d, want 200", upgResp.StatusCode)
	}
	httpClient.CloseIdleConnections()

	// Cancel context and confirm clean shutdown.
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("healthcheck shutdown error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("healthcheck did not shut down within timeout")
	}
}

func TestNodeAgent_UsageErrors(t *testing.T) {
	ctx := t.Context()
	cases := [][]string{
		nil,
		{"unknown"},
		{"bootstrap"},
		{"bootstrap", "--home", "/chain", "--genesis-url", "https://example.com/genesis.json"},
		{"bootstrap", "--home", "/chain", "--genesis-sha256", strings.Repeat("a", 64)},
		{"bootstrap", "--home", "/chain", "extra-positional"},
		{"config-merge", "--defaults-dir", "/a"},
		{"healthcheck"},
		{"healthcheck", "--home", "/chain", "--rpc-url", "file:///etc/passwd"},
		{"healthcheck", "--home", "/chain", "--require-synced", "false"},
		{"healthcheck", "--home", "/chain", "--rpc-timeout", "0s"},
	}
	for _, args := range cases {
		if err := run(ctx, args, testLogger()); err == nil {
			t.Fatalf("expected error for args %q, got nil", args)
		}
	}
}
