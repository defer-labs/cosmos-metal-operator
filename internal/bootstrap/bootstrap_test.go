package bootstrap

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/defer-labs/cosmos-metal-operator/internal/config"
)

func gzipBytes(t *testing.T, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestFetchJSON_GenesisReuseTamperAndRecovery(t *testing.T) {
	ctx := context.Background()
	genesisBody := []byte(`{"chain_id":"cosmoshub-4","genesis_time":"2021-02-18T17:00:00Z"}`)
	genesisGZ := gzipBytes(t, genesisBody)
	wantSHA := sha256Hex(genesisBody)

	var hits atomic.Int32
	var failDownload atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if failDownload.Load() {
			http.Error(w, "upstream down", http.StatusServiceUnavailable)
			return
		}
		switch r.URL.Path {
		case "/genesis.json":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(genesisBody)
		case "/genesis.json.gz":
			w.Header().Set("Content-Type", "application/gzip")
			_, _ = w.Write(genesisGZ)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	dir := t.TempDir()
	dest := filepath.Join(dir, "config", "genesis.json")
	marker := filepath.Join(dir, "config", GenesisMarkerFilename)

	// Simulate chain-init writing a dummy genesis.json before bootstrap runs.
	if err := os.MkdirAll(filepath.Dir(dest), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dest, []byte(`{"chain_id":"cosmoshub-4","dummy":true}`), 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Missing marker -> replaces dummy genesis.json with gzipped download & verifies chain_id + SHA-256.
	res, err := FetchJSON(ctx, FetchOptions{
		URL:             srv.URL + "/genesis.json.gz",
		DestPath:        dest,
		ExpectedSHA256:  strings.ToUpper(wantSHA),
		ExpectedChainID: "cosmoshub-4",
		MarkerPath:      marker,
		HTTPClient:      srv.Client(),
	})
	if err != nil {
		t.Fatalf("first FetchJSON: %v", err)
	}
	if res.Skipped || res.SHA256 != wantSHA || res.Bytes != int64(len(genesisBody)) {
		t.Fatalf("unexpected first FetchResult: %+v", res)
	}
	if hits.Load() != 1 {
		t.Fatalf("expected 1 HTTP hit, got %d", hits.Load())
	}

	// 2. Intact offline reuse -> server fails all requests, yet intact file + valid marker skips cleanly.
	failDownload.Store(true)
	res, err = FetchJSON(ctx, FetchOptions{
		URL:             srv.URL + "/genesis.json.gz",
		DestPath:        dest,
		ExpectedChainID: "cosmoshub-4",
		MarkerPath:      marker,
		HTTPClient:      srv.Client(),
	})
	if err != nil {
		t.Fatalf("intact offline reuse failed: %v", err)
	}
	if !res.Skipped || res.SHA256 != wantSHA || res.Bytes != int64(len(genesisBody)) {
		t.Fatalf("expected offline skip with verified sha256/bytes, got %+v", res)
	}
	if hits.Load() != 1 {
		t.Fatalf("expected still 1 HTTP hit on offline reuse, got %d", hits.Load())
	}

	// 3. Truncated genesis.json with intact marker -> MUST NOT skip! Fails while server is down, then recovers.
	if err := os.Truncate(dest, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := FetchJSON(ctx, FetchOptions{
		URL:             srv.URL + "/genesis.json.gz",
		DestPath:        dest,
		ExpectedSHA256:  wantSHA,
		ExpectedChainID: "cosmoshub-4",
		MarkerPath:      marker,
		HTTPClient:      srv.Client(),
	}); !errors.Is(err, ErrUnexpectedStatus) {
		t.Fatalf("expected network retry (ErrUnexpectedStatus) for truncated genesis, got %v", err)
	}

	failDownload.Store(false)
	res, err = FetchJSON(ctx, FetchOptions{
		URL:             srv.URL + "/genesis.json.gz",
		DestPath:        dest,
		ExpectedSHA256:  wantSHA,
		ExpectedChainID: "cosmoshub-4",
		MarkerPath:      marker,
		HTTPClient:      srv.Client(),
	})
	if err != nil || res.Skipped || res.SHA256 != wantSHA {
		t.Fatalf("expected recovery download after truncation, res=%+v err=%v", res, err)
	}

	// 4. Same-length replacement on disk -> MUST NOT skip!
	replaced := []byte(`{"chain_id":"cosmoshub-4","genesis_time":"2099-02-18T17:00:00Z"}`)
	if len(replaced) != len(genesisBody) {
		t.Fatalf("test setup error: expected equal length")
	}
	if err := os.WriteFile(dest, replaced, 0o600); err != nil {
		t.Fatal(err)
	}
	res, err = FetchJSON(ctx, FetchOptions{
		URL:             srv.URL + "/genesis.json.gz",
		DestPath:        dest,
		ExpectedChainID: "cosmoshub-4",
		MarkerPath:      marker,
		HTTPClient:      srv.Client(),
	})
	if err != nil || res.Skipped || res.SHA256 != wantSHA {
		t.Fatalf("expected re-fetch on same-length tampered file, res=%+v err=%v", res, err)
	}
	got, err := os.ReadFile(dest)
	if err != nil || !bytes.Equal(got, genesisBody) {
		t.Fatalf("expected restored genesis bytes, got %q err=%v", got, err)
	}

	// 5. Malformed or empty marker sha256 (even without ExpectedSHA256 pin) -> MUST NOT skip!
	for _, badMarker := range []string{`not-json`, `{"url":"` + srv.URL + `/genesis.json.gz","sha256":""}`, `{"url":"` + srv.URL + `/genesis.json.gz","sha256":"badhex"}`} {
		if err := os.WriteFile(marker, []byte(badMarker), 0o600); err != nil {
			t.Fatal(err)
		}
		res, err = FetchJSON(ctx, FetchOptions{
			URL:             srv.URL + "/genesis.json.gz",
			DestPath:        dest,
			ExpectedChainID: "cosmoshub-4",
			MarkerPath:      marker,
			HTTPClient:      srv.Client(),
		})
		if err != nil || res.Skipped {
			t.Fatalf("marker=%q: expected re-fetch on invalid marker, res=%+v err=%v", badMarker, res, err)
		}
	}

	// 6. Failed replacement download when URL changes preserves previous genesis.json and marker.
	prevMarker, err := os.ReadFile(marker)
	if err != nil {
		t.Fatal(err)
	}
	failDownload.Store(true)
	if _, err := FetchJSON(ctx, FetchOptions{
		URL:             srv.URL + "/genesis.json",
		DestPath:        dest,
		ExpectedChainID: "cosmoshub-4",
		MarkerPath:      marker,
		HTTPClient:      srv.Client(),
	}); !errors.Is(err, ErrUnexpectedStatus) {
		t.Fatalf("expected ErrUnexpectedStatus on failed replacement, got %v", err)
	}
	gotAfterFail, err := os.ReadFile(dest)
	if err != nil || !bytes.Equal(gotAfterFail, genesisBody) {
		t.Fatalf("previous genesis.json was clobbered on failed replacement")
	}
	markerAfterFail, err := os.ReadFile(marker)
	if err != nil || !bytes.Equal(markerAfterFail, prevMarker) {
		t.Fatalf("previous marker was clobbered on failed replacement")
	}

	// Recovery succeeds once server comes back.
	failDownload.Store(false)
	res, err = FetchJSON(ctx, FetchOptions{
		URL:             srv.URL + "/genesis.json",
		DestPath:        dest,
		ExpectedChainID: "cosmoshub-4",
		MarkerPath:      marker,
		HTTPClient:      srv.Client(),
	})
	if err != nil || res.Skipped || res.SHA256 != wantSHA {
		t.Fatalf("expected successful recovery download, res=%+v err=%v", res, err)
	}
}

func TestFetchJSON_ChainIDValidationPreservesPreviousGenesis(t *testing.T) {
	ctx := context.Background()
	goodGenesis := []byte(`{"chain_id":"cosmoshub-4"}`)
	wrongChainGenesis := []byte(`{"chain_id":"other-chain-1"}`)
	missingChainGenesis := []byte(`{"genesis_time":"2021-02-18T17:00:00Z"}`)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/good":
			_, _ = w.Write(goodGenesis)
		case "/wrong-chain":
			_, _ = w.Write(wrongChainGenesis)
		case "/missing-chain":
			_, _ = w.Write(missingChainGenesis)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	dir := t.TempDir()
	dest := filepath.Join(dir, "config", "genesis.json")
	marker := filepath.Join(dir, "config", GenesisMarkerFilename)

	// Seed valid genesis + marker first.
	if _, err := FetchJSON(ctx, FetchOptions{
		URL:             srv.URL + "/good",
		DestPath:        dest,
		ExpectedChainID: "cosmoshub-4",
		MarkerPath:      marker,
		HTTPClient:      srv.Client(),
	}); err != nil {
		t.Fatalf("seed valid genesis: %v", err)
	}
	prevMarker, err := os.ReadFile(marker)
	if err != nil {
		t.Fatal(err)
	}

	// Wrong chain_id MUST be rejected even when ExpectedSHA256 matches the wrong-chain payload.
	_, err = FetchJSON(ctx, FetchOptions{
		URL:             srv.URL + "/wrong-chain",
		DestPath:        dest,
		ExpectedSHA256:  sha256Hex(wrongChainGenesis),
		ExpectedChainID: "cosmoshub-4",
		MarkerPath:      marker,
		HTTPClient:      srv.Client(),
	})
	if !errors.Is(err, ErrChainIDMismatch) {
		t.Fatalf("expected ErrChainIDMismatch for wrong chain_id, got %v", err)
	}

	// Missing chain_id MUST be rejected.
	_, err = FetchJSON(ctx, FetchOptions{
		URL:             srv.URL + "/missing-chain",
		DestPath:        dest,
		ExpectedChainID: "cosmoshub-4",
		MarkerPath:      marker,
		HTTPClient:      srv.Client(),
	})
	if !errors.Is(err, ErrChainIDMismatch) {
		t.Fatalf("expected ErrChainIDMismatch for missing chain_id, got %v", err)
	}

	// Previous genesis and marker must remain completely intact.
	gotGenesis, err := os.ReadFile(dest)
	if err != nil || !bytes.Equal(gotGenesis, goodGenesis) {
		t.Fatalf("previous genesis.json was modified on chain_id rejection: %q", gotGenesis)
	}
	gotMarker, err := os.ReadFile(marker)
	if err != nil || !bytes.Equal(gotMarker, prevMarker) {
		t.Fatalf("previous marker was modified on chain_id rejection")
	}
}

func TestFetchJSON_AddrbookIfMissing(t *testing.T) {
	ctx := context.Background()
	addrbookBody := []byte(`{"key":"abc","addrs":[]}`)

	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		_, _ = w.Write(addrbookBody)
	}))
	defer srv.Close()

	dest := filepath.Join(t.TempDir(), "config", "addrbook.json")

	// Addrbook has no chain_id and must download cleanly when missing.
	res, err := FetchJSON(ctx, FetchOptions{
		URL:        srv.URL + "/addrbook.json",
		DestPath:   dest,
		IfMissing:  true,
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("initial addrbook fetch: %v", err)
	}
	if res.Skipped || hits.Load() != 1 {
		t.Fatalf("expected download on missing addrbook, res=%+v hits=%d", res, hits.Load())
	}

	res, err = FetchJSON(ctx, FetchOptions{
		URL:        srv.URL + "/addrbook.json",
		DestPath:   dest,
		IfMissing:  true,
		HTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("second addrbook fetch: %v", err)
	}
	if !res.Skipped || hits.Load() != 1 {
		t.Fatalf("expected skip on existing addrbook, res=%+v hits=%d", res, hits.Load())
	}
}

func TestFetchJSON_IndependentRawAndDecodedLimitsAcrossEncodings(t *testing.T) {
	ctx := context.Background()
	tinyJSON := []byte(`{}`)
	tinyGZ := gzipBytes(t, tinyJSON) // ~22 bytes compressed -> 2 bytes decoded

	mediumJSON := []byte(`{"pad":"` + strings.Repeat("a", 4096) + `"}`)
	mediumGZ := gzipBytes(t, mediumJSON) // ~45 bytes compressed -> 4106 bytes decoded

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/plain":
			_, _ = w.Write(mediumJSON)
		case "/gz-file":
			w.Header().Set("Content-Type", "application/gzip")
			_, _ = w.Write(mediumGZ)
		case "/http-gzip-tiny":
			w.Header().Set("Content-Encoding", "gzip")
			_, _ = w.Write(tinyGZ)
		case "/http-gzip-medium":
			w.Header().Set("Content-Encoding", "gzip")
			_, _ = w.Write(mediumGZ)
		case "/http-br":
			w.Header().Set("Content-Encoding", "br")
			_, _ = w.Write(tinyJSON)
		}
	}))
	defer srv.Close()

	// 1. Plain JSON exceeding limit -> ErrPayloadTooLarge.
	if _, err := FetchJSON(ctx, FetchOptions{
		URL:        srv.URL + "/plain",
		DestPath:   filepath.Join(t.TempDir(), "out.json"),
		MaxBytes:   256,
		HTTPClient: srv.Client(),
	}); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("plain oversize: expected ErrPayloadTooLarge, got %v", err)
	}

	// 2. Gzip file exceeding raw limit (raw > 10, decoded limit generous) -> ErrPayloadTooLarge.
	if _, err := FetchJSON(ctx, FetchOptions{
		URL:         srv.URL + "/gz-file",
		DestPath:    filepath.Join(t.TempDir(), "out.json"),
		MaxRawBytes: 10,
		MaxBytes:    10000,
		HTTPClient:  srv.Client(),
	}); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("gz-file raw oversize: expected ErrPayloadTooLarge, got %v", err)
	}

	// 3. Gzip file exceeding decoded limit (raw fits, decoded > 512) -> ErrPayloadTooLarge.
	if _, err := FetchJSON(ctx, FetchOptions{
		URL:         srv.URL + "/gz-file",
		DestPath:    filepath.Join(t.TempDir(), "out.json"),
		MaxRawBytes: 1024,
		MaxBytes:    512,
		HTTPClient:  srv.Client(),
	}); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("gz-file decoded oversize: expected ErrPayloadTooLarge, got %v", err)
	}

	// 4. HTTP Content-Encoding: gzip exceeding raw transfer limit (22-byte gzip body -> 2-byte `{}` with max=10).
	if _, err := FetchJSON(ctx, FetchOptions{
		URL:        srv.URL + "/http-gzip-tiny",
		DestPath:   filepath.Join(t.TempDir(), "out.json"),
		MaxBytes:   10,
		HTTPClient: srv.Client(),
	}); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("http-gzip raw oversize (22B gzip with limit 10B): expected ErrPayloadTooLarge, got %v", err)
	}

	// 5. HTTP Content-Encoding: gzip succeeds when within both raw and decoded limits.
	res, err := FetchJSON(ctx, FetchOptions{
		URL:        srv.URL + "/http-gzip-tiny",
		DestPath:   filepath.Join(t.TempDir(), "out.json"),
		MaxBytes:   128,
		HTTPClient: srv.Client(),
	})
	if err != nil || res.Bytes != int64(len(tinyJSON)) {
		t.Fatalf("http-gzip valid: unexpected res=%+v err=%v", res, err)
	}

	// 6. HTTP Content-Encoding: gzip exceeding decoded limit independently of raw limit.
	if _, err := FetchJSON(ctx, FetchOptions{
		URL:         srv.URL + "/http-gzip-medium",
		DestPath:    filepath.Join(t.TempDir(), "out.json"),
		MaxRawBytes: 1024,
		MaxBytes:    512,
		HTTPClient:  srv.Client(),
	}); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("http-gzip decoded oversize: expected ErrPayloadTooLarge, got %v", err)
	}

	// 7. Unsupported Content-Encoding rejected cleanly.
	if _, err := FetchJSON(ctx, FetchOptions{
		URL:        srv.URL + "/http-br",
		DestPath:   filepath.Join(t.TempDir(), "out.json"),
		MaxBytes:   128,
		HTTPClient: srv.Client(),
	}); !errors.Is(err, ErrUnsupportedEncoding) {
		t.Fatalf("unsupported encoding: expected ErrUnsupportedEncoding, got %v", err)
	}
}

func TestFetchJSON_InputAndHTTPErrors(t *testing.T) {
	ctx := context.Background()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/404":
			http.NotFound(w, r)
		case "/html":
			_, _ = w.Write([]byte("<html>not json</html>"))
		case "/scalar":
			_, _ = w.Write([]byte("12345"))
		case "/valid":
			_, _ = w.Write([]byte(`{"chain_id":"cosmoshub-4"}`))
		}
	}))
	defer srv.Close()

	cases := []struct {
		name    string
		opts    FetchOptions
		wantErr error
	}{
		{name: "invalid_scheme", opts: FetchOptions{URL: "file:///etc/passwd"}, wantErr: ErrInvalidURL},
		{name: "missing_host", opts: FetchOptions{URL: "https://"}, wantErr: ErrInvalidURL},
		{name: "invalid_sha256", opts: FetchOptions{URL: srv.URL + "/valid", ExpectedSHA256: "not-hex"}, wantErr: ErrInvalidSHA256},
		{name: "http_404", opts: FetchOptions{URL: srv.URL + "/404"}, wantErr: ErrUnexpectedStatus},
		{name: "invalid_json_html", opts: FetchOptions{URL: srv.URL + "/html"}, wantErr: ErrInvalidJSON},
		{name: "invalid_json_scalar", opts: FetchOptions{URL: srv.URL + "/scalar"}, wantErr: ErrInvalidJSON},
		{
			name: "checksum_mismatch",
			opts: FetchOptions{
				URL:            srv.URL + "/valid",
				ExpectedSHA256: strings.Repeat("0", 64),
			},
			wantErr: ErrChecksumMismatch,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dest := filepath.Join(t.TempDir(), "out.json")
			opts := tc.opts
			opts.DestPath = dest
			opts.HTTPClient = srv.Client()

			_, err := FetchJSON(ctx, opts)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("expected error %v, got %v", tc.wantErr, err)
			}
			if _, statErr := os.Stat(dest); !os.IsNotExist(statErr) {
				t.Fatalf("destination file must not be written on error, statErr=%v", statErr)
			}
		})
	}
}

func TestMergeConfigDir_StagedWriteAndExpectedHashVerification(t *testing.T) {
	baseDir := t.TempDir()
	defaultsDir := filepath.Join(baseDir, "defaults")
	overlayDir := filepath.Join(baseDir, "overlays")
	targetDir := filepath.Join(baseDir, "target")

	if err := os.MkdirAll(defaultsDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(overlayDir, 0o750); err != nil {
		t.Fatal(err)
	}

	defaultConfig := `
moniker = "cosmos-hub-0"
db_backend = "goleveldb"

[rpc]
laddr = "tcp://127.0.0.1:26657"
max_open_connections = 900
`
	defaultApp := `
minimum-gas-prices = "0.0025uatom"
app-db-backend = "goleveldb"

[pruning]
strategy = "default"
`
	configOverlay1 := []byte("db_backend = \"goleveldb\"\n\n[rpc]\nladdr = \"tcp://0.0.0.0:26657\"\n")
	appOverlay1 := []byte("app-db-backend = \"pebbledb\"\n")
	hash1 := config.HashOverlays(configOverlay1, appOverlay1)

	if err := os.WriteFile(filepath.Join(defaultsDir, "config.toml"), []byte(defaultConfig), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(defaultsDir, "app.toml"), []byte(defaultApp), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(overlayDir, config.ConfigOverlayKey), configOverlay1, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(overlayDir, config.AppOverlayKey), appOverlay1, 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Valid merge with matching expected hash writes both target files cleanly.
	if err := MergeConfigDir(defaultsDir, overlayDir, targetDir, hash1); err != nil {
		t.Fatalf("MergeConfigDir initial: %v", err)
	}
	initialConfig, err := os.ReadFile(filepath.Join(targetDir, "config.toml"))
	if err != nil {
		t.Fatal(err)
	}
	initialApp, err := os.ReadFile(filepath.Join(targetDir, "app.toml"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(initialConfig), `laddr = "tcp://0.0.0.0:26657"`) ||
		!strings.Contains(string(initialConfig), "max_open_connections = 900") ||
		!strings.Contains(string(initialApp), `app-db-backend = "pebbledb"`) {
		t.Fatalf("unexpected initial merged outputs:\nconfig:\n%s\napp:\n%s", initialConfig, initialApp)
	}

	// 2. Change first overlay and supply invalid TOML in second overlay -> BOTH previous target files stay untouched.
	configOverlay2 := []byte("db_backend = \"goleveldb\"\n\n[rpc]\nladdr = \"tcp://0.0.0.0:36657\"\n")
	badAppOverlay := []byte("app-db-backend = [broken toml\n")
	if err := os.WriteFile(filepath.Join(overlayDir, config.ConfigOverlayKey), configOverlay2, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(overlayDir, config.AppOverlayKey), badAppOverlay, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := MergeConfigDir(defaultsDir, overlayDir, targetDir, ""); err == nil {
		t.Fatalf("expected error on invalid second overlay")
	}
	gotConfig, err := os.ReadFile(filepath.Join(targetDir, "config.toml"))
	if err != nil || !bytes.Equal(gotConfig, initialConfig) {
		t.Fatalf("config.toml was partially replaced on invalid app-overlay.toml:\ngot:\n%s\nwant:\n%s", gotConfig, initialConfig)
	}
	gotApp, err := os.ReadFile(filepath.Join(targetDir, "app.toml"))
	if err != nil || !bytes.Equal(gotApp, initialApp) {
		t.Fatalf("app.toml was modified on invalid app-overlay.toml")
	}

	// 3. Valid newer projection mounted while expecting old hash1 -> ErrConfigHashMismatch, neither file modified.
	appOverlay2 := []byte("app-db-backend = \"goleveldb\"\n")
	if err := os.WriteFile(filepath.Join(overlayDir, config.AppOverlayKey), appOverlay2, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := MergeConfigDir(defaultsDir, overlayDir, targetDir, hash1); !errors.Is(err, ErrConfigHashMismatch) {
		t.Fatalf("expected ErrConfigHashMismatch when projection changed, got %v", err)
	}
	gotConfig, err = os.ReadFile(filepath.Join(targetDir, "config.toml"))
	if err != nil || !bytes.Equal(gotConfig, initialConfig) {
		t.Fatalf("config.toml was modified on hash mismatch")
	}
	gotApp, err = os.ReadFile(filepath.Join(targetDir, "app.toml"))
	if err != nil || !bytes.Equal(gotApp, initialApp) {
		t.Fatalf("app.toml was modified on hash mismatch")
	}
}
