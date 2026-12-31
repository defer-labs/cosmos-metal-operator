package bootstrap

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/defer-labs/cosmos-metal-operator/internal/config"
)

const (
	// DefaultMaxBytes caps both raw transfer and decompressed bootstrap payloads (256 MiB)
	// to protect init containers against oversized responses and gzip bombs.
	DefaultMaxBytes int64 = 256 << 20

	// DefaultTimeout is the default HTTP request timeout for downloading bootstrap files.
	DefaultTimeout = 5 * time.Minute

	// GenesisMarkerFilename records the last successfully fetched genesis URL and SHA-256
	// so restarts skip re-downloading while fresh chain-init dummy genesis files are replaced.
	GenesisMarkerFilename = ".genesis-fetched.json"
)

var (
	// ErrInvalidURL indicates a bootstrap URL is missing, malformed, or uses a non-HTTP(S) scheme.
	ErrInvalidURL = errors.New("invalid bootstrap URL")

	// ErrInvalidSHA256 indicates an expected SHA-256 digest is not a 64-character hex string.
	ErrInvalidSHA256 = errors.New("invalid SHA-256 digest")

	// ErrUnexpectedStatus indicates the remote server returned a non-200 HTTP status code.
	ErrUnexpectedStatus = errors.New("unexpected HTTP status")

	// ErrUnsupportedEncoding indicates the server returned an unsupported HTTP Content-Encoding.
	ErrUnsupportedEncoding = errors.New("unsupported HTTP Content-Encoding")

	// ErrPayloadTooLarge indicates the raw or decompressed payload exceeds the configured size limit.
	ErrPayloadTooLarge = errors.New("bootstrap payload exceeds size limit")

	// ErrInvalidJSON indicates the decoded bootstrap payload is not a valid JSON object.
	ErrInvalidJSON = errors.New("bootstrap payload is not valid JSON")

	// ErrChainIDMismatch indicates the genesis JSON chain_id is missing or differs from the expected chain ID.
	ErrChainIDMismatch = errors.New("genesis chain_id mismatch")

	// ErrChecksumMismatch indicates the decoded payload SHA-256 does not match ExpectedSHA256.
	ErrChecksumMismatch = errors.New("bootstrap SHA-256 checksum mismatch")

	// ErrConfigHashMismatch indicates the mounted ConfigMap overlays do not match the Pod's expected revision hash.
	ErrConfigHashMismatch = errors.New("config overlay hash mismatch")
)

// FetchOptions configures a single JSON artifact download (plain or gzipped).
type FetchOptions struct {
	URL             string
	DestPath        string
	ExpectedSHA256  string
	ExpectedChainID string
	MarkerPath      string
	IfMissing       bool
	MaxBytes        int64
	MaxRawBytes     int64
	Timeout         time.Duration
	HTTPClient      *http.Client
}

// FetchResult summarizes the outcome of FetchJSON.
type FetchResult struct {
	Skipped bool
	SHA256  string
	Bytes   int64
}

type fetchMarker struct {
	URL    string `json:"url"`
	SHA256 string `json:"sha256"`
}

// ValidateURL verifies raw is an absolute http:// or https:// URL with a non-empty host.
func ValidateURL(raw string) error {
	if raw == "" || strings.TrimSpace(raw) != raw {
		return fmt.Errorf("%w: %q", ErrInvalidURL, raw)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidURL, err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("%w: %q must use http:// or https:// with a host", ErrInvalidURL, raw)
	}
	return nil
}

// NormalizeSHA256 validates an optional 64-character hex SHA-256 string and returns it lowercased.
func NormalizeSHA256(raw string) (string, error) {
	if raw == "" {
		return "", nil
	}
	if len(raw) != 64 {
		return "", fmt.Errorf("%w: expected 64 hex characters, got %d", ErrInvalidSHA256, len(raw))
	}
	if _, err := hex.DecodeString(raw); err != nil {
		return "", fmt.Errorf("%w: %w", ErrInvalidSHA256, err)
	}
	return strings.ToLower(raw), nil
}

// FetchJSON downloads a plain or gzip-compressed JSON object, verifies its syntax, optional
// genesis chain_id, and optional SHA-256 checksum, and atomically writes it to opts.DestPath.
func FetchJSON(ctx context.Context, opts FetchOptions) (FetchResult, error) {
	if err := ValidateURL(opts.URL); err != nil {
		return FetchResult{}, err
	}
	if strings.TrimSpace(opts.DestPath) == "" {
		return FetchResult{}, errors.New("destination path is required")
	}
	expectedSHA, err := NormalizeSHA256(opts.ExpectedSHA256)
	if err != nil {
		return FetchResult{}, err
	}

	maxBytes := opts.MaxBytes
	if maxBytes <= 0 {
		maxBytes = DefaultMaxBytes
	}
	maxRawBytes := opts.MaxRawBytes
	if maxRawBytes <= 0 {
		maxRawBytes = maxBytes
	}

	if result, skip := checkSkip(opts, expectedSHA, maxBytes); skip {
		return result, nil
	}

	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	httpClient := clientWithRawTransfer(opts.HTTPClient, timeout)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, opts.URL, http.NoBody)
	if err != nil {
		return FetchResult{}, fmt.Errorf("build request for %s: %w", opts.URL, err)
	}
	req.Header.Set("Accept-Encoding", "gzip")

	resp, err := httpClient.Do(req)
	if err != nil {
		return FetchResult{}, fmt.Errorf("download %s: %w", opts.URL, err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	if resp.StatusCode != http.StatusOK {
		return FetchResult{}, fmt.Errorf("%w: %s returned HTTP %d", ErrUnexpectedStatus, opts.URL, resp.StatusCode)
	}

	raw, err := readBounded(resp.Body, maxRawBytes)
	if err != nil {
		return FetchResult{}, fmt.Errorf("read %s: %w", opts.URL, err)
	}

	decoded, err := decodePayload(raw, resp.Header.Get("Content-Encoding"), maxBytes)
	if err != nil {
		return FetchResult{}, fmt.Errorf("decode %s: %w", opts.URL, err)
	}

	if !isValidJSONObject(decoded) {
		return FetchResult{}, fmt.Errorf("%w: %s", ErrInvalidJSON, opts.URL)
	}

	if opts.ExpectedChainID != "" {
		if err := validateChainID(decoded, opts.ExpectedChainID); err != nil {
			return FetchResult{}, err
		}
	}

	actualSHA := sha256Hex(decoded)
	if expectedSHA != "" && actualSHA != expectedSHA {
		return FetchResult{}, fmt.Errorf("%w: got %s, want %s", ErrChecksumMismatch, actualSHA, expectedSHA)
	}

	if err := writeFileAtomic(opts.DestPath, decoded); err != nil {
		return FetchResult{}, fmt.Errorf("write %s: %w", opts.DestPath, err)
	}

	if opts.MarkerPath != "" {
		markerBytes, err := json.Marshal(fetchMarker{
			URL:    opts.URL,
			SHA256: actualSHA,
		}, jsontext.WithIndent("  "))
		if err != nil {
			return FetchResult{}, fmt.Errorf("encode marker %s: %w", opts.MarkerPath, err)
		}
		markerBytes = append(markerBytes, '\n')
		if err := writeFileAtomic(opts.MarkerPath, markerBytes); err != nil {
			return FetchResult{}, fmt.Errorf("write marker %s: %w", opts.MarkerPath, err)
		}
	}

	return FetchResult{
		Skipped: false,
		SHA256:  actualSHA,
		Bytes:   int64(len(decoded)),
	}, nil
}

// MergeConfigDir reads chain-generated defaults (config.toml, app.toml) and operator-rendered
// overlays once, verifies expectedHash (when non-empty), prepares both merged TOML outputs in
// memory, and stages both temp files in targetDir before renaming either target file.
func MergeConfigDir(defaultsDir, overlayDir, targetDir, expectedHash string) error {
	if strings.TrimSpace(defaultsDir) == "" ||
		strings.TrimSpace(overlayDir) == "" ||
		strings.TrimSpace(targetDir) == "" {
		return errors.New("defaultsDir, overlayDir, and targetDir are all required")
	}

	normExpectedHash, err := NormalizeSHA256(expectedHash)
	if err != nil {
		return fmt.Errorf("invalid expected overlay hash: %w", err)
	}

	defaultsRoot, err := os.OpenRoot(defaultsDir)
	if err != nil {
		return fmt.Errorf("open defaults dir %s: %w", defaultsDir, err)
	}
	defer func() {
		_ = defaultsRoot.Close()
	}()

	overlayRoot, err := os.OpenRoot(overlayDir)
	if err != nil {
		return fmt.Errorf("open overlay dir %s: %w", overlayDir, err)
	}
	defer func() {
		_ = overlayRoot.Close()
	}()

	baseConfig, err := readRootFile(defaultsRoot, "config.toml")
	if err != nil {
		return fmt.Errorf("read default config.toml: %w", err)
	}
	baseApp, err := readRootFile(defaultsRoot, "app.toml")
	if err != nil {
		return fmt.Errorf("read default app.toml: %w", err)
	}

	overlayConfig, err := readRootFile(overlayRoot, config.ConfigOverlayKey)
	if err != nil {
		return fmt.Errorf("read overlay %s: %w", config.ConfigOverlayKey, err)
	}
	overlayApp, err := readRootFile(overlayRoot, config.AppOverlayKey)
	if err != nil {
		return fmt.Errorf("read overlay %s: %w", config.AppOverlayKey, err)
	}

	if normExpectedHash != "" {
		actualHash := config.HashOverlays(overlayConfig, overlayApp)
		if actualHash != normExpectedHash {
			return fmt.Errorf("%w: mounted overlays hash %s != expected %s",
				ErrConfigHashMismatch, actualHash, normExpectedHash)
		}
	}

	mergedConfig, err := config.MergeTOML(baseConfig, overlayConfig)
	if err != nil {
		return fmt.Errorf("merge config.toml with %s: %w", config.ConfigOverlayKey, err)
	}
	mergedApp, err := config.MergeTOML(baseApp, overlayApp)
	if err != nil {
		return fmt.Errorf("merge app.toml with %s: %w", config.AppOverlayKey, err)
	}

	return writeFilesStaged(targetDir, []stagedFile{
		{name: "config.toml", data: mergedConfig},
		{name: "app.toml", data: mergedApp},
	})
}

func clientWithRawTransfer(base *http.Client, timeout time.Duration) *http.Client {
	if base == nil {
		return &http.Client{
			Timeout:   timeout,
			Transport: &http.Transport{DisableCompression: true},
		}
	}

	copied := *base
	switch tr := base.Transport.(type) {
	case nil:
		copied.Transport = &http.Transport{DisableCompression: true}
	case *http.Transport:
		trCopy := tr.Clone()
		trCopy.DisableCompression = true
		copied.Transport = trCopy
	}
	return &copied
}

func decodePayload(raw []byte, contentEncoding string, maxBytes int64) ([]byte, error) {
	payload := raw
	encoding := strings.TrimSpace(strings.ToLower(contentEncoding))
	switch encoding {
	case "", "identity":
	case "gzip":
		var err error
		payload, err = gunzipBounded(payload, maxBytes)
		if err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("%w: %q", ErrUnsupportedEncoding, contentEncoding)
	}

	if isGzip(payload) {
		var err error
		payload, err = gunzipBounded(payload, maxBytes)
		if err != nil {
			return nil, err
		}
	}

	if int64(len(payload)) > maxBytes {
		return nil, fmt.Errorf("%w: decoded size exceeds limit of %d bytes", ErrPayloadTooLarge, maxBytes)
	}
	return payload, nil
}

func isGzip(data []byte) bool {
	return len(data) >= 2 && data[0] == 0x1f && data[1] == 0x8b
}

func gunzipBounded(data []byte, maxBytes int64) ([]byte, error) {
	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = gz.Close()
	}()
	decoded, err := readBounded(gz, maxBytes)
	if err != nil {
		return nil, err
	}
	if err := gz.Close(); err != nil {
		return nil, err
	}
	return decoded, nil
}

func isValidJSONObject(data []byte) bool {
	trimmed := bytes.TrimSpace(data)
	return len(trimmed) > 0 && trimmed[0] == '{' && jsontext.Value(trimmed).IsValid()
}

func validateChainID(data []byte, expectedChainID string) error {
	var header struct {
		ChainID *string `json:"chain_id"`
	}
	if err := json.Unmarshal(data, &header, jsontext.AllowDuplicateNames(true)); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidJSON, err)
	}
	if header.ChainID == nil || strings.TrimSpace(*header.ChainID) == "" {
		return fmt.Errorf("%w: missing chain_id (want %q)", ErrChainIDMismatch, expectedChainID)
	}
	if *header.ChainID != expectedChainID {
		return fmt.Errorf("%w: got %q, want %q", ErrChainIDMismatch, *header.ChainID, expectedChainID)
	}
	return nil
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func checkSkip(opts FetchOptions, expectedSHA string, maxBytes int64) (FetchResult, bool) {
	fi, err := os.Stat(opts.DestPath)
	if err != nil || !fi.Mode().IsRegular() {
		return FetchResult{}, false
	}

	if opts.MarkerPath != "" {
		marker, err := readMarker(opts.MarkerPath)
		if err != nil || marker.URL != opts.URL {
			return FetchResult{}, false
		}
		markerSHA, err := NormalizeSHA256(marker.SHA256)
		if err != nil || markerSHA == "" {
			return FetchResult{}, false
		}
		if expectedSHA != "" && markerSHA != expectedSHA {
			return FetchResult{}, false
		}

		onDisk, err := readBoundedPath(opts.DestPath, maxBytes)
		if err != nil {
			return FetchResult{}, false
		}
		if !isValidJSONObject(onDisk) {
			return FetchResult{}, false
		}
		if opts.ExpectedChainID != "" {
			if err := validateChainID(onDisk, opts.ExpectedChainID); err != nil {
				return FetchResult{}, false
			}
		}

		actualSHA := sha256Hex(onDisk)
		if actualSHA != markerSHA {
			return FetchResult{}, false
		}

		return FetchResult{
			Skipped: true,
			SHA256:  actualSHA,
			Bytes:   int64(len(onDisk)),
		}, true
	}

	if opts.IfMissing && fi.Size() > 0 {
		return FetchResult{
			Skipped: true,
			Bytes:   fi.Size(),
		}, true
	}
	return FetchResult{}, false
}

func readBoundedPath(filePath string, maxBytes int64) ([]byte, error) {
	root, err := os.OpenRoot(filepath.Dir(filePath))
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = root.Close()
	}()
	f, err := root.Open(filepath.Base(filePath))
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = f.Close()
	}()
	return readBounded(f, maxBytes)
}

func readMarker(markerPath string) (fetchMarker, error) {
	root, err := os.OpenRoot(filepath.Dir(markerPath))
	if err != nil {
		return fetchMarker{}, err
	}
	defer func() {
		_ = root.Close()
	}()
	data, err := readRootFile(root, filepath.Base(markerPath))
	if err != nil {
		return fetchMarker{}, err
	}
	var m fetchMarker
	if err := json.Unmarshal(data, &m, json.RejectUnknownMembers(true)); err != nil {
		return fetchMarker{}, err
	}
	return m, nil
}

func readRootFile(root *os.Root, name string) ([]byte, error) {
	f, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = f.Close()
	}()
	return io.ReadAll(f)
}

func readBounded(r io.Reader, maxBytes int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("%w: limit is %d bytes", ErrPayloadTooLarge, maxBytes)
	}
	return data, nil
}

type stagedFile struct {
	name string
	data []byte
}

func writeFilesStaged(targetDir string, files []stagedFile) error {
	if err := os.MkdirAll(targetDir, 0o750); err != nil {
		return err
	}

	tmpPaths := make([]string, 0, len(files))
	cleanupAll := true
	defer func() {
		if !cleanupAll {
			return
		}
		for _, p := range tmpPaths {
			_ = os.Remove(p)
		}
	}()

	for _, f := range files {
		tmpName, err := createAndSyncTemp(targetDir, f.data)
		if err != nil {
			return fmt.Errorf("stage %s: %w", f.name, err)
		}
		tmpPaths = append(tmpPaths, tmpName)
	}

	for i, f := range files {
		if err := os.Rename(tmpPaths[i], filepath.Join(targetDir, f.name)); err != nil {
			return fmt.Errorf("publish %s: %w", f.name, err)
		}
		tmpPaths[i] = ""
	}
	cleanupAll = false
	return nil
}

func createAndSyncTemp(dir string, data []byte) (string, error) {
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return "", err
	}
	tmpName := tmp.Name()
	closed := false
	cleanup := true
	defer func() {
		if !closed {
			_ = tmp.Close()
		}
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()

	if _, err := tmp.Write(data); err != nil {
		return "", err
	}
	if err := tmp.Sync(); err != nil {
		return "", err
	}
	if err := tmp.Close(); err != nil {
		return "", err
	}
	closed = true
	cleanup = false
	return tmpName, nil
}

func writeFileAtomic(destPath string, data []byte) error {
	dir := filepath.Dir(destPath)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return err
	}
	tmpName, err := createAndSyncTemp(dir, data)
	if err != nil {
		return err
	}
	if err := os.Rename(tmpName, destPath); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return nil
}
