package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/defer-labs/cosmos-metal-operator/internal/bootstrap"
)

// ExitCodeConfigHashMismatch is returned by config-merge when the mounted ConfigMap overlays
// no longer match the Pod's expected revision hash so the controller can recover the stale Pod.
const ExitCodeConfigHashMismatch = 4

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, os.Args[1:], logger); err != nil {
		logger.Error("node-agent failed", "err", err)
		os.Exit(exitCodeForError(err))
	}
}

func exitCodeForError(err error) int {
	if errors.Is(err, bootstrap.ErrConfigHashMismatch) {
		return ExitCodeConfigHashMismatch
	}
	return 1
}

func run(ctx context.Context, args []string, logger *slog.Logger) error {
	if len(args) == 0 {
		return errors.New("subcommand required: bootstrap | config-merge")
	}

	switch args[0] {
	case "bootstrap":
		return runBootstrap(ctx, args[1:], logger)
	case "config-merge":
		return runConfigMerge(args[1:], logger)
	default:
		return fmt.Errorf("unknown subcommand %q (expected bootstrap or config-merge)", args[0])
	}
}

func runBootstrap(ctx context.Context, args []string, logger *slog.Logger) error {
	fs := flag.NewFlagSet("bootstrap", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	var (
		home          string
		chainID       string
		genesisURL    string
		genesisSHA256 string
		addrbookURL   string
		maxBytes      int64
		maxRawBytes   int64
		timeout       time.Duration
	)
	fs.StringVar(&home, "home", "", "Chain home directory (e.g. /chain).")
	fs.StringVar(&chainID, "chain-id", "", "Expected genesis chain_id (required when --genesis-url is set).")
	fs.StringVar(&genesisURL, "genesis-url", "", "Optional HTTP(S) URL for genesis.json (plain or .gz).")
	fs.StringVar(&genesisSHA256, "genesis-sha256", "", "Optional expected 64-hex SHA-256 of decoded genesis.json.")
	fs.StringVar(&addrbookURL, "addrbook-url", "", "Optional HTTP(S) URL for addrbook.json (plain or .gz).")
	fs.Int64Var(&maxBytes, "max-bytes", bootstrap.DefaultMaxBytes, "Maximum decompressed payload size in bytes (also default raw limit).")
	fs.Int64Var(&maxRawBytes, "max-raw-bytes", 0, "Optional maximum raw HTTP transfer size in bytes (defaults to --max-bytes).")
	fs.DurationVar(&timeout, "timeout", bootstrap.DefaultTimeout, "HTTP request timeout.")

	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("parse bootstrap flags: %w", err)
	}
	if strings.TrimSpace(home) == "" {
		return errors.New("--home is required")
	}
	if genesisSHA256 != "" && genesisURL == "" {
		return errors.New("--genesis-sha256 requires --genesis-url")
	}
	if genesisURL != "" && strings.TrimSpace(chainID) == "" {
		return errors.New("--chain-id is required when --genesis-url is set")
	}

	configDir := filepath.Join(home, "config")
	if genesisURL != "" {
		res, err := bootstrap.FetchJSON(ctx, bootstrap.FetchOptions{
			URL:             genesisURL,
			DestPath:        filepath.Join(configDir, "genesis.json"),
			ExpectedSHA256:  genesisSHA256,
			ExpectedChainID: chainID,
			MarkerPath:      filepath.Join(configDir, bootstrap.GenesisMarkerFilename),
			MaxBytes:        maxBytes,
			MaxRawBytes:     maxRawBytes,
			Timeout:         timeout,
		})
		if err != nil {
			return fmt.Errorf("fetch genesis: %w", err)
		}
		logger.Info("genesis ready",
			"skipped", res.Skipped,
			"sha256", res.SHA256,
			"bytes", res.Bytes,
		)
	}

	if addrbookURL != "" {
		res, err := bootstrap.FetchJSON(ctx, bootstrap.FetchOptions{
			URL:         addrbookURL,
			DestPath:    filepath.Join(configDir, "addrbook.json"),
			IfMissing:   true,
			MaxBytes:    maxBytes,
			MaxRawBytes: maxRawBytes,
			Timeout:     timeout,
		})
		if err != nil {
			return fmt.Errorf("fetch addrbook: %w", err)
		}
		logger.Info("addrbook ready",
			"skipped", res.Skipped,
			"sha256", res.SHA256,
			"bytes", res.Bytes,
		)
	}

	return nil
}

func runConfigMerge(args []string, logger *slog.Logger) error {
	fs := flag.NewFlagSet("config-merge", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	var (
		defaultsDir  string
		overlayDir   string
		targetDir    string
		expectedHash string
	)
	fs.StringVar(&defaultsDir, "defaults-dir", "", "Directory containing chain-generated default config.toml and app.toml.")
	fs.StringVar(&overlayDir, "overlay-dir", "", "Directory containing rendered config-overlay.toml and app-overlay.toml.")
	fs.StringVar(&targetDir, "target-dir", "", "Destination config directory (e.g. /chain/config).")
	fs.StringVar(&expectedHash, "expected-hash", "", "Optional expected SHA-256 hash of the mounted overlay files.")

	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("parse config-merge flags: %w", err)
	}
	if err := bootstrap.MergeConfigDir(defaultsDir, overlayDir, targetDir, expectedHash); err != nil {
		return fmt.Errorf("config-merge: %w", err)
	}
	logger.Info("config merged",
		"defaultsDir", defaultsDir,
		"overlayDir", overlayDir,
		"targetDir", targetDir,
	)
	return nil
}
