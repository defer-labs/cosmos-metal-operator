package sidecar

import (
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/defer-labs/cosmos-metal-operator/internal/comet"
)

type fakeRPC struct {
	status    *comet.NodeStatus
	statusErr error
	abci      *comet.ABCIInfo
	abciErr   error
}

func (f *fakeRPC) Status(_ context.Context) (*comet.NodeStatus, error) {
	if f.statusErr != nil {
		return nil, f.statusErr
	}
	return f.status, nil
}

func (f *fakeRPC) ABCIInfo(_ context.Context) (*comet.ABCIInfo, error) {
	if f.abciErr != nil {
		return nil, f.abciErr
	}
	return f.abci, nil
}

func discardLogger() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

func TestServer_ReadyStates(t *testing.T) {
	cases := []struct {
		name            string
		requireSynced   bool
		expectedChainID string
		rpc             *fakeRPC
		upgradeJSON     string
		wantCode        int
		wantReady       bool
		wantReason      string
		wantHalted      bool
	}{
		{
			name:            "synced_and_healthy",
			requireSynced:   true,
			expectedChainID: "cosmoshub-4",
			rpc: &fakeRPC{
				status: &comet.NodeStatus{Network: "cosmoshub-4", LatestBlockHeight: 1000, CatchingUp: false},
				abci:   &comet.ABCIInfo{LastBlockHeight: 1000},
			},
			wantCode:   http.StatusOK,
			wantReady:  true,
			wantReason: ReasonReady,
		},
		{
			name:          "catching_up_blocks_ready_when_require_synced",
			requireSynced: true,
			rpc: &fakeRPC{
				status: &comet.NodeStatus{Network: "cosmoshub-4", LatestBlockHeight: 500, CatchingUp: true},
				abci:   &comet.ABCIInfo{LastBlockHeight: 500},
			},
			wantCode:   http.StatusServiceUnavailable,
			wantReady:  false,
			wantReason: ReasonCatchingUp,
		},
		{
			name:          "catching_up_allowed_when_require_synced_false",
			requireSynced: false,
			rpc: &fakeRPC{
				status: &comet.NodeStatus{Network: "cosmoshub-4", LatestBlockHeight: 0, CatchingUp: true},
				abci:   &comet.ABCIInfo{LastBlockHeight: 0},
			},
			wantCode:   http.StatusOK,
			wantReady:  true,
			wantReason: ReasonReady,
		},
		{
			name:          "height_zero_not_ready_when_require_synced",
			requireSynced: true,
			rpc: &fakeRPC{
				status: &comet.NodeStatus{Network: "cosmoshub-4", LatestBlockHeight: 0, CatchingUp: false},
				abci:   &comet.ABCIInfo{LastBlockHeight: 0},
			},
			wantCode:   http.StatusServiceUnavailable,
			wantReady:  false,
			wantReason: ReasonNoCommittedBlocks,
		},
		{
			name:          "cometbft_v038_upgrade_halt_running_process",
			requireSynced: true,
			rpc: &fakeRPC{
				// CometBFT v0.38 empirical halt signature: /status reports H and catching_up=false,
				// while /abci_info stays at H-1 and upgrade-info.json exists for height H.
				status: &comet.NodeStatus{Network: "cosmoshub-4", LatestBlockHeight: 8500000, CatchingUp: false},
				abci:   &comet.ABCIInfo{LastBlockHeight: 8499999},
			},
			upgradeJSON: `{"name":"v29","height":8500000}`,
			wantCode:    http.StatusServiceUnavailable,
			wantReady:   false,
			wantReason:  ReasonUpgradeHalted,
			wantHalted:  true,
		},
		{
			name:          "upgrade_halt_blocks_even_when_require_synced_false",
			requireSynced: false,
			rpc: &fakeRPC{
				status: &comet.NodeStatus{Network: "cosmoshub-4", LatestBlockHeight: 8500000, CatchingUp: false},
				abci:   &comet.ABCIInfo{LastBlockHeight: 8499999},
			},
			upgradeJSON: `{"name":"v29","height":8500000}`,
			wantCode:    http.StatusServiceUnavailable,
			wantReady:   false,
			wantReason:  ReasonUpgradeHalted,
			wantHalted:  true,
		},
		{
			name:          "stale_applied_upgrade_info_does_not_block_ready",
			requireSynced: true,
			rpc: &fakeRPC{
				status: &comet.NodeStatus{Network: "cosmoshub-4", LatestBlockHeight: 8500010, CatchingUp: false},
				abci:   &comet.ABCIInfo{LastBlockHeight: 8500010},
			},
			upgradeJSON: `{"name":"v29","height":8500000}`,
			wantCode:    http.StatusOK,
			wantReady:   true,
			wantReason:  ReasonReady,
		},
		{
			name:          "corrupt_upgrade_info_fails_closed",
			requireSynced: true,
			rpc: &fakeRPC{
				status: &comet.NodeStatus{Network: "cosmoshub-4", LatestBlockHeight: 1000, CatchingUp: false},
				abci:   &comet.ABCIInfo{LastBlockHeight: 1000},
			},
			upgradeJSON: `{"name":`,
			wantCode:    http.StatusServiceUnavailable,
			wantReady:   false,
			wantReason:  ReasonUpgradeInfoInvalid,
		},
		{
			name:            "chain_id_mismatch",
			requireSynced:   true,
			expectedChainID: "cosmoshub-4",
			rpc: &fakeRPC{
				status: &comet.NodeStatus{Network: "other-chain-1", LatestBlockHeight: 1000, CatchingUp: false},
				abci:   &comet.ABCIInfo{LastBlockHeight: 1000},
			},
			wantCode:   http.StatusServiceUnavailable,
			wantReady:  false,
			wantReason: ReasonChainIDMismatch,
		},
		{
			name:          "rpc_status_unreachable",
			requireSynced: true,
			rpc: &fakeRPC{
				statusErr: errors.New("connection refused"),
			},
			wantCode:   http.StatusServiceUnavailable,
			wantReady:  false,
			wantReason: ReasonRPCStatusError,
		},
		{
			name:          "rpc_abci_info_unreachable",
			requireSynced: true,
			rpc: &fakeRPC{
				status:  &comet.NodeStatus{Network: "cosmoshub-4", LatestBlockHeight: 1000, CatchingUp: false},
				abciErr: errors.New("abci timeout"),
			},
			wantCode:   http.StatusServiceUnavailable,
			wantReady:  false,
			wantReason: ReasonRPCABCIInfoError,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			if tc.upgradeJSON != "" {
				dataDir := filepath.Join(home, "data")
				if err := os.MkdirAll(dataDir, 0o750); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dataDir, comet.UpgradeInfoFilename), []byte(tc.upgradeJSON), 0o600); err != nil {
					t.Fatal(err)
				}
			}

			srv, err := NewServer(Config{
				HomeDir:         home,
				ExpectedChainID: tc.expectedChainID,
				RequireSynced:   tc.requireSynced,
				RPCClient:       tc.rpc,
				Logger:          discardLogger(),
			})
			if err != nil {
				t.Fatal(err)
			}

			rec := httptest.NewRecorder()
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, PathReady, http.NoBody)
			srv.Handler().ServeHTTP(rec, req)

			if rec.Code != tc.wantCode {
				t.Fatalf("status code = %d, want %d; body=%s", rec.Code, tc.wantCode, rec.Body.String())
			}
			var got ReadyResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
				t.Fatalf("decode response: %v", err)
			}
			if got.Ready != tc.wantReady || got.Reason != tc.wantReason || got.UpgradeHalted != tc.wantHalted {
				t.Fatalf("unexpected ReadyResponse: got=%+v want ready=%v reason=%q halted=%v",
					got, tc.wantReady, tc.wantReason, tc.wantHalted)
			}
		})
	}
}

func TestServer_DiskAndUpgradeInfoAndLivez(t *testing.T) {
	home := t.TempDir()
	srv, err := NewServer(Config{
		HomeDir:   home,
		RPCClient: &fakeRPC{statusErr: errors.New("node crashed")},
		Logger:    discardLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. /livez returns 200 even when node RPC is down.
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, PathLivez, http.NoBody))
	if rec.Code != http.StatusOK {
		t.Fatalf("/livez status = %d, want 200", rec.Code)
	}

	// 2. /disk reads real StatFS for home dir cleanly.
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, PathDisk, http.NoBody))
	if rec.Code != http.StatusOK {
		t.Fatalf("/disk status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var usage DiskUsage
	if err := json.Unmarshal(rec.Body.Bytes(), &usage); err != nil {
		t.Fatalf("decode /disk: %v", err)
	}
	if usage.Path != home || usage.TotalBytes == 0 {
		t.Fatalf("unexpected /disk response: %+v", usage)
	}

	// 3. /upgrade-info returns 404 when absent (even when data/ doesn't exist yet).
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, PathUpgradeInfo, http.NoBody))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("/upgrade-info absent status = %d, want 404", rec.Code)
	}

	// 4. /upgrade-info returns 200 with parsed upgrade info even while node RPC is down (CrashLoopBackOff).
	dataDir := filepath.Join(home, "data")
	if err := os.MkdirAll(dataDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dataDir, comet.UpgradeInfoFilename), []byte(`{"name":"v30","height":9000000,"info":"{}"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, PathUpgradeInfo, http.NoBody))
	if rec.Code != http.StatusOK {
		t.Fatalf("/upgrade-info present status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var info comet.UpgradeInfo
	if err := json.Unmarshal(rec.Body.Bytes(), &info); err != nil {
		t.Fatalf("decode /upgrade-info: %v", err)
	}
	if info.Name != "v30" || info.Height != 9000000 {
		t.Fatalf("unexpected UpgradeInfo: %+v", info)
	}

	// 5. /upgrade-info returns 500 on malformed file (never 404).
	if err := os.WriteFile(filepath.Join(dataDir, comet.UpgradeInfoFilename), []byte(`{corrupt`), 0o600); err != nil {
		t.Fatal(err)
	}
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, PathUpgradeInfo, http.NoBody))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("/upgrade-info corrupt status = %d, want 500", rec.Code)
	}

	// 6. Non-GET/HEAD methods rejected with 405 Method Not Allowed.
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodPost, PathReady, http.NoBody))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /ready status = %d, want 405", rec.Code)
	}
}

func TestServer_DiskStatErrorReturns500(t *testing.T) {
	srv, err := NewServer(Config{
		HomeDir:   t.TempDir(),
		RPCClient: &fakeRPC{},
		DiskStat: func(string) (DiskUsage, error) {
			return DiskUsage{}, errors.New("io error")
		},
		Logger: discardLogger(),
	})
	if err != nil {
		t.Fatal(err)
	}

	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, PathDisk, http.NoBody))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("/disk error status = %d, want 500", rec.Code)
	}
}

type slowRPC struct {
	delay time.Duration
}

func (s *slowRPC) sleep(ctx context.Context) error {
	t := time.NewTimer(s.delay)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *slowRPC) Status(ctx context.Context) (*comet.NodeStatus, error) {
	if err := s.sleep(ctx); err != nil {
		return nil, err
	}
	return &comet.NodeStatus{Network: "cosmoshub-4", LatestBlockHeight: 10, CatchingUp: false}, nil
}

func (s *slowRPC) ABCIInfo(ctx context.Context) (*comet.ABCIInfo, error) {
	if err := s.sleep(ctx); err != nil {
		return nil, err
	}
	return &comet.ABCIInfo{LastBlockHeight: 10}, nil
}

func TestServer_ReadyEnforcesSharedRPCTimeoutBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Each sequential RPC call takes 650ms (1.3s combined):
		// a 1s shared budget fails during /abci_info, while a 2s budget succeeds.
		tightSrv, err := NewServer(Config{
			HomeDir:       t.TempDir(),
			RequireSynced: true,
			RPCTimeout:    time.Second,
			RPCClient:     &slowRPC{delay: 650 * time.Millisecond},
			Logger:        discardLogger(),
		})
		if err != nil {
			t.Fatal(err)
		}
		rec := httptest.NewRecorder()
		tightSrv.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, PathReady, http.NoBody))
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503 when combined calls exceed shared RPCTimeout, got %d (%s)", rec.Code, rec.Body.String())
		}
		var tightBody ReadyResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &tightBody); err != nil {
			t.Fatal(err)
		}
		if tightBody.Reason != ReasonRPCABCIInfoError {
			t.Fatalf("expected %s on second-call deadline expiry, got %+v", ReasonRPCABCIInfoError, tightBody)
		}

		generousSrv, err := NewServer(Config{
			HomeDir:       t.TempDir(),
			RequireSynced: true,
			RPCTimeout:    2 * time.Second,
			RPCClient:     &slowRPC{delay: 650 * time.Millisecond},
			Logger:        discardLogger(),
		})
		if err != nil {
			t.Fatal(err)
		}
		rec = httptest.NewRecorder()
		generousSrv.Handler().ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, PathReady, http.NoBody))
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 when combined calls fit within shared RPCTimeout, got %d (%s)", rec.Code, rec.Body.String())
		}
	})
}
