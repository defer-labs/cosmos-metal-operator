package sidecar

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/defer-labs/cosmos-metal-operator/internal/comet"
)

const (
	// DefaultListenAddr is the default TCP address served by the healthcheck sidecar.
	DefaultListenAddr = ":1251"

	// DefaultRPCURL is the default local CometBFT RPC endpoint inside the node Pod.
	DefaultRPCURL = "http://127.0.0.1:26657"

	// DefaultRPCTimeout is the total timeout budget shared across the local CometBFT
	// /status and /abci_info calls in a single GET /ready request.
	DefaultRPCTimeout = 3 * time.Second
)

// HTTP endpoint paths served by the healthcheck sidecar.
const (
	PathLivez       = "/livez"
	PathReady       = "/ready"
	PathDisk        = "/disk"
	PathUpgradeInfo = "/upgrade-info"
)

// Readiness reason codes reported in ReadyResponse.Reason.
const (
	ReasonReady              = "ready"
	ReasonRPCStatusError     = "rpc_status_error"
	ReasonRPCABCIInfoError   = "rpc_abci_info_error"
	ReasonChainIDMismatch    = "chain_id_mismatch"
	ReasonUpgradeInfoInvalid = "upgrade_info_invalid"
	ReasonUpgradeHalted      = "upgrade_halted"
	ReasonCatchingUp         = "catching_up"
	ReasonNoCommittedBlocks  = "no_committed_blocks"
)

// RPCClient is the subset of comet.Client required by the healthcheck sidecar.
type RPCClient interface {
	Status(ctx context.Context) (*comet.NodeStatus, error)
	ABCIInfo(ctx context.Context) (*comet.ABCIInfo, error)
}

// DiskUsage reports capacity metrics for the backing NVMe filesystem.
type DiskUsage struct {
	Path           string  `json:"path"`
	TotalBytes     uint64  `json:"total_bytes"`
	UsedBytes      uint64  `json:"used_bytes"`
	FreeBytes      uint64  `json:"free_bytes"`
	AvailableBytes uint64  `json:"available_bytes"`
	UsedPercent    float64 `json:"used_percent"`
}

// ReadyResponse is returned by GET /ready for Pod readiness gating and diagnostics.
type ReadyResponse struct {
	Ready               bool               `json:"ready"`
	Reason              string             `json:"reason"`
	Network             string             `json:"network,omitzero"`
	LatestBlockHeight   int64              `json:"latest_block_height,omitzero"`
	ABCILastBlockHeight int64              `json:"abci_last_block_height,omitzero"`
	CatchingUp          bool               `json:"catching_up"`
	UpgradeHalted       bool               `json:"upgrade_halted"`
	UpgradeInfo         *comet.UpgradeInfo `json:"upgrade_info,omitzero"`
	Error               string             `json:"error,omitzero"`
}

// Config configures the in-Pod healthcheck sidecar HTTP handler.
type Config struct {
	HomeDir         string
	RPCURL          string
	ExpectedChainID string
	RequireSynced   bool
	RPCTimeout      time.Duration
	RPCClient       RPCClient
	DiskStat        func(path string) (DiskUsage, error)
	Logger          *slog.Logger
}

// Server serves /livez, /ready, /disk, and /upgrade-info for a single CosmosNode Pod.
type Server struct {
	homeDir         string
	dataDir         string
	expectedChainID string
	requireSynced   bool
	rpcTimeout      time.Duration
	rpc             RPCClient
	diskStat        func(path string) (DiskUsage, error)
	logger          *slog.Logger
	mux             *http.ServeMux
}

// NewServer constructs a validated healthcheck sidecar HTTP server.
func NewServer(cfg Config) (*Server, error) {
	if strings.TrimSpace(cfg.HomeDir) == "" {
		return nil, errors.New("homeDir is required")
	}
	rpcTimeout := cfg.RPCTimeout
	if rpcTimeout <= 0 {
		rpcTimeout = DefaultRPCTimeout
	}

	rpcClient := cfg.RPCClient
	if rpcClient == nil {
		rpcURL := strings.TrimSpace(cfg.RPCURL)
		if rpcURL == "" {
			rpcURL = DefaultRPCURL
		}
		rpcClient = comet.NewClient(rpcURL, &http.Client{Timeout: rpcTimeout})
	}

	diskStat := cfg.DiskStat
	if diskStat == nil {
		diskStat = StatFS
	}

	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	homeDir := filepath.Clean(cfg.HomeDir)
	s := &Server{
		homeDir:         homeDir,
		dataDir:         filepath.Join(homeDir, "data"),
		expectedChainID: strings.TrimSpace(cfg.ExpectedChainID),
		requireSynced:   cfg.RequireSynced,
		rpcTimeout:      rpcTimeout,
		rpc:             rpcClient,
		diskStat:        diskStat,
		logger:          logger,
		mux:             http.NewServeMux(),
	}

	s.mux.HandleFunc("GET "+PathLivez, s.handleLivez)
	s.mux.HandleFunc("GET "+PathReady, s.handleReady)
	s.mux.HandleFunc("GET "+PathDisk, s.handleDisk)
	s.mux.HandleFunc("GET "+PathUpgradeInfo, s.handleUpgradeInfo)
	return s, nil
}

// Handler returns the http.Handler serving all sidecar endpoints.
func (s *Server) Handler() http.Handler {
	return s.mux
}

func (s *Server) handleLivez(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleReady(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), s.rpcTimeout)
	defer cancel()

	status, err := s.rpc.Status(ctx)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, ReadyResponse{
			Ready:  false,
			Reason: ReasonRPCStatusError,
			Error:  err.Error(),
		})
		return
	}

	abciInfo, err := s.rpc.ABCIInfo(ctx)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, ReadyResponse{
			Ready:             false,
			Reason:            ReasonRPCABCIInfoError,
			Network:           status.Network,
			LatestBlockHeight: status.LatestBlockHeight,
			CatchingUp:        status.CatchingUp,
			Error:             err.Error(),
		})
		return
	}

	resp := ReadyResponse{
		Network:             status.Network,
		LatestBlockHeight:   status.LatestBlockHeight,
		ABCILastBlockHeight: abciInfo.LastBlockHeight,
		CatchingUp:          status.CatchingUp,
	}

	if s.expectedChainID != "" && status.Network != s.expectedChainID {
		resp.Reason = ReasonChainIDMismatch
		resp.Error = fmt.Sprintf("node network %q does not match expected %q", status.Network, s.expectedChainID)
		writeJSON(w, http.StatusServiceUnavailable, resp)
		return
	}

	upgradeInfo, upgradeErr := comet.ReadUpgradeInfo(s.dataDir)
	if upgradeErr != nil && !errors.Is(upgradeErr, os.ErrNotExist) {
		resp.Reason = ReasonUpgradeInfoInvalid
		resp.Error = upgradeErr.Error()
		writeJSON(w, http.StatusServiceUnavailable, resp)
		return
	}
	if upgradeInfo != nil {
		resp.UpgradeInfo = upgradeInfo
		// At a CometBFT v0.38 upgrade halt at height H, /status can report latest_block_height=H
		// and catching_up=false while /abci_info remains at H-1. Treat any pending upgrade-info
		// whose height exceeds the application's committed height as halted/unready.
		if upgradeInfo.Height > abciInfo.LastBlockHeight {
			resp.UpgradeHalted = true
			resp.Reason = ReasonUpgradeHalted
			writeJSON(w, http.StatusServiceUnavailable, resp)
			return
		}
	}

	if s.requireSynced {
		if status.CatchingUp {
			resp.Reason = ReasonCatchingUp
			writeJSON(w, http.StatusServiceUnavailable, resp)
			return
		}
		if abciInfo.LastBlockHeight <= 0 {
			resp.Reason = ReasonNoCommittedBlocks
			writeJSON(w, http.StatusServiceUnavailable, resp)
			return
		}
	}

	resp.Ready = true
	resp.Reason = ReasonReady
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleDisk(w http.ResponseWriter, _ *http.Request) {
	usage, err := s.diskStat(s.homeDir)
	if err != nil {
		s.logger.Error("disk stat failed", "path", s.homeDir, "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{
			"error": err.Error(),
		})
		return
	}
	writeJSON(w, http.StatusOK, usage)
}

func (s *Server) handleUpgradeInfo(w http.ResponseWriter, _ *http.Request) {
	info, err := comet.ReadUpgradeInfo(s.dataDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			writeJSON(w, http.StatusNotFound, map[string]any{
				"present": false,
				"error":   "upgrade-info.json not found",
			})
			return
		}
		s.logger.Error("failed reading upgrade-info.json", "dataDir", s.dataDir, "err", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{
			"error": err.Error(),
		})
		return
	}
	writeJSON(w, http.StatusOK, info)
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	body, err := json.Marshal(payload)
	if err != nil {
		http.Error(w, `{"error":"internal marshal error"}`, http.StatusInternalServerError)
		return
	}
	body = append(body, '\n')
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}
