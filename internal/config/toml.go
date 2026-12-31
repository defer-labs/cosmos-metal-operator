package config

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"

	"github.com/BurntSushi/toml"

	cosmosv1alpha1 "github.com/defer-labs/cosmos-metal-operator/api/v1alpha1"
)

const (
	ConfigOverlayKey = "config-overlay.toml"
	AppOverlayKey    = "app-overlay.toml"
)

// RPCEndpoint describes the effective CometBFT RPC listener derived from config-overlay.toml.
type RPCEndpoint struct {
	Port     int32
	LocalURL string
}

// Overlays holds the rendered TOML overlay files, effective RPC endpoint, and deterministic content hash.
type Overlays struct {
	ConfigTOML string
	AppTOML    string
	Hash       string
	RPC        RPCEndpoint
}

// RenderOverlays builds deterministic config-overlay.toml and app-overlay.toml
// content from a CosmosNode's ChainSpec, applying user TOML overrides last.
func RenderOverlays(chain cosmosv1alpha1.ChainSpec) (Overlays, error) {
	dbBackend := chain.DBBackend
	if dbBackend == "" {
		dbBackend = "goleveldb"
	}
	appDBBackend := chain.AppDBBackend
	if appDBBackend == "" {
		appDBBackend = dbBackend
	}

	// Base CometBFT config.toml overlay managed by the operator.
	configBase := map[string]any{
		"db_backend": dbBackend,
		"rpc": map[string]any{
			"laddr": "tcp://0.0.0.0:26657",
		},
		"p2p": map[string]any{
			"laddr": "tcp://0.0.0.0:26656",
		},
	}

	// Base Cosmos SDK app.toml overlay managed by the operator.
	appBase := map[string]any{
		"app-db-backend": appDBBackend,
	}

	configBytes, err := mergeMapWithTOML(configBase, chain.ConfigTOMLOverrides)
	if err != nil {
		return Overlays{}, fmt.Errorf("render %s: %w", ConfigOverlayKey, err)
	}
	rpcEndpoint, err := extractRPCEndpoint(configBase)
	if err != nil {
		return Overlays{}, fmt.Errorf("validate %s rpc.laddr: %w", ConfigOverlayKey, err)
	}
	appBytes, err := mergeMapWithTOML(appBase, chain.AppTOMLOverrides)
	if err != nil {
		return Overlays{}, fmt.Errorf("render %s: %w", AppOverlayKey, err)
	}

	return Overlays{
		ConfigTOML: string(configBytes),
		AppTOML:    string(appBytes),
		Hash:       HashOverlays(configBytes, appBytes),
		RPC:        rpcEndpoint,
	}, nil
}

func extractRPCEndpoint(cfg map[string]any) (RPCEndpoint, error) {
	rpcTable, ok := cfg["rpc"].(map[string]any)
	if !ok {
		return RPCEndpoint{}, errors.New("[rpc] section must be a TOML table")
	}
	rawLaddr, ok := rpcTable["laddr"].(string)
	if !ok {
		return RPCEndpoint{}, errors.New("rpc.laddr must be a string")
	}
	laddr := strings.TrimSpace(rawLaddr)
	if laddr == "" {
		return RPCEndpoint{}, errors.New("rpc.laddr must not be empty; CometBFT RPC is required for healthcheck")
	}

	u, err := url.Parse(laddr)
	if err != nil {
		return RPCEndpoint{}, fmt.Errorf("parse %q: %w", rawLaddr, err)
	}
	if u.Scheme != "tcp" {
		return RPCEndpoint{}, fmt.Errorf("rpc.laddr %q must use tcp:// scheme", rawLaddr)
	}
	if u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return RPCEndpoint{}, fmt.Errorf("rpc.laddr %q must be tcp://host:port without path or query", rawLaddr)
	}
	portStr := u.Port()
	if portStr == "" {
		return RPCEndpoint{}, fmt.Errorf("rpc.laddr %q must specify an explicit TCP port", rawLaddr)
	}
	portNum, err := strconv.ParseInt(portStr, 10, 32)
	if err != nil || portNum < 1 || portNum > 65535 {
		return RPCEndpoint{}, fmt.Errorf("rpc.laddr %q has invalid TCP port %q", rawLaddr, portStr)
	}

	host := u.Hostname()
	switch host {
	case "", "0.0.0.0":
		host = "127.0.0.1"
	case "::":
		host = "::1"
	}

	hostPort := fmt.Sprintf("%s:%d", host, portNum)
	if strings.Contains(host, ":") {
		hostPort = fmt.Sprintf("[%s]:%d", host, portNum)
	}

	return RPCEndpoint{
		Port:     int32(portNum),
		LocalURL: "http://" + hostPort,
	}, nil
}

// HashOverlays computes the deterministic SHA-256 content hash for a pair of rendered
// config-overlay.toml and app-overlay.toml documents.
func HashOverlays(configBytes, appBytes []byte) string {
	sum := sha256.New()
	sum.Write([]byte(ConfigOverlayKey))
	sum.Write([]byte{0})
	sum.Write(configBytes)
	sum.Write([]byte{0})
	sum.Write([]byte(AppOverlayKey))
	sum.Write([]byte{0})
	sum.Write(appBytes)
	return hex.EncodeToString(sum.Sum(nil))
}

// MergeTOML deep-merges two TOML documents (overlay keys override base keys, while
// preserving sibling keys inside nested tables) and returns deterministically encoded TOML.
func MergeTOML(base, overlay []byte) ([]byte, error) {
	baseMap := make(map[string]any)
	if len(bytes.TrimSpace(base)) > 0 {
		if err := toml.Unmarshal(base, &baseMap); err != nil {
			return nil, fmt.Errorf("parse base TOML: %w", err)
		}
	}
	return mergeMapWithTOML(baseMap, string(overlay))
}

func mergeMapWithTOML(base map[string]any, overlayTOML string) ([]byte, error) {
	if strings.TrimSpace(overlayTOML) != "" {
		overrideMap := make(map[string]any)
		if err := toml.Unmarshal([]byte(overlayTOML), &overrideMap); err != nil {
			return nil, fmt.Errorf("parse override TOML: %w", err)
		}
		deepMerge(base, overrideMap)
	}

	var buf bytes.Buffer
	enc := toml.NewEncoder(&buf)
	if err := enc.Encode(base); err != nil {
		return nil, fmt.Errorf("encode TOML: %w", err)
	}
	return buf.Bytes(), nil
}

// deepMerge recursively merges src into dst. Nested tables (map[string]any) are merged
// key-by-key; scalar values and arrays in src replace the value in dst.
func deepMerge(dst, src map[string]any) {
	for k, v := range src {
		srcMap, srcIsMap := v.(map[string]any)
		if srcIsMap {
			if dstMap, dstIsMap := dst[k].(map[string]any); dstIsMap {
				deepMerge(dstMap, srcMap)
				continue
			}
		}
		dst[k] = v
	}
}
