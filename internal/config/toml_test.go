package config

import (
	"testing"

	"github.com/BurntSushi/toml"

	cosmosv1alpha1 "github.com/defer-labs/cosmos-metal-operator/api/v1alpha1"
)

func TestRenderOverlays_DefaultsAndHybridBackend(t *testing.T) {
	overlays, err := RenderOverlays(cosmosv1alpha1.ChainSpec{
		ID:           "cosmoshub-4",
		Binary:       "gaiad",
		Image:        "ghcr.io/cosmos/gaia:v29.2.1",
		DBBackend:    "goleveldb",
		AppDBBackend: "pebbledb",
	})
	if err != nil {
		t.Fatalf("RenderOverlays: %v", err)
	}

	cfg := decodeTOML(t, overlays.ConfigTOML)
	if cfg["db_backend"] != "goleveldb" {
		t.Fatalf("db_backend = %v, want goleveldb", cfg["db_backend"])
	}
	rpc := cfg["rpc"].(map[string]any)
	if rpc["laddr"] != "tcp://0.0.0.0:26657" {
		t.Fatalf("rpc.laddr = %v, want tcp://0.0.0.0:26657", rpc["laddr"])
	}

	app := decodeTOML(t, overlays.AppTOML)
	if app["app-db-backend"] != "pebbledb" {
		t.Fatalf("app-db-backend = %v, want pebbledb", app["app-db-backend"])
	}
	if len(overlays.Hash) != 64 {
		t.Fatalf("expected 64-char sha256 hex hash, got %q", overlays.Hash)
	}
}

func TestRenderOverlays_DeepMergesNestedTables(t *testing.T) {
	overlays, err := RenderOverlays(cosmosv1alpha1.ChainSpec{
		ID:     "cosmoshub-4",
		Binary: "gaiad",
		Image:  "ghcr.io/cosmos/gaia:v29.2.1",
		ConfigTOMLOverrides: `
[rpc]
cors_allowed_origins = ["*"]

[p2p]
max_num_inbound_peers = 40
`,
		AppTOMLOverrides: `
minimum-gas-prices = "0.005uatom"
pruning = "custom"
`,
	})
	if err != nil {
		t.Fatalf("RenderOverlays: %v", err)
	}

	cfg := decodeTOML(t, overlays.ConfigTOML)
	rpc := cfg["rpc"].(map[string]any)
	// Operator default laddr must survive alongside user's cors_allowed_origins!
	if rpc["laddr"] != "tcp://0.0.0.0:26657" {
		t.Fatalf("rpc.laddr clobbered: %v", rpc["laddr"])
	}
	if len(rpc["cors_allowed_origins"].([]any)) != 1 {
		t.Fatalf("unexpected cors_allowed_origins: %v", rpc["cors_allowed_origins"])
	}

	p2p := cfg["p2p"].(map[string]any)
	if p2p["laddr"] != "tcp://0.0.0.0:26656" || p2p["max_num_inbound_peers"] != int64(40) {
		t.Fatalf("unexpected p2p table: %+v", p2p)
	}

	app := decodeTOML(t, overlays.AppTOML)
	if app["app-db-backend"] != "goleveldb" || app["minimum-gas-prices"] != "0.005uatom" {
		t.Fatalf("unexpected app.toml: %+v", app)
	}
}

func TestRenderOverlays_DeterministicHash(t *testing.T) {
	spec := cosmosv1alpha1.ChainSpec{
		ID:                  "cosmoshub-4",
		Binary:              "gaiad",
		Image:               "ghcr.io/cosmos/gaia:v29.2.1",
		ConfigTOMLOverrides: "[p2p]\nmax_num_inbound_peers = 40\nmax_num_outbound_peers = 20\n",
		AppTOMLOverrides:    "pruning = \"nothing\"\nminimum-gas-prices = \"0.001uatom\"\n",
	}

	first, err := RenderOverlays(spec)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 20 {
		got, err := RenderOverlays(spec)
		if err != nil {
			t.Fatal(err)
		}
		if got != first {
			t.Fatalf("non-deterministic output on iteration %d:\ngot:  %+v\nwant: %+v", i, got, first)
		}
	}
}

func TestMergeTOML_PreservesChainDefaults(t *testing.T) {
	chainDefault := []byte(`
moniker = "default"
db_backend = "goleveldb"

[rpc]
laddr = "tcp://127.0.0.1:26657"
max_open_connections = 900
`)
	overlay := []byte(`
[rpc]
laddr = "tcp://0.0.0.0:26657"
`)
	merged, err := MergeTOML(chainDefault, overlay)
	if err != nil {
		t.Fatalf("MergeTOML: %v", err)
	}
	got := decodeTOML(t, string(merged))
	if got["moniker"] != "default" {
		t.Fatalf("moniker lost: %v", got["moniker"])
	}
	rpc := got["rpc"].(map[string]any)
	if rpc["laddr"] != "tcp://0.0.0.0:26657" || rpc["max_open_connections"] != int64(900) {
		t.Fatalf("unexpected merged rpc table: %+v", rpc)
	}
}

func TestRenderOverlays_InvalidTOMLFails(t *testing.T) {
	_, err := RenderOverlays(cosmosv1alpha1.ChainSpec{
		ID:                  "cosmoshub-4",
		Binary:              "gaiad",
		Image:               "ghcr.io/cosmos/gaia:v29.2.1",
		ConfigTOMLOverrides: "this is = [not valid toml",
	})
	if err == nil {
		t.Fatalf("expected error for invalid TOML override")
	}
}

func TestRenderOverlays_RPCEndpointDerivationAndValidation(t *testing.T) {
	validCases := []struct {
		name     string
		override string
		wantPort int32
		wantURL  string
	}{
		{
			name:     "default_listener",
			override: "",
			wantPort: 26657,
			wantURL:  "http://127.0.0.1:26657",
		},
		{
			name:     "non_conflicting_rpc_override",
			override: "[rpc]\nmax_open_connections = 900\n",
			wantPort: 26657,
			wantURL:  "http://127.0.0.1:26657",
		},
		{
			name:     "custom_loopback_port",
			override: "[rpc]\nladdr = \"tcp://127.0.0.1:28657\"\n",
			wantPort: 28657,
			wantURL:  "http://127.0.0.1:28657",
		},
		{
			name:     "custom_wildcard_ipv4_port",
			override: "[rpc]\nladdr = \"tcp://0.0.0.0:28657\"\n",
			wantPort: 28657,
			wantURL:  "http://127.0.0.1:28657",
		},
		{
			name:     "custom_wildcard_ipv6_port",
			override: "[rpc]\nladdr = \"tcp://[::]:28657\"\n",
			wantPort: 28657,
			wantURL:  "http://[::1]:28657",
		},
	}

	for _, tc := range validCases {
		t.Run(tc.name, func(t *testing.T) {
			overlays, err := RenderOverlays(cosmosv1alpha1.ChainSpec{
				ID:                  "cosmoshub-4",
				Binary:              "gaiad",
				Image:               "ghcr.io/cosmos/gaia:v29.2.1",
				ConfigTOMLOverrides: tc.override,
			})
			if err != nil {
				t.Fatalf("RenderOverlays: %v", err)
			}
			if overlays.RPC.Port != tc.wantPort || overlays.RPC.LocalURL != tc.wantURL {
				t.Fatalf("RPC = %+v, want Port=%d LocalURL=%q", overlays.RPC, tc.wantPort, tc.wantURL)
			}
		})
	}

	invalidCases := []struct {
		name     string
		override string
	}{
		{name: "disabled_listener", override: "[rpc]\nladdr = \"\"\n"},
		{name: "unix_socket_listener", override: "[rpc]\nladdr = \"unix:///tmp/rpc.sock\"\n"},
		{name: "zero_port", override: "[rpc]\nladdr = \"tcp://127.0.0.1:0\"\n"},
		{name: "port_out_of_range", override: "[rpc]\nladdr = \"tcp://127.0.0.1:70000\"\n"},
		{name: "non_string_laddr", override: "[rpc]\nladdr = 26657\n"},
		{name: "non_table_rpc", override: "rpc = \"disabled\"\n"},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := RenderOverlays(cosmosv1alpha1.ChainSpec{
				ID:                  "cosmoshub-4",
				Binary:              "gaiad",
				Image:               "ghcr.io/cosmos/gaia:v29.2.1",
				ConfigTOMLOverrides: tc.override,
			}); err == nil {
				t.Fatalf("expected error for %s (%q)", tc.name, tc.override)
			}
		})
	}
}

func decodeTOML(t *testing.T, s string) map[string]any {
	t.Helper()
	out := make(map[string]any)
	if err := toml.Unmarshal([]byte(s), &out); err != nil {
		t.Fatalf("decode TOML: %v\n%s", err, s)
	}
	return out
}
