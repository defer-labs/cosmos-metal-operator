package comet

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
)

func TestClient_StatusAndABCIInfo(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/status":
			_, _ = w.Write([]byte(`{
				"jsonrpc":"2.0",
				"result":{
					"node_info":{"id":"abc123","network":"cosmoshub-4"},
					"sync_info":{"latest_block_height":"8500000","catching_up":false}
				}
			}`))
		case "/abci_info":
			_, _ = w.Write([]byte(`{
				"jsonrpc":"2.0",
				"result":{
					"response":{
						"data":"gaia",
						"version":"v22.0.0",
						"app_version":"22",
						"last_block_height":"8499999",
						"last_block_app_hash":"DEADBEEF"
					}
				}
			}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewClient(srv.URL, srv.Client())
	ctx := context.Background()

	st, err := c.Status(ctx)
	if err != nil {
		t.Fatalf("Status: %v", err)
	}
	if st.Network != "cosmoshub-4" || st.LatestBlockHeight != 8500000 || st.CatchingUp {
		t.Fatalf("unexpected status: %+v", st)
	}

	info, err := c.ABCIInfo(ctx)
	if err != nil {
		t.Fatalf("ABCIInfo: %v", err)
	}
	// Note: simulates the Round 2 case where CometBFT /status is H while ABCI is H-1.
	if info.LastBlockHeight != 8499999 || info.AppVersion != 22 {
		t.Fatalf("unexpected abci_info: %+v", info)
	}
}

func TestClient_CurrentPlanAndAppliedPlan(t *testing.T) {
	// Build protobuf QueryCurrentPlanResponse { Plan { name: "v3", height: 8500000, info: "{}" } }.
	var planBuf []byte
	planBuf = protowire.AppendTag(planBuf, 1, protowire.BytesType)
	planBuf = protowire.AppendString(planBuf, "v3")
	planBuf = protowire.AppendTag(planBuf, 3, protowire.VarintType)
	planBuf = protowire.AppendVarint(planBuf, 8500000)
	planBuf = protowire.AppendTag(planBuf, 4, protowire.BytesType)
	planBuf = protowire.AppendString(planBuf, `{"binaries":{}}`)

	var currentResp []byte
	currentResp = protowire.AppendTag(currentResp, 1, protowire.BytesType)
	currentResp = protowire.AppendBytes(currentResp, planBuf)

	var appliedResp []byte
	appliedResp = protowire.AppendTag(appliedResp, 1, protowire.VarintType)
	appliedResp = protowire.AppendVarint(appliedResp, 8500000)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/abci_query" {
			http.NotFound(w, r)
			return
		}
		path := r.URL.Query().Get("path")
		switch path {
		case `"/cosmos.upgrade.v1beta1.Query/CurrentPlan"`:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"result": map[string]any{
					"response": map[string]any{
						"code":  0,
						"value": base64.StdEncoding.EncodeToString(currentResp),
					},
				},
			})
		case `"/cosmos.upgrade.v1beta1.Query/AppliedPlan"`:
			wantHex := "0x" + hex.EncodeToString(encodeAppliedPlanRequest("v3"))
			val := ""
			if r.URL.Query().Get("data") == wantHex {
				val = base64.StdEncoding.EncodeToString(appliedResp)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"result": map[string]any{
					"response": map[string]any{
						"code":  0,
						"value": val,
					},
				},
			})
		default:
			t.Fatalf("unexpected abci_query path: %s", path)
		}
	}))
	defer srv.Close()

	c := NewClient(srv.URL, srv.Client())
	ctx := context.Background()

	plan, ok, err := c.CurrentPlan(ctx)
	if err != nil {
		t.Fatalf("CurrentPlan: %v", err)
	}
	if !ok || plan.Name != "v3" || plan.Height != 8500000 {
		t.Fatalf("unexpected plan: ok=%v plan=%+v", ok, plan)
	}

	h, err := c.AppliedPlan(ctx, "v3")
	if err != nil {
		t.Fatalf("AppliedPlan(v3): %v", err)
	}
	if h != 8500000 {
		t.Fatalf("AppliedPlan(v3): got %d, want 8500000", h)
	}

	hNone, err := c.AppliedPlan(ctx, "v99")
	if err != nil {
		t.Fatalf("AppliedPlan(v99): %v", err)
	}
	if hNone != 0 {
		t.Fatalf("AppliedPlan(v99): got %d, want 0", hNone)
	}
}

func TestReadUpgradeInfo(t *testing.T) {
	dir := t.TempDir()
	_, err := ReadUpgradeInfo(dir)
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected ErrNotExist, got %v", err)
	}

	content := `{"name":"v3","time":"0001-01-01T00:00:00Z","height":8500000,"info":"test"}`
	if err := os.WriteFile(filepath.Join(dir, UpgradeInfoFilename), []byte(content), 0o444); err != nil {
		t.Fatal(err)
	}
	info, err := ReadUpgradeInfo(dir)
	if err != nil {
		t.Fatalf("ReadUpgradeInfo: %v", err)
	}
	if info.Name != "v3" || info.Height != 8500000 {
		t.Fatalf("unexpected UpgradeInfo: %+v", info)
	}
}

func TestClient_RejectsMalformedEmptyOrNullResponses(t *testing.T) {
	bodies := []string{
		`{}`,
		`{"jsonrpc":"2.0","result":null}`,
		`{"jsonrpc":"2.0","result":{}}`,
	}
	for _, body := range bodies {
		t.Run(body, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(body))
			}))
			defer srv.Close()

			c := NewClient(srv.URL, srv.Client())
			ctx := context.Background()

			if _, err := c.Status(ctx); err == nil {
				t.Fatalf("Status(%s): expected error, got nil", body)
			}
			if _, err := c.ABCIInfo(ctx); err == nil {
				t.Fatalf("ABCIInfo(%s): expected error, got nil", body)
			}
			if _, _, err := c.CurrentPlan(ctx); err == nil {
				t.Fatalf("CurrentPlan(%s): expected error, got nil", body)
			}
			if _, err := c.AppliedPlan(ctx, "v3"); err == nil {
				t.Fatalf("AppliedPlan(%s): expected error, got nil", body)
			}
		})
	}
}

func TestClient_AllowsValidZeroHeightAndEmptyPlan(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/status":
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","result":{"node_info":{"id":"id1","network":"cosmoshub-4"},"sync_info":{"latest_block_height":"0","catching_up":true}}}`))
		case "/abci_info":
			// Pre-genesis CometBFT omits last_block_height or returns "0" inside a valid response object.
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","result":{"response":{"data":"GaiaApp"}}}`))
		case "/abci_query":
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","result":{"response":{"code":0,"value":""}}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := NewClient(srv.URL, srv.Client())
	ctx := context.Background()

	st, err := c.Status(ctx)
	if err != nil || st.LatestBlockHeight != 0 || !st.CatchingUp {
		t.Fatalf("Status zero height failed: st=%+v err=%v", st, err)
	}
	info, err := c.ABCIInfo(ctx)
	if err != nil || info.LastBlockHeight != 0 {
		t.Fatalf("ABCIInfo zero height failed: info=%+v err=%v", info, err)
	}
	plan, ok, err := c.CurrentPlan(ctx)
	if err != nil || ok {
		t.Fatalf("CurrentPlan empty failed: ok=%v plan=%+v err=%v", ok, plan, err)
	}
	applied, err := c.AppliedPlan(ctx, "v3")
	if err != nil || applied != 0 {
		t.Fatalf("AppliedPlan empty failed: applied=%d err=%v", applied, err)
	}
}
