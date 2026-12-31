package comet

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json/v2"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
)

const (
	queryCurrentPlanPath = "/cosmos.upgrade.v1beta1.Query/CurrentPlan"
	queryAppliedPlanPath = "/cosmos.upgrade.v1beta1.Query/AppliedPlan"
)

// Client queries a CometBFT RPC endpoint on port 26657 (no REST/LCD dependency).
type Client struct {
	baseURL string
	http    *http.Client
}

// NewClient constructs a CometBFT RPC client for baseURL (e.g. "http://127.0.0.1:26657").
func NewClient(baseURL string, httpClient *http.Client) *Client {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 10 * time.Second}
	}
	return &Client{
		baseURL: strings.TrimRight(baseURL, "/"),
		http:    httpClient,
	}
}

// NodeStatus is the subset of CometBFT /status used by the operator.
type NodeStatus struct {
	Network           string `json:"network"`
	NodeID            string `json:"node_id"`
	LatestBlockHeight int64  `json:"latest_block_height"`
	CatchingUp        bool   `json:"catching_up"`
}

// ABCIInfo is the subset of CometBFT /abci_info representing application-committed state.
type ABCIInfo struct {
	Data             string `json:"data"`
	Version          string `json:"version"`
	AppVersion       uint64 `json:"app_version"`
	LastBlockHeight  int64  `json:"last_block_height"`
	LastBlockAppHash string `json:"last_block_app_hash"`
}

// UpgradePlan represents a Cosmos SDK x/upgrade Plan returned by Query/CurrentPlan.
type UpgradePlan struct {
	Name   string `json:"name"`
	Height int64  `json:"height"`
	Info   string `json:"info,omitempty"`
}

// Status queries GET /status.
func (c *Client) Status(ctx context.Context) (*NodeStatus, error) {
	type statusResult struct {
		NodeInfo *struct {
			ID      string `json:"id"`
			Network string `json:"network"`
		} `json:"node_info"`
		SyncInfo *struct {
			LatestBlockHeight *string `json:"latest_block_height"`
			CatchingUp        *bool   `json:"catching_up"`
		} `json:"sync_info"`
	}
	var env rpcEnvelope[statusResult]
	if err := c.getJSON(ctx, "/status", &env); err != nil {
		return nil, err
	}
	if env.Result == nil {
		return nil, fmt.Errorf("malformed /status response: missing result")
	}
	if env.Result.NodeInfo == nil || env.Result.SyncInfo == nil {
		return nil, fmt.Errorf("malformed /status response: missing node_info or sync_info")
	}
	if env.Result.SyncInfo.LatestBlockHeight == nil || env.Result.SyncInfo.CatchingUp == nil {
		return nil, fmt.Errorf("malformed /status response: missing latest_block_height or catching_up")
	}
	h, err := parseRequiredHeightString(*env.Result.SyncInfo.LatestBlockHeight)
	if err != nil {
		return nil, fmt.Errorf("parse latest_block_height: %w", err)
	}
	return &NodeStatus{
		Network:           env.Result.NodeInfo.Network,
		NodeID:            env.Result.NodeInfo.ID,
		LatestBlockHeight: h,
		CatchingUp:        *env.Result.SyncInfo.CatchingUp,
	}, nil
}

// ABCIInfo queries GET /abci_info to read the application's committed height.
func (c *Client) ABCIInfo(ctx context.Context) (*ABCIInfo, error) {
	type abciInfoResult struct {
		Response *struct {
			Data             string  `json:"data"`
			Version          string  `json:"version"`
			AppVersion       string  `json:"app_version"`
			LastBlockHeight  *string `json:"last_block_height"`
			LastBlockAppHash string  `json:"last_block_app_hash"`
		} `json:"response"`
	}
	var env rpcEnvelope[abciInfoResult]
	if err := c.getJSON(ctx, "/abci_info", &env); err != nil {
		return nil, err
	}
	if env.Result == nil || env.Result.Response == nil {
		return nil, fmt.Errorf("malformed /abci_info response: missing result.response")
	}
	var h int64
	if env.Result.Response.LastBlockHeight != nil && *env.Result.Response.LastBlockHeight != "" {
		var err error
		h, err = parseRequiredHeightString(*env.Result.Response.LastBlockHeight)
		if err != nil {
			return nil, fmt.Errorf("parse abci last_block_height: %w", err)
		}
	}
	var appVer uint64
	if env.Result.Response.AppVersion != "" {
		var err error
		appVer, err = strconv.ParseUint(env.Result.Response.AppVersion, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("parse abci app_version: %w", err)
		}
	}
	return &ABCIInfo{
		Data:             env.Result.Response.Data,
		Version:          env.Result.Response.Version,
		AppVersion:       appVer,
		LastBlockHeight:  h,
		LastBlockAppHash: env.Result.Response.LastBlockAppHash,
	}, nil
}

// CurrentPlan queries /abci_query for cosmos.upgrade.v1beta1.Query/CurrentPlan.
// Returns (zero, false, nil) when no upgrade plan is currently scheduled.
func (c *Client) CurrentPlan(ctx context.Context) (UpgradePlan, bool, error) {
	val, err := c.abciQuery(ctx, queryCurrentPlanPath, nil)
	if err != nil {
		return UpgradePlan{}, false, err
	}
	if len(val) == 0 {
		return UpgradePlan{}, false, nil
	}
	return decodeCurrentPlanResponse(val)
}

// AppliedPlan queries /abci_query for cosmos.upgrade.v1beta1.Query/AppliedPlan.
// Returns 0 if the named plan has not been applied.
func (c *Client) AppliedPlan(ctx context.Context, planName string) (int64, error) {
	if planName == "" {
		return 0, fmt.Errorf("planName must not be empty")
	}
	reqBytes := encodeAppliedPlanRequest(planName)
	val, err := c.abciQuery(ctx, queryAppliedPlanPath, reqBytes)
	if err != nil {
		return 0, err
	}
	if len(val) == 0 {
		return 0, nil
	}
	return decodeAppliedPlanResponse(val)
}

func (c *Client) abciQuery(ctx context.Context, path string, data []byte) ([]byte, error) {
	q := url.Values{}
	q.Set("path", fmt.Sprintf("%q", path))
	if len(data) > 0 {
		q.Set("data", "0x"+hex.EncodeToString(data))
	}

	type abciQueryResult struct {
		Response *struct {
			Code  uint32 `json:"code"`
			Log   string `json:"log"`
			Info  string `json:"info"`
			Value string `json:"value"`
		} `json:"response"`
	}
	var env rpcEnvelope[abciQueryResult]
	if err := c.getJSON(ctx, "/abci_query?"+q.Encode(), &env); err != nil {
		return nil, err
	}
	if env.Result == nil || env.Result.Response == nil {
		return nil, fmt.Errorf("malformed /abci_query %s response: missing result.response", path)
	}
	resp := env.Result.Response
	if resp.Code != 0 {
		return nil, fmt.Errorf("abci_query %s failed (code=%d): %s", path, resp.Code, resp.Log)
	}
	if resp.Value == "" {
		return nil, nil
	}
	raw, err := base64.StdEncoding.DecodeString(resp.Value)
	if err != nil {
		return nil, fmt.Errorf("decode abci_query %s value: %w", path, err)
	}
	return raw, nil
}

type rpcEnvelope[T any] struct {
	JSONRPC string `json:"jsonrpc"`
	Error   *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
		Data    string `json:"data"`
	} `json:"error,omitzero"`
	Result *T `json:"result"`
}

func (c *Client) getJSON(ctx context.Context, pathAndQuery string, dst any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+pathAndQuery, nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("rpc GET %s: %w", pathAndQuery, err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return fmt.Errorf("read rpc %s body: %w", pathAndQuery, err)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("rpc GET %s: HTTP %d: %s", pathAndQuery, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if err := json.Unmarshal(body, dst); err != nil {
		return fmt.Errorf("decode rpc %s JSON: %w", pathAndQuery, err)
	}

	// Check for JSON-RPC level error.
	var errCheck struct {
		Error *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
			Data    string `json:"data"`
		} `json:"error,omitzero"`
	}
	if err := json.Unmarshal(body, &errCheck); err == nil && errCheck.Error != nil {
		return fmt.Errorf("rpc %s error (code=%d): %s (%s)", pathAndQuery, errCheck.Error.Code, errCheck.Error.Message, errCheck.Error.Data)
	}
	return nil
}

func parseRequiredHeightString(s string) (int64, error) {
	if s == "" {
		return 0, fmt.Errorf("empty height string")
	}
	return strconv.ParseInt(s, 10, 64)
}

// encodeAppliedPlanRequest encodes cosmos.upgrade.v1beta1.QueryAppliedPlanRequest { string name = 1; }.
func encodeAppliedPlanRequest(name string) []byte {
	var b []byte
	b = protowire.AppendTag(b, 1, protowire.BytesType)
	b = protowire.AppendString(b, name)
	return b
}

// decodeAppliedPlanResponse decodes cosmos.upgrade.v1beta1.QueryAppliedPlanResponse { int64 height = 1; }.
func decodeAppliedPlanResponse(b []byte) (int64, error) {
	var height int64
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return 0, protowire.ParseError(n)
		}
		b = b[n:]
		if num == 1 && typ == protowire.VarintType {
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return 0, protowire.ParseError(m)
			}
			if v > math.MaxInt64 {
				return 0, fmt.Errorf("applied plan height overflows int64: %d", v)
			}
			height = int64(v)
			b = b[m:]
			continue
		}
		m := protowire.ConsumeFieldValue(num, typ, b)
		if m < 0 {
			return 0, protowire.ParseError(m)
		}
		b = b[m:]
	}
	return height, nil
}

// decodeCurrentPlanResponse decodes cosmos.upgrade.v1beta1.QueryCurrentPlanResponse { Plan plan = 1; }.
func decodeCurrentPlanResponse(b []byte) (UpgradePlan, bool, error) {
	var planBytes []byte
	var found bool
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return UpgradePlan{}, false, protowire.ParseError(n)
		}
		b = b[n:]
		if num == 1 && typ == protowire.BytesType {
			v, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return UpgradePlan{}, false, protowire.ParseError(m)
			}
			planBytes = v
			found = true
			b = b[m:]
			continue
		}
		m := protowire.ConsumeFieldValue(num, typ, b)
		if m < 0 {
			return UpgradePlan{}, false, protowire.ParseError(m)
		}
		b = b[m:]
	}
	if !found || len(planBytes) == 0 {
		return UpgradePlan{}, false, nil
	}
	return decodePlan(planBytes)
}

// decodePlan decodes cosmos.upgrade.v1beta1.Plan { string name = 1; int64 height = 3; string info = 4; }.
func decodePlan(b []byte) (UpgradePlan, bool, error) {
	var p UpgradePlan
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return UpgradePlan{}, false, protowire.ParseError(n)
		}
		b = b[n:]
		switch {
		case num == 1 && typ == protowire.BytesType:
			v, m := protowire.ConsumeString(b)
			if m < 0 {
				return UpgradePlan{}, false, protowire.ParseError(m)
			}
			p.Name = v
			b = b[m:]
		case num == 3 && typ == protowire.VarintType:
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return UpgradePlan{}, false, protowire.ParseError(m)
			}
			if v > math.MaxInt64 {
				return UpgradePlan{}, false, fmt.Errorf("upgrade plan height overflows int64: %d", v)
			}
			p.Height = int64(v)
			b = b[m:]
		case num == 4 && typ == protowire.BytesType:
			v, m := protowire.ConsumeString(b)
			if m < 0 {
				return UpgradePlan{}, false, protowire.ParseError(m)
			}
			p.Info = v
			b = b[m:]
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return UpgradePlan{}, false, protowire.ParseError(m)
			}
			b = b[m:]
		}
	}
	if p.Name == "" && p.Height == 0 {
		return UpgradePlan{}, false, nil
	}
	return p, true, nil
}
