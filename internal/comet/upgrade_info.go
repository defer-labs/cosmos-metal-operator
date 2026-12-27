package comet

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

const UpgradeInfoFilename = "upgrade-info.json"

// UpgradeInfo matches the JSON file written by Cosmos SDK x/upgrade at
// <DATA_DIR>/upgrade-info.json when a node halts at an upgrade boundary.
type UpgradeInfo struct {
	Name   string `json:"name"`
	Time   string `json:"time,omitempty"`
	Height int64  `json:"height"`
	Info   string `json:"info,omitempty"`
}

// ReadUpgradeInfo opens <dataDir>/upgrade-info.json strictly read-only and decodes it.
// Returns os.ErrNotExist (wrapped) if the file does not exist.
func ReadUpgradeInfo(dataDir string) (*UpgradeInfo, error) {
	path := filepath.Join(dataDir, UpgradeInfoFilename)
	f, err := os.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	defer f.Close()

	raw, err := io.ReadAll(io.LimitReader(f, 1<<20))
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}

	var info UpgradeInfo
	if err := json.Unmarshal(raw, &info); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	if info.Name == "" || info.Height <= 0 {
		return nil, fmt.Errorf("invalid %s: missing name or positive height", path)
	}
	return &info, nil
}
