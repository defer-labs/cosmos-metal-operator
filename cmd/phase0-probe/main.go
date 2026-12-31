package main

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/defer-labs/cosmos-metal-operator/internal/comet"
	"github.com/defer-labs/cosmos-metal-operator/internal/cosmosdb"
)

// ExitCodeLocked is returned by `db-height` when the database is locked by an active writer.
const ExitCodeLocked = 3

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	var err error
	switch os.Args[1] {
	case "db-height":
		err = runDBHeight(os.Args[2:])
	case "upgrade-info":
		err = runUpgradeInfo(os.Args[2:])
	case "rpc-probe":
		err = runRPCProbe(os.Args[2:])
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		if errors.Is(err, cosmosdb.ErrDatabaseLocked) {
			os.Exit(ExitCodeLocked)
		}
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintf(os.Stderr, `phase0-probe: Cosmos Metal Operator Phase 0 validation CLI

Usage:
  phase0-probe db-height    --data-dir <dir> --backend pebbledb|goleveldb
  phase0-probe upgrade-info --data-dir <dir>
  phase0-probe rpc-probe    --rpc <url> [--applied-plan <name>] [--timeout 10s]
`)
}

func runDBHeight(args []string) error {
	fs := flag.NewFlagSet("db-height", flag.ContinueOnError)
	dataDir := fs.String("data-dir", "", "path to chain DATA_DIR containing application.db")
	backend := fs.String("backend", string(cosmosdb.BackendPebbleDB), "database backend (pebbledb|goleveldb)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *dataDir == "" {
		return errors.New("--data-dir is required")
	}

	height, err := cosmosdb.ReadApplicationHeight(*dataDir, cosmosdb.Backend(*backend))
	if err != nil {
		return err
	}
	return writeJSON(map[string]any{
		"data_dir": *dataDir,
		"backend":  *backend,
		"height":   height,
	})
}

func runUpgradeInfo(args []string) error {
	fs := flag.NewFlagSet("upgrade-info", flag.ContinueOnError)
	dataDir := fs.String("data-dir", "", "path to chain DATA_DIR containing upgrade-info.json")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *dataDir == "" {
		return errors.New("--data-dir is required")
	}

	info, err := comet.ReadUpgradeInfo(*dataDir)
	if err != nil {
		return err
	}
	return writeJSON(info)
}

func runRPCProbe(args []string) error {
	fs := flag.NewFlagSet("rpc-probe", flag.ContinueOnError)
	rpcURL := fs.String("rpc", "http://127.0.0.1:26657", "CometBFT RPC URL")
	appliedPlan := fs.String("applied-plan", "", "optional upgrade plan name to query via Query/AppliedPlan")
	timeout := fs.Duration("timeout", 10*time.Second, "RPC timeout")
	if err := fs.Parse(args); err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	client := comet.NewClient(*rpcURL, nil)
	status, err := client.Status(ctx)
	if err != nil {
		return fmt.Errorf("status: %w", err)
	}
	abci, err := client.ABCIInfo(ctx)
	if err != nil {
		return fmt.Errorf("abci_info: %w", err)
	}
	plan, hasPlan, err := client.CurrentPlan(ctx)
	if err != nil {
		return fmt.Errorf("current_plan: %w", err)
	}

	var currentPlan any
	if hasPlan {
		currentPlan = plan
	}
	out := map[string]any{
		"status":       status,
		"abci_info":    abci,
		"current_plan": currentPlan,
	}
	if *appliedPlan != "" {
		appliedHeight, err := client.AppliedPlan(ctx, *appliedPlan)
		if err != nil {
			return fmt.Errorf("applied_plan(%s): %w", *appliedPlan, err)
		}
		out["applied_plan"] = map[string]any{
			"name":   *appliedPlan,
			"height": appliedHeight,
		}
	}
	return writeJSON(out)
}

func writeJSON(v any) error {
	b, err := json.Marshal(v, jsontext.WithIndent("  "))
	if err != nil {
		return err
	}
	b = append(b, '\n')
	_, err = os.Stdout.Write(b)
	return err
}
