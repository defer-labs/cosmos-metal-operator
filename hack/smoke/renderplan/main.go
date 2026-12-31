package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/yaml"

	cosmosv1alpha1 "github.com/defer-labs/cosmos-metal-operator/api/v1alpha1"
	"github.com/defer-labs/cosmos-metal-operator/internal/config"
	"github.com/defer-labs/cosmos-metal-operator/internal/controller"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	if err := run(context.Background(), os.Args[1:]); err != nil {
		logger.Error("renderplan failed", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("renderplan", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	var (
		samplePath    string
		outDir        string
		chainID       string
		genesisURL    string
		genesisSHA256 string
	)
	fs.StringVar(&samplePath, "sample", "", "Path to CosmosNode sample YAML.")
	fs.StringVar(&outDir, "out-dir", "", "Output directory for rendered overlays and container runner scripts.")
	fs.StringVar(&chainID, "chain-id", "", "Local smoke chain ID.")
	fs.StringVar(&genesisURL, "genesis-url", "", "Local loopback genesis.json URL.")
	fs.StringVar(&genesisSHA256, "genesis-sha256", "", "Expected SHA-256 of genesis.json.")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if samplePath == "" || outDir == "" || chainID == "" || genesisURL == "" || genesisSHA256 == "" {
		return errors.New("--sample, --out-dir, --chain-id, --genesis-url, and --genesis-sha256 are required")
	}

	sampleRoot, err := os.OpenRoot(filepath.Dir(samplePath))
	if err != nil {
		return fmt.Errorf("open sample dir: %w", err)
	}
	defer func() { _ = sampleRoot.Close() }()

	f, err := sampleRoot.Open(filepath.Base(samplePath))
	if err != nil {
		return fmt.Errorf("open sample manifest: %w", err)
	}
	raw, err := io.ReadAll(f)
	_ = f.Close()
	if err != nil {
		return fmt.Errorf("read sample manifest: %w", err)
	}

	var node cosmosv1alpha1.CosmosNode
	if err := yaml.Unmarshal(raw, &node); err != nil {
		return fmt.Errorf("unmarshal sample manifest: %w", err)
	}
	if node.Namespace == "" {
		node.Namespace = "default"
	}
	node.UID = types.UID("smoke-test-uid")
	node.Generation = 1
	node.Spec.Replicas = 1
	node.Spec.Chain.ID = chainID
	node.Spec.Bootstrap = &cosmosv1alpha1.BootstrapSpec{
		GenesisURL:    genesisURL,
		GenesisSHA256: genesisSHA256,
	}

	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return err
	}
	if err := cosmosv1alpha1.AddToScheme(scheme); err != nil {
		return err
	}

	cl := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&cosmosv1alpha1.CosmosNode{}, &corev1.Pod{}).
		WithObjects(&node).
		Build()

	reconciler := &controller.CosmosNodeReconciler{
		Client: cl,
		Scheme: scheme,
	}
	if _, err := reconciler.Reconcile(ctx, ctrl.Request{Namespace: node.Namespace, Name: node.Name}); err != nil {
		return fmt.Errorf("reconcile smoke CosmosNode: %w", err)
	}

	var cm corev1.ConfigMap
	if err := cl.Get(ctx, types.NamespacedName{Namespace: node.Namespace, Name: node.Name + "-0-config"}, &cm); err != nil {
		return fmt.Errorf("get reconciled ConfigMap: %w", err)
	}
	var pod corev1.Pod
	if err := cl.Get(ctx, types.NamespacedName{Namespace: node.Namespace, Name: node.Name + "-0"}, &pod); err != nil {
		return fmt.Errorf("get reconciled Pod: %w", err)
	}

	overlaysDir := filepath.Join(outDir, "overlays")
	scriptsDir := filepath.Join(outDir, "scripts")
	if err := os.MkdirAll(overlaysDir, 0o750); err != nil {
		return err
	}
	if err := os.MkdirAll(scriptsDir, 0o750); err != nil {
		return err
	}

	for _, key := range []string{config.ConfigOverlayKey, config.AppOverlayKey} {
		data, ok := cm.Data[key]
		if !ok {
			return fmt.Errorf("reconciled ConfigMap missing key %s", key)
		}
		if err := os.WriteFile(filepath.Join(overlaysDir, key), []byte(data), 0o600); err != nil {
			return err
		}
	}

	for _, c := range pod.Spec.InitContainers {
		if err := writeRunnerScript(filepath.Join(scriptsDir, "run-"+c.Name+".sh"), c.Command, c.Args); err != nil {
			return err
		}
	}
	for _, c := range pod.Spec.Containers {
		if err := writeRunnerScript(filepath.Join(scriptsDir, "run-"+c.Name+".sh"), c.Command, c.Args); err != nil {
			return err
		}
	}
	return nil
}

func writeRunnerScript(path string, command, args []string) error {
	all := make([]string, 0, len(command)+len(args))
	all = append(all, command...)
	all = append(all, args...)
	if len(all) == 0 {
		return fmt.Errorf("empty command for %s", path)
	}

	var b strings.Builder
	b.WriteString("#!/bin/sh\nexec")
	for _, token := range all {
		b.WriteByte(' ')
		b.WriteString(shellQuote(token))
	}
	b.WriteByte('\n')
	return os.WriteFile(path, []byte(b.String()), 0o600)
}

func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}
