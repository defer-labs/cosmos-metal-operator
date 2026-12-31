package controller

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/yaml"

	cosmosv1alpha1 "github.com/defer-labs/cosmos-metal-operator/api/v1alpha1"
	"github.com/defer-labs/cosmos-metal-operator/internal/config"
)

const (
	operatorLeaderElectID = "cosmos-metal-operator.deferlabs.dev"
)

func TestEnvtest_CRDValidationAndLeaderElectRBAC(t *testing.T) {
	assetsDir := os.Getenv("KUBEBUILDER_ASSETS")
	if assetsDir == "" {
		if os.Getenv("ENVTEST_REQUIRED") != "" {
			t.Fatal("ENVTEST_REQUIRED is set, but KUBEBUILDER_ASSETS is empty; run make test-envtest")
		}
		t.Skip("KUBEBUILDER_ASSETS not set; run make test-envtest to execute real kube-apiserver tests")
	}

	// Render the full config/default Kustomize bundle once up front so both the CRD tests
	// and the RBAC/Deployment subtest exercise the exact manifests deployed by kubectl apply -k.
	renderedObjs := renderKustomizeBundle(t, t.Context(), assetsDir, filepath.Join("..", "..", "config", "default"))
	if len(renderedObjs) != 8 {
		t.Fatalf("expected 8 rendered objects in config/default bundle, got %d", len(renderedObjs))
	}

	var renderedCRDs []*apiextensionsv1.CustomResourceDefinition
	var nonCRDObjs []*unstructured.Unstructured
	for _, obj := range renderedObjs {
		if obj.GetKind() == "CustomResourceDefinition" {
			var crd apiextensionsv1.CustomResourceDefinition
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, &crd); err != nil {
				t.Fatalf("convert rendered CRD %s: %v", obj.GetName(), err)
			}
			renderedCRDs = append(renderedCRDs, &crd)
			continue
		}
		nonCRDObjs = append(nonCRDObjs, obj)
	}
	if len(renderedCRDs) != 1 || renderedCRDs[0].Name != "cosmosnodes.cosmos.deferlabs.dev" {
		t.Fatalf("expected exactly 1 CosmosNode CRD in config/default bundle, got %d", len(renderedCRDs))
	}

	testEnv := &envtest.Environment{
		CRDs: renderedCRDs,
	}
	// Enable real Kubernetes RBAC authorization so ServiceAccount impersonation proves
	// every ClusterRole/Role/Binding rule in config/rbac/ is actually sufficient.
	testEnv.ControlPlane.GetAPIServer().Configure().Set("authorization-mode", "RBAC")

	adminCfg, err := testEnv.Start()
	if err != nil {
		t.Fatalf("start envtest control plane: %v", err)
	}
	t.Cleanup(func() {
		if stopErr := testEnv.Stop(); stopErr != nil {
			t.Errorf("stop envtest control plane: %v", stopErr)
		}
	})

	scheme := newTestScheme(t)
	adminClient, err := client.New(adminCfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("create envtest admin client: %v", err)
	}

	t.Run("crd_defaults", func(t *testing.T) {
		ctx := t.Context()

		// Submit a minimal unstructured CosmosNode omitting all defaulted fields so we verify
		// kube-apiserver OpenAPI defaulting rather than Go struct values.
		raw := newUnstructuredCosmosNode("defaults-node", map[string]any{
			"chain": map[string]any{
				"id":     "cosmoshub-4",
				"binary": "gaiad",
				"image":  "ghcr.io/cosmos/gaia:v29.2.1",
			},
			"storage": map[string]any{
				"storageClassName": "local-nvme",
				"size":             "100Gi",
				"fsOwnership":      map[string]any{},
			},
			"health": map[string]any{},
		})
		if err := adminClient.Create(ctx, raw); err != nil {
			t.Fatalf("create minimal CosmosNode: %v", err)
		}

		var got cosmosv1alpha1.CosmosNode
		if err := adminClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: "defaults-node"}, &got); err != nil {
			t.Fatalf("get defaulted CosmosNode: %v", err)
		}
		if got.Spec.Replicas != 1 {
			t.Fatalf("default replicas = %d, want 1", got.Spec.Replicas)
		}
		if got.Spec.Chain.Home != defaultChainHome {
			t.Fatalf("default chain.home = %q, want %q", got.Spec.Chain.Home, defaultChainHome)
		}
		if got.Spec.Chain.DBBackend != "goleveldb" {
			t.Fatalf("default chain.dbBackend = %q, want goleveldb", got.Spec.Chain.DBBackend)
		}
		if got.Spec.Storage.FSOwnership.RunAsUser == nil || *got.Spec.Storage.FSOwnership.RunAsUser != 1025 {
			t.Fatalf("default runAsUser = %v, want 1025", got.Spec.Storage.FSOwnership.RunAsUser)
		}
		if got.Spec.Storage.FSOwnership.RunAsGroup == nil || *got.Spec.Storage.FSOwnership.RunAsGroup != 1025 {
			t.Fatalf("default runAsGroup = %v, want 1025", got.Spec.Storage.FSOwnership.RunAsGroup)
		}
		if got.Spec.Storage.FSOwnership.ChownInitContainer == nil || !*got.Spec.Storage.FSOwnership.ChownInitContainer {
			t.Fatalf("default chownInitContainer = %v, want true", got.Spec.Storage.FSOwnership.ChownInitContainer)
		}
		if got.Spec.Health == nil || got.Spec.Health.RequireSynced == nil || !*got.Spec.Health.RequireSynced {
			t.Fatalf("default health.requireSynced = %+v, want true", got.Spec.Health)
		}
	})

	t.Run("crd_cel_and_schema_validation", func(t *testing.T) {
		ctx := t.Context()

		// 1. Missing top-level spec must be rejected.
		missingSpec := &unstructured.Unstructured{
			Object: map[string]any{
				"apiVersion": cosmosv1alpha1.GroupVersion.String(),
				"kind":       "CosmosNode",
				"metadata": map[string]any{
					"name":      "missing-spec",
					"namespace": "default",
				},
			},
		}
		if err := adminClient.Create(ctx, missingSpec); !apierrors.IsInvalid(err) {
			t.Fatalf("expected Invalid error for missing spec, got %v", err)
		}

		// 2. Replicas out of Phase 1 range [0, 1].
		for _, replicas := range []int32{-1, 2} {
			bad := sampleCosmosNode(replicas)
			bad.Name = "bad-replicas"
			bad.UID = ""
			if err := adminClient.Create(ctx, bad); !apierrors.IsInvalid(err) {
				t.Fatalf("replicas=%d: expected Invalid error, got %v", replicas, err)
			}
		}

		// 3. Invalid chain.home paths rejected by CEL.
		invalidHomes := []string{
			"/",
			"relative/chain",
			"/etc",
			"/etc/",
			"/etc/cosmos-overlays",
			"/etc/cosmos-overlays/sub",
			"/tmp",
			"/tmp/",
			"/tmp/chain-defaults",
			"/tmp/chain-defaults/sub",
		}
		for _, home := range invalidHomes {
			bad := sampleCosmosNode(1)
			bad.Name = "bad-home"
			bad.UID = ""
			bad.Spec.Chain.Home = home
			if err := adminClient.Create(ctx, bad); !apierrors.IsInvalid(err) {
				t.Fatalf("home=%q: expected Invalid CEL error, got %v", home, err)
			}
		}

		// 4. Bootstrap CEL rules (valid & invalid combinations).
		validBootstrap := []struct {
			name string
			spec *cosmosv1alpha1.BootstrapSpec
		}{
			{name: "bootstrap-omitted", spec: nil},
			{
				name: "bootstrap-url-only",
				spec: &cosmosv1alpha1.BootstrapSpec{
					GenesisURL: "https://snapshots.example.com/genesis.json.gz",
				},
			},
			{
				name: "bootstrap-url-sha-addrbook",
				spec: &cosmosv1alpha1.BootstrapSpec{
					GenesisURL:    "https://snapshots.example.com/genesis.json.gz",
					GenesisSHA256: strings.Repeat("a", 64),
					AddrbookURL:   "https://snapshots.example.com/addrbook.json",
				},
			},
		}
		for _, tc := range validBootstrap {
			node := sampleCosmosNode(1)
			node.Name = tc.name
			node.UID = ""
			node.Spec.Bootstrap = tc.spec
			if err := adminClient.Create(ctx, node); err != nil {
				t.Fatalf("%s: expected valid bootstrap to succeed, got %v", tc.name, err)
			}
		}

		invalidBootstrap := []struct {
			name string
			spec *cosmosv1alpha1.BootstrapSpec
		}{
			{
				name: "sha-without-url",
				spec: &cosmosv1alpha1.BootstrapSpec{GenesisSHA256: strings.Repeat("a", 64)},
			},
			{
				name: "sha-with-empty-url",
				spec: &cosmosv1alpha1.BootstrapSpec{GenesisURL: "", GenesisSHA256: strings.Repeat("b", 64)},
			},
			{
				name: "bad-genesis-scheme",
				spec: &cosmosv1alpha1.BootstrapSpec{GenesisURL: "file:///etc/passwd"},
			},
			{
				name: "bad-addrbook-scheme",
				spec: &cosmosv1alpha1.BootstrapSpec{AddrbookURL: "ftp://example.com/addrbook.json"},
			},
			{
				name: "bad-sha-pattern",
				spec: &cosmosv1alpha1.BootstrapSpec{
					GenesisURL:    "https://snapshots.example.com/genesis.json",
					GenesisSHA256: "not-a-sha256",
				},
			},
		}
		for _, tc := range invalidBootstrap {
			bad := sampleCosmosNode(1)
			bad.Name = tc.name
			bad.UID = ""
			bad.Spec.Bootstrap = tc.spec
			if err := adminClient.Create(ctx, bad); !apierrors.IsInvalid(err) {
				t.Fatalf("%s: expected Invalid error, got %v", tc.name, err)
			}
		}
	})

	t.Run("cel_immutability_on_update", func(t *testing.T) {
		ctx := t.Context()
		node := sampleCosmosNode(1)
		node.Name = "immutable-node"
		node.UID = ""
		if err := adminClient.Create(ctx, node); err != nil {
			t.Fatalf("create node: %v", err)
		}

		// Mutating chain.id must be rejected.
		var cur cosmosv1alpha1.CosmosNode
		if err := adminClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: "immutable-node"}, &cur); err != nil {
			t.Fatal(err)
		}
		badChainID := cur.DeepCopy()
		badChainID.Spec.Chain.ID = "other-chain-1"
		if err := adminClient.Update(ctx, badChainID); !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "chain.id is immutable") {
			t.Fatalf("expected immutable chain.id error, got %v", err)
		}

		// Mutating storage.storageClassName must be rejected.
		badSC := cur.DeepCopy()
		badSC.Spec.Storage.StorageClassName = "other-nvme"
		if err := adminClient.Update(ctx, badSC); !apierrors.IsInvalid(err) || !strings.Contains(err.Error(), "storageClassName is immutable") {
			t.Fatalf("expected immutable storageClassName error, got %v", err)
		}

		// Mutating allowed fields must succeed.
		cur.Spec.Chain.Image = "ghcr.io/cosmos/gaia:v29.2.2"
		cur.Spec.Storage.Size = resource.MustParse("500Gi")
		cur.Spec.Health = &cosmosv1alpha1.HealthSpec{RequireSynced: new(false)}
		if err := adminClient.Update(ctx, &cur); err != nil {
			t.Fatalf("expected mutable update to succeed, got %v", err)
		}
	})

	t.Run("manifests_rbac_leader_election_and_real_ssa", func(t *testing.T) {
		ctx := t.Context()

		// 1. Apply the remaining non-CRD objects from the rendered config/default Kustomize bundle
		// (Namespace first, matching kubectl apply ordering).
		var renderedDeploy *appsv1.Deployment
		var seenKinds []string
		applyPass := func(wantNamespace bool) {
			for _, obj := range nonCRDObjs {
				kind := obj.GetKind()
				isNS := kind == "Namespace"
				if isNS != wantNamespace {
					continue
				}
				seenKinds = append(seenKinds, kind)
				if kind == "Deployment" {
					var d appsv1.Deployment
					if err := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, &d); err != nil {
						t.Fatalf("convert rendered Deployment: %v", err)
					}
					renderedDeploy = &d
				}
				if err := adminClient.Create(ctx, obj); err != nil {
					t.Fatalf("apply rendered bundle object %s/%s (%s): %v", obj.GetNamespace(), obj.GetName(), kind, err)
				}
			}
		}
		applyPass(true)
		applyPass(false)
		if renderedDeploy == nil {
			t.Fatalf("config/default bundle did not contain a Deployment (kinds=%v)", seenKinds)
		}

		// Verify the rendered Deployment's namespace, ServiceAccount, and --leader-elect flag,
		// and drive the test Manager strictly from those deployed values.
		deployNS := renderedDeploy.Namespace
		deploySA := renderedDeploy.Spec.Template.Spec.ServiceAccountName
		if deployNS == "" || deploySA == "" || deploySA == "default" {
			t.Fatalf("invalid Deployment identity: namespace=%q serviceAccountName=%q", deployNS, deploySA)
		}
		leaderElectEnabled, helperImage := parseManagerDeploymentFlags(t, renderedDeploy)
		if !leaderElectEnabled {
			t.Fatalf("expected rendered manager Deployment to enable --leader-elect")
		}

		// 2. Run a real controller-runtime Manager impersonating the deployed ServiceAccount
		// with short Lease timings so we prove both initial acquisition and Lease renewal under RBAC.
		saCfg := rest.CopyConfig(adminCfg)
		saCfg.Impersonate = rest.ImpersonationConfig{
			UserName: "system:serviceaccount:" + deployNS + ":" + deploySA,
			Groups: []string{
				"system:serviceaccounts",
				"system:serviceaccounts:" + deployNS,
				"system:authenticated",
			},
		}

		mgr, err := ctrl.NewManager(saCfg, ctrl.Options{
			Scheme: scheme,
			Cache: cache.Options{
				DefaultTransform: cache.TransformStripManagedFields(),
			},
			Metrics:                 metricsserver.Options{BindAddress: "0"},
			HealthProbeBindAddress:  "0",
			LeaderElection:          leaderElectEnabled,
			LeaderElectionNamespace: deployNS,
			LeaderElectionID:        operatorLeaderElectID,
			LeaseDuration:           new(3 * time.Second),
			RenewDeadline:           new(2 * time.Second),
			RetryPeriod:             new(500 * time.Millisecond),
		})
		if err != nil {
			t.Fatalf("create impersonated manager: %v", err)
		}
		reconciler := &CosmosNodeReconciler{
			Client:      mgr.GetClient(),
			Scheme:      mgr.GetScheme(),
			HelperImage: helperImage,
		}
		if err := reconciler.SetupWithManager(mgr); err != nil {
			t.Fatalf("setup controller with manager: %v", err)
		}

		mgrCtx, cancelMgr := context.WithCancel(ctx)
		mgrErrCh := make(chan error, 1)
		go func() {
			mgrErrCh <- mgr.Start(mgrCtx)
		}()
		t.Cleanup(func() {
			cancelMgr()
			select {
			case err := <-mgrErrCh:
				if err != nil {
					t.Errorf("manager exited with error: %v", err)
				}
			case <-time.After(10 * time.Second):
				t.Errorf("manager did not stop within timeout")
			}
		})

		// 3. Prove leader election Lease acquisition AND renewal by the same holder (requires update/patch RBAC).
		var initialHolder string
		var initialRenew time.Time
		pollUntil(t, 15*time.Second, "leader election lease acquired", func() bool {
			var lease coordinationv1.Lease
			if err := adminClient.Get(ctx, types.NamespacedName{
				Namespace: deployNS,
				Name:      operatorLeaderElectID,
			}, &lease); err != nil {
				return false
			}
			if lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity == "" || lease.Spec.RenewTime == nil {
				return false
			}
			initialHolder = *lease.Spec.HolderIdentity
			initialRenew = lease.Spec.RenewTime.Time
			return true
		})

		pollUntil(t, 10*time.Second, "leader election lease renewed by same holder", func() bool {
			var lease coordinationv1.Lease
			if err := adminClient.Get(ctx, types.NamespacedName{
				Namespace: deployNS,
				Name:      operatorLeaderElectID,
			}, &lease); err != nil {
				return false
			}
			return lease.Spec.HolderIdentity != nil &&
				*lease.Spec.HolderIdentity == initialHolder &&
				lease.Spec.RenewTime != nil &&
				lease.Spec.RenewTime.After(initialRenew)
		})

		// 4. Verify the scaled-to-zero sample template applies cleanly and reconciles to Phase=Pending (ScaledToZero).
		applyYAMLObject(t, ctx, adminClient, filepath.Join("..", "..", "config", "samples", "cosmos_v1alpha1_cosmosnode.yaml"), &cosmosv1alpha1.CosmosNode{})
		pollUntil(t, 15*time.Second, "sample template reconciled to Phase=Pending (ScaledToZero)", func() bool {
			var sample cosmosv1alpha1.CosmosNode
			if err := adminClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub"}, &sample); err != nil {
				return false
			}
			readyCond := meta.FindStatusCondition(sample.Status.Conditions, cosmosv1alpha1.ConditionReady)
			return sample.Status.Phase == cosmosv1alpha1.PhasePending &&
				readyCond != nil && readyCond.Reason == cosmosv1alpha1.ReasonScaledToZero
		})

		// 5. Create a configured active CosmosNode (with genesis bootstrap + peers) and verify full reconciliation.
		activeNode := sampleCosmosNode(1)
		activeNode.Name = "active-hub"
		activeNode.UID = ""
		activeNode.Spec.Chain.AppDBBackend = "pebbledb"
		activeNode.Spec.Chain.ConfigTOMLOverrides = "[p2p]\nseeds = \"abc@seed.example.com:26656\"\n"
		activeNode.Spec.Bootstrap = &cosmosv1alpha1.BootstrapSpec{
			GenesisURL:    "https://snapshots.example.com/cosmoshub-4/genesis.json.gz",
			GenesisSHA256: strings.Repeat("a", 64),
			AddrbookURL:   "https://snapshots.example.com/cosmoshub-4/addrbook.json",
		}
		if err := adminClient.Create(ctx, activeNode); err != nil {
			t.Fatalf("create active CosmosNode fixture: %v", err)
		}

		var cm corev1.ConfigMap
		var pvc corev1.PersistentVolumeClaim
		var pod corev1.Pod
		var node cosmosv1alpha1.CosmosNode

		pollUntil(t, 15*time.Second, "active CosmosNode reconciled into ConfigMap, PVC, Pod, and Status", func() bool {
			if err := adminClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: "active-hub-0-config"}, &cm); err != nil {
				return false
			}
			if err := adminClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: "active-hub-0"}, &pvc); err != nil {
				return false
			}
			if err := adminClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: "active-hub-0"}, &pod); err != nil {
				return false
			}
			if err := adminClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: "active-hub"}, &node); err != nil {
				return false
			}
			cfgCond := meta.FindStatusCondition(node.Status.Conditions, cosmosv1alpha1.ConditionConfigCurrent)
			hcCond := meta.FindStatusCondition(node.Status.Conditions, cosmosv1alpha1.ConditionHealthcheckCurrent)
			bCond := meta.FindStatusCondition(node.Status.Conditions, cosmosv1alpha1.ConditionBootstrapCurrent)
			return node.Status.Phase == cosmosv1alpha1.PhaseProgressing &&
				cfgCond != nil && cfgCond.Status == metav1.ConditionTrue &&
				hcCond != nil && hcCond.Status == metav1.ConditionTrue &&
				bCond != nil && bCond.Status == metav1.ConditionTrue
		})

		// 5b. Verify no-op convergence: repeated reconciles on converged state must not mutate
		// ResourceVersion on CosmosNode, ConfigMap, PVC, or Pod (zero write loops).
		nodeRV := node.ResourceVersion
		cmRV := cm.ResourceVersion
		pvcRV := pvc.ResourceVersion
		podRV := pod.ResourceVersion
		req := ctrl.Request{Namespace: "default", Name: "active-hub"}
		for i := range 2 {
			if _, err := reconciler.Reconcile(ctx, req); err != nil {
				t.Fatalf("no-op reconcile #%d failed: %v", i+1, err)
			}
		}
		if err := adminClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: "active-hub"}, &node); err != nil {
			t.Fatal(err)
		}
		if err := adminClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: "active-hub-0-config"}, &cm); err != nil {
			t.Fatal(err)
		}
		if err := adminClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: "active-hub-0"}, &pvc); err != nil {
			t.Fatal(err)
		}
		if err := adminClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: "active-hub-0"}, &pod); err != nil {
			t.Fatal(err)
		}
		if node.ResourceVersion != nodeRV || cm.ResourceVersion != cmRV || pvc.ResourceVersion != pvcRV || pod.ResourceVersion != podRV {
			t.Fatalf("no-op reconcile mutated ResourceVersion: node %s->%s cm %s->%s pvc %s->%s pod %s->%s",
				nodeRV, node.ResourceVersion, cmRV, cm.ResourceVersion, pvcRV, pvc.ResourceVersion, podRV, pod.ResourceVersion)
		}

		// 6. Exercise real kube-apiserver Server-Side Apply on ConfigMap while preserving a foreign annotation.
		if cm.Annotations == nil {
			cm.Annotations = map[string]string{}
		}
		cm.Annotations["user.example.com/keep"] = "preserved"
		if err := adminClient.Update(ctx, &cm); err != nil {
			t.Fatalf("annotate ConfigMap: %v", err)
		}

		if err := adminClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: "active-hub"}, &node); err != nil {
			t.Fatal(err)
		}
		node.Spec.Chain.ConfigTOMLOverrides += "\n[rpc]\nmax_open_connections = 1200\n"
		if err := adminClient.Update(ctx, &node); err != nil {
			t.Fatalf("update active CosmosNode overrides: %v", err)
		}

		pollUntil(t, 15*time.Second, "real SSA updated ConfigMap preserving annotation and flagged ConfigPendingRollout", func() bool {
			if err := adminClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: "active-hub-0-config"}, &cm); err != nil {
				return false
			}
			if err := adminClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: "active-hub"}, &node); err != nil {
				return false
			}
			cfgCond := meta.FindStatusCondition(node.Status.Conditions, cosmosv1alpha1.ConditionConfigCurrent)
			return cm.Annotations["user.example.com/keep"] == "preserved" &&
				strings.Contains(cm.Data[config.ConfigOverlayKey], "max_open_connections = 1200") &&
				cfgCond != nil && cfgCond.Status == metav1.ConditionFalse &&
				cfgCond.Reason == cosmosv1alpha1.ReasonConfigPendingRollout
		})
	})
}

func newUnstructuredCosmosNode(name string, spec map[string]any) *unstructured.Unstructured {
	u := &unstructured.Unstructured{
		Object: map[string]any{
			"apiVersion": cosmosv1alpha1.GroupVersion.String(),
			"kind":       "CosmosNode",
			"metadata": map[string]any{
				"name":      name,
				"namespace": "default",
			},
			"spec": spec,
		},
	}
	u.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   cosmosv1alpha1.GroupVersion.Group,
		Version: cosmosv1alpha1.GroupVersion.Version,
		Kind:    "CosmosNode",
	})
	return u
}

func applyYAMLObject[T client.Object](t *testing.T, ctx context.Context, c client.Client, path string, dst T) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read manifest %s: %v", path, err)
	}
	if err := yaml.Unmarshal(raw, dst); err != nil {
		t.Fatalf("unmarshal manifest %s: %v", path, err)
	}
	if err := c.Create(ctx, dst); err != nil {
		t.Fatalf("create manifest %s: %v", path, err)
	}
}

func pollUntil(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for: %s", timeout, desc)
}

func renderKustomizeBundle(t *testing.T, ctx context.Context, assetsDir, kustomizeDir string) []*unstructured.Unstructured {
	t.Helper()
	kubectlPath := filepath.Join(assetsDir, "kubectl")
	cmd := exec.CommandContext(ctx, kubectlPath, "kustomize", kustomizeDir)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("kubectl kustomize %s failed: %v\n%s", kustomizeDir, err, out)
	}

	dec := utilyaml.NewYAMLOrJSONDecoder(bytes.NewReader(out), 4096)
	var objs []*unstructured.Unstructured
	for {
		raw := make(map[string]any)
		err := dec.Decode(&raw)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode kustomize YAML stream: %v", err)
		}
		if len(raw) == 0 {
			continue
		}
		objs = append(objs, &unstructured.Unstructured{Object: raw})
	}
	return objs
}

func parseManagerDeploymentFlags(t *testing.T, deploy *appsv1.Deployment) (leaderElect bool, helperImage string) {
	t.Helper()
	var managerContainer *corev1.Container
	for i := range deploy.Spec.Template.Spec.Containers {
		if deploy.Spec.Template.Spec.Containers[i].Name == "manager" {
			managerContainer = &deploy.Spec.Template.Spec.Containers[i]
			break
		}
	}
	if managerContainer == nil {
		t.Fatalf("Deployment %s/%s has no container named 'manager'", deploy.Namespace, deploy.Name)
	}

	args := managerContainer.Args
	for i := 0; i < len(args); i++ {
		arg := args[i]
		switch {
		case arg == "--leader-elect" || arg == "-leader-elect" || arg == "--leader-elect=true" || arg == "-leader-elect=true":
			leaderElect = true
		case arg == "--leader-elect=false" || arg == "-leader-elect=false":
			leaderElect = false
		case strings.HasPrefix(arg, "--helper-image="):
			helperImage = strings.TrimPrefix(arg, "--helper-image=")
		case arg == "--helper-image" && i+1 < len(args):
			helperImage = args[i+1]
			i++
		}
	}
	return leaderElect, helperImage
}
