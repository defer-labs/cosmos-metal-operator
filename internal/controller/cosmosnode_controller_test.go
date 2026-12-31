package controller

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	cosmosv1alpha1 "github.com/defer-labs/cosmos-metal-operator/api/v1alpha1"
	"github.com/defer-labs/cosmos-metal-operator/internal/config"
)

func newTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := cosmosv1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

func sampleCosmosNode(replicas int32) *cosmosv1alpha1.CosmosNode {
	return &cosmosv1alpha1.CosmosNode{
		Name:       "cosmos-hub",
		Namespace:  "default",
		Generation: 1,
		UID:        types.UID("test-uid-1234"),
		Spec: cosmosv1alpha1.CosmosNodeSpec{
			Replicas: replicas,
			Chain: cosmosv1alpha1.ChainSpec{
				ID:     "cosmoshub-4",
				Binary: "gaiad",
				Image:  "ghcr.io/cosmos/gaia:v29.2.1",
			},
			Storage: cosmosv1alpha1.StorageSpec{
				StorageClassName: "local-nvme",
				Size:             resource.MustParse("100Gi"),
			},
			NodeSelector: map[string]string{"node-role.kubernetes.io/nvme": "true"},
		},
	}
}

func newFakeClient(t *testing.T, objs ...client.Object) (client.Client, *runtime.Scheme) {
	t.Helper()
	scheme := newTestScheme(t)
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&cosmosv1alpha1.CosmosNode{}, &corev1.Pod{}).
		WithObjects(objs...).
		Build()
	return c, scheme
}

func TestCosmosNodeReconciler_CreatesConfigMapPVCAndPod(t *testing.T) {
	ctx := context.Background()
	node := sampleCosmosNode(1)
	c, scheme := newFakeClient(t, node)

	wantOverlays, err := config.RenderOverlays(node.Spec.Chain)
	if err != nil {
		t.Fatal(err)
	}

	reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
	req := ctrl.Request{Namespace: "default", Name: "cosmos-hub"}

	// 1. First Reconcile: creates owned ConfigMap (cosmos-hub-0-config), PVC-0, and Pod-0.
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("first Reconcile: %v", err)
	}

	var cm corev1.ConfigMap
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0-config"}, &cm); err != nil {
		t.Fatalf("expected ConfigMap cosmos-hub-0-config: %v", err)
	}
	if !metav1.IsControlledBy(&cm, node) {
		t.Fatalf("expected ConfigMap to have ControllerReference pointing to CosmosNode")
	}
	if cm.Data[config.ConfigOverlayKey] != wantOverlays.ConfigTOML {
		t.Fatalf("config-overlay.toml mismatch:\ngot:  %q\nwant: %q", cm.Data[config.ConfigOverlayKey], wantOverlays.ConfigTOML)
	}
	if cm.Data[config.AppOverlayKey] != wantOverlays.AppTOML {
		t.Fatalf("app-overlay.toml mismatch:\ngot:  %q\nwant: %q", cm.Data[config.AppOverlayKey], wantOverlays.AppTOML)
	}

	var pvc corev1.PersistentVolumeClaim
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0"}, &pvc); err != nil {
		t.Fatalf("expected PVC cosmos-hub-0: %v", err)
	}
	if pvc.Spec.StorageClassName == nil || *pvc.Spec.StorageClassName != "local-nvme" {
		t.Fatalf("unexpected StorageClassName: %v", pvc.Spec.StorageClassName)
	}
	if !metav1.IsControlledBy(&pvc, node) {
		t.Fatalf("expected PVC to have ControllerReference pointing to CosmosNode")
	}

	var pod corev1.Pod
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0"}, &pod); err != nil {
		t.Fatalf("expected Pod cosmos-hub-0: %v", err)
	}
	if !metav1.IsControlledBy(&pod, node) {
		t.Fatalf("expected Pod to have ControllerReference pointing to CosmosNode")
	}
	if pod.Spec.NodeName != "" {
		t.Fatalf("pod.Spec.NodeName must stay empty for WaitForFirstConsumer scheduling")
	}
	if pod.Annotations[configHashAnnotation] != wantOverlays.Hash {
		t.Fatalf("Pod config-hash = %q, want %q", pod.Annotations[configHashAnnotation], wantOverlays.Hash)
	}
	if !podHasConfigProjection(&pod, "cosmos-hub-0-config") {
		t.Fatalf("expected valid read-only config-overlays projection on Pod: volumes=%+v mounts=%+v",
			pod.Spec.Volumes, pod.Spec.Containers[0].VolumeMounts)
	}
	if len(pod.Spec.InitContainers) != 1 || pod.Spec.InitContainers[0].Name != "volume-perms" {
		t.Fatalf("expected volume-perms init container, got %+v", pod.Spec.InitContainers)
	}

	var updated cosmosv1alpha1.CosmosNode
	if err := c.Get(ctx, req.NamespacedName, &updated); err != nil {
		t.Fatal(err)
	}
	if updated.Status.Phase != cosmosv1alpha1.PhaseProgressing || updated.Status.ObservedGeneration != 1 {
		t.Fatalf("unexpected status after first reconcile: %+v", updated.Status)
	}
	cfgCond := meta.FindStatusCondition(updated.Status.Conditions, conditionTypeConfigCurrent)
	if cfgCond == nil || cfgCond.Status != metav1.ConditionTrue || cfgCond.Reason != "ConfigUpToDate" {
		t.Fatalf("expected ConfigCurrent=True (ConfigUpToDate), got %+v", cfgCond)
	}

	// 2. Simulate kubelet marking Pod Ready, then Reconcile again -> Phase=Ready + ConfigCurrent=True.
	pod.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.PodReady, Status: corev1.ConditionTrue},
	}
	if err := c.Status().Update(ctx, &pod); err != nil {
		t.Fatal(err)
	}
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("second Reconcile: %v", err)
	}
	if err := c.Get(ctx, req.NamespacedName, &updated); err != nil {
		t.Fatal(err)
	}
	if updated.Status.Phase != cosmosv1alpha1.PhaseReady {
		t.Fatalf("expected Phase=Ready, got %q", updated.Status.Phase)
	}
	cfgCond = meta.FindStatusCondition(updated.Status.Conditions, conditionTypeConfigCurrent)
	if cfgCond == nil || cfgCond.Status != metav1.ConditionTrue {
		t.Fatalf("expected ConfigCurrent=True on unchanged render, got %+v", cfgCond)
	}
}

func TestCosmosNodeReconciler_TerminatingParentCreatesNothing(t *testing.T) {
	ctx := context.Background()
	now := metav1.NewTime(time.Now())
	node := sampleCosmosNode(1)
	node.Finalizers = []string{"cosmos.deferlabs.dev/test-hold"}
	node.DeletionTimestamp = &now

	c, scheme := newFakeClient(t, node)
	reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
	req := ctrl.Request{Namespace: "default", Name: "cosmos-hub"}

	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("Reconcile terminating parent: %v", err)
	}

	var cms corev1.ConfigMapList
	if err := c.List(ctx, &cms); err != nil {
		t.Fatal(err)
	}
	if len(cms.Items) != 0 {
		t.Fatalf("expected 0 ConfigMaps while parent terminating, got %d", len(cms.Items))
	}
	var pvcs corev1.PersistentVolumeClaimList
	if err := c.List(ctx, &pvcs); err != nil {
		t.Fatal(err)
	}
	if len(pvcs.Items) != 0 {
		t.Fatalf("expected 0 PVCs while parent terminating, got %d", len(pvcs.Items))
	}
	var pods corev1.PodList
	if err := c.List(ctx, &pods); err != nil {
		t.Fatal(err)
	}
	if len(pods.Items) != 0 {
		t.Fatalf("expected 0 Pods while parent terminating, got %d", len(pods.Items))
	}
}

func TestCosmosNodeReconciler_RejectsConflictingPVC(t *testing.T) {
	isController := true
	cases := []struct {
		name      string
		ownerRefs []metav1.OwnerReference
	}{
		{name: "unowned_pvc", ownerRefs: nil},
		{
			name: "different_controller_uid",
			ownerRefs: []metav1.OwnerReference{{
				APIVersion: cosmosv1alpha1.GroupVersion.String(),
				Kind:       "CosmosNode",
				Name:       "cosmos-hub",
				UID:        types.UID("previous-uid-9999"),
				Controller: &isController,
			}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			node := sampleCosmosNode(1)
			foreignPVC := &corev1.PersistentVolumeClaim{
				Name:            "cosmos-hub-0",
				Namespace:       "default",
				OwnerReferences: tc.ownerRefs,
			}

			c, scheme := newFakeClient(t, node, foreignPVC)
			reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
			req := ctrl.Request{Namespace: "default", Name: "cosmos-hub"}

			_, err := reconciler.Reconcile(ctx, req)
			if !errors.Is(err, ErrOwnershipConflict) {
				t.Fatalf("expected ErrOwnershipConflict, got %v", err)
			}

			// Critical invariant: conflicting PVC must NEVER be mounted by a new Pod.
			var pods corev1.PodList
			if err := c.List(ctx, &pods); err != nil {
				t.Fatal(err)
			}
			if len(pods.Items) != 0 {
				t.Fatalf("expected 0 Pods created on PVC ownership conflict, got %d", len(pods.Items))
			}

			var updated cosmosv1alpha1.CosmosNode
			if err := c.Get(ctx, req.NamespacedName, &updated); err != nil {
				t.Fatal(err)
			}
			if updated.Status.Phase != cosmosv1alpha1.PhaseError {
				t.Fatalf("expected Phase=Error on PVC conflict, got %q", updated.Status.Phase)
			}
		})
	}
}

func TestCosmosNodeReconciler_RejectsConflictingPod(t *testing.T) {
	isController := true
	cases := []struct {
		name      string
		ownerRefs []metav1.OwnerReference
	}{
		{name: "unowned_ready_pod", ownerRefs: nil},
		{
			name: "different_controller_uid_ready_pod",
			ownerRefs: []metav1.OwnerReference{{
				APIVersion: cosmosv1alpha1.GroupVersion.String(),
				Kind:       "CosmosNode",
				Name:       "cosmos-hub",
				UID:        types.UID("previous-uid-9999"),
				Controller: &isController,
			}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			node := sampleCosmosNode(1)
			foreignPod := &corev1.Pod{
				Name:            "cosmos-hub-0",
				Namespace:       "default",
				OwnerReferences: tc.ownerRefs,
				Status: corev1.PodStatus{
					Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
				},
			}

			c, scheme := newFakeClient(t, node, foreignPod)
			reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
			req := ctrl.Request{Namespace: "default", Name: "cosmos-hub"}

			_, err := reconciler.Reconcile(ctx, req)
			if !errors.Is(err, ErrOwnershipConflict) {
				t.Fatalf("expected ErrOwnershipConflict, got %v", err)
			}

			var updated cosmosv1alpha1.CosmosNode
			if err := c.Get(ctx, req.NamespacedName, &updated); err != nil {
				t.Fatal(err)
			}
			if updated.Status.Phase == cosmosv1alpha1.PhaseReady || updated.Status.Phase != cosmosv1alpha1.PhaseError {
				t.Fatalf("unrelated Ready Pod must not establish readiness; got Phase=%q", updated.Status.Phase)
			}
		})
	}
}

func TestCosmosNodeReconciler_ScaleToZeroDeletesPodAndRetainsPVC(t *testing.T) {
	ctx := context.Background()
	node := sampleCosmosNode(1)
	c, scheme := newFakeClient(t, node)
	reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
	req := ctrl.Request{Namespace: "default", Name: "cosmos-hub"}

	// 1. Scale = 1: create ConfigMap + PVC + Pod.
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	var originalPVC corev1.PersistentVolumeClaim
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0"}, &originalPVC); err != nil {
		t.Fatal(err)
	}

	// 2. Scale down to 0: Pod is deleted, PVC is retained.
	var current cosmosv1alpha1.CosmosNode
	if err := c.Get(ctx, req.NamespacedName, &current); err != nil {
		t.Fatal(err)
	}
	current.Spec.Replicas = 0
	current.Generation = 2
	if err := c.Update(ctx, &current); err != nil {
		t.Fatal(err)
	}
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("scale-down reconcile: %v", err)
	}
	var pod corev1.Pod
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0"}, &pod); !apierrors.IsNotFound(err) {
		t.Fatalf("expected Pod cosmos-hub-0 to be deleted on scale-to-zero, got err=%v", err)
	}
	var retainedPVC corev1.PersistentVolumeClaim
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0"}, &retainedPVC); err != nil {
		t.Fatalf("expected PVC cosmos-hub-0 to be retained on scale-to-zero: %v", err)
	}
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, req.NamespacedName, &current); err != nil {
		t.Fatal(err)
	}
	if current.Status.Phase != cosmosv1alpha1.PhasePending {
		t.Fatalf("expected Phase=Pending after scale-to-zero, got %q", current.Status.Phase)
	}

	// 3. Scale back up to 1: Pod is recreated reusing the retained PVC.
	current.Spec.Replicas = 1
	current.Generation = 3
	if err := c.Update(ctx, &current); err != nil {
		t.Fatal(err)
	}
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("scale-up reconcile: %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0"}, &pod); err != nil {
		t.Fatalf("expected recreated Pod cosmos-hub-0: %v", err)
	}
	if pod.Spec.Volumes[0].PersistentVolumeClaim.ClaimName != retainedPVC.Name {
		t.Fatalf("recreated Pod did not reuse retained PVC")
	}
}

func TestCosmosNodeReconciler_RejectsUnsupportedReplicas(t *testing.T) {
	ctx := context.Background()
	node := sampleCosmosNode(2)
	c, scheme := newFakeClient(t, node)
	reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
	req := ctrl.Request{Namespace: "default", Name: "cosmos-hub"}

	_, err := reconciler.Reconcile(ctx, req)
	if !errors.Is(err, ErrUnsupportedReplicas) {
		t.Fatalf("expected ErrUnsupportedReplicas for replicas=2, got %v", err)
	}

	var updated cosmosv1alpha1.CosmosNode
	if err := c.Get(ctx, req.NamespacedName, &updated); err != nil {
		t.Fatal(err)
	}
	if updated.Status.Phase != cosmosv1alpha1.PhaseError {
		t.Fatalf("expected Phase=Error for replicas=2, got %q", updated.Status.Phase)
	}
}

func TestCosmosNodeReconciler_TerminatingPodIsNotReady(t *testing.T) {
	ctx := context.Background()
	node := sampleCosmosNode(1)
	now := metav1.NewTime(time.Now())
	isController := true
	terminatingPod := &corev1.Pod{
		Name:              "cosmos-hub-0",
		Namespace:         "default",
		UID:               types.UID("pod-uid-1"),
		Finalizers:        []string{"cosmos.deferlabs.dev/test-hold"},
		DeletionTimestamp: &now,
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: cosmosv1alpha1.GroupVersion.String(),
			Kind:       "CosmosNode",
			Name:       node.Name,
			UID:        node.UID,
			Controller: &isController,
		}},
		Status: corev1.PodStatus{
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}

	c, scheme := newFakeClient(t, node, terminatingPod)
	reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
	req := ctrl.Request{Namespace: "default", Name: "cosmos-hub"}

	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("Reconcile with terminating pod: %v", err)
	}

	var updated cosmosv1alpha1.CosmosNode
	if err := c.Get(ctx, req.NamespacedName, &updated); err != nil {
		t.Fatal(err)
	}
	if updated.Status.Phase != cosmosv1alpha1.PhaseProgressing {
		t.Fatalf("terminating Pod with stale PodReady=True must report PhaseProgressing, got %q", updated.Status.Phase)
	}
}

func TestCosmosNodeReconciler_ScaleDownEnforcesUIDPrecondition(t *testing.T) {
	ctx := context.Background()
	scheme := newTestScheme(t)
	node := sampleCosmosNode(0)
	isController := true

	ownedPod := &corev1.Pod{
		Name:      "cosmos-hub-0",
		Namespace: "default",
		UID:       types.UID("owned-pod-uid"),
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: cosmosv1alpha1.GroupVersion.String(),
			Kind:       "CosmosNode",
			Name:       node.Name,
			UID:        node.UID,
			Controller: &isController,
		}},
	}
	replacementForeignPod := &corev1.Pod{
		Name:      "cosmos-hub-0",
		Namespace: "default",
		UID:       types.UID("foreign-replacement-uid"),
	}

	var sawUIDPrecondition types.UID
	var sawGracePeriod *int64
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&cosmosv1alpha1.CosmosNode{}, &corev1.Pod{}).
		WithObjects(node, ownedPod).
		WithInterceptorFuncs(interceptor.Funcs{
			Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				delOpts := &client.DeleteOptions{}
				for _, opt := range opts {
					opt.ApplyToDelete(delOpts)
				}
				sawGracePeriod = delOpts.GracePeriodSeconds
				if delOpts.Preconditions != nil && delOpts.Preconditions.UID != nil {
					sawUIDPrecondition = *delOpts.Preconditions.UID
				}
				if err := cl.Delete(ctx, obj); err != nil {
					return err
				}
				if err := cl.Create(ctx, replacementForeignPod.DeepCopy()); err != nil {
					return err
				}
				if delOpts.Preconditions == nil || delOpts.Preconditions.UID == nil ||
					*delOpts.Preconditions.UID != replacementForeignPod.UID {
					return apierrors.NewConflict(corev1.Resource("pods"), obj.GetName(), errors.New("UID precondition failed"))
				}
				return cl.Delete(ctx, replacementForeignPod)
			},
		}).
		Build()

	reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
	req := ctrl.Request{Namespace: "default", Name: "cosmos-hub"}

	_, err := reconciler.Reconcile(ctx, req)
	if !apierrors.IsConflict(err) {
		t.Fatalf("expected Conflict from UID precondition mismatch, got %v", err)
	}
	if sawUIDPrecondition != ownedPod.UID {
		t.Fatalf("expected Delete UID precondition %q, got %q", ownedPod.UID, sawUIDPrecondition)
	}
	if sawGracePeriod != nil && *sawGracePeriod <= 0 {
		t.Fatalf("expected graceful Delete (nil or >0 grace period), got %d", *sawGracePeriod)
	}

	var live corev1.Pod
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0"}, &live); err != nil {
		t.Fatalf("foreign replacement Pod should still exist: %v", err)
	}
	if live.UID != replacementForeignPod.UID {
		t.Fatalf("expected live Pod UID %q, got %q", replacementForeignPod.UID, live.UID)
	}

	_, err = reconciler.Reconcile(ctx, req)
	if !errors.Is(err, ErrOwnershipConflict) {
		t.Fatalf("expected ErrOwnershipConflict on follow-up reconcile, got %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0"}, &live); err != nil {
		t.Fatalf("foreign replacement Pod must remain untouched after ownership conflict: %v", err)
	}
}

func TestCosmosNodeReconciler_ConfigMapSSAPreservesAnnotationsAndTracksPendingRevision(t *testing.T) {
	ctx := context.Background()
	node := sampleCosmosNode(1)
	c, scheme := newFakeClient(t, node)
	reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
	req := ctrl.Request{Namespace: "default", Name: "cosmos-hub"}

	// 1. Initial reconcile creates ConfigMap, PVC, Pod with ConfigCurrent=True.
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}

	// Mark Pod Ready and add an unrelated foreign annotation to ConfigMap.
	var pod corev1.Pod
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0"}, &pod); err != nil {
		t.Fatal(err)
	}
	initialHash := pod.Annotations[configHashAnnotation]
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	if err := c.Status().Update(ctx, &pod); err != nil {
		t.Fatal(err)
	}

	var cm corev1.ConfigMap
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0-config"}, &cm); err != nil {
		t.Fatal(err)
	}
	if cm.Annotations == nil {
		cm.Annotations = map[string]string{}
	}
	cm.Annotations["user.example.com/keep"] = "yes"
	if err := c.Update(ctx, &cm); err != nil {
		t.Fatal(err)
	}

	// 2. Update TOML overrides on CosmosNode and re-reconcile.
	var current cosmosv1alpha1.CosmosNode
	if err := c.Get(ctx, req.NamespacedName, &current); err != nil {
		t.Fatal(err)
	}
	current.Spec.Chain.AppDBBackend = "pebbledb"
	current.Spec.Chain.ConfigTOMLOverrides = "[p2p]\nmax_num_inbound_peers = 40\n"
	current.Generation = 2
	if err := c.Update(ctx, &current); err != nil {
		t.Fatal(err)
	}
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("update reconcile: %v", err)
	}

	// ConfigMap updated via SSA while preserving foreign annotation.
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0-config"}, &cm); err != nil {
		t.Fatal(err)
	}
	if cm.Annotations["user.example.com/keep"] != "yes" {
		t.Fatalf("SSA clobbered foreign annotation: %+v", cm.Annotations)
	}
	if !strings.Contains(cm.Data[config.ConfigOverlayKey], "max_num_inbound_peers = 40") {
		t.Fatalf("ConfigMap did not update config-overlay.toml: %s", cm.Data[config.ConfigOverlayKey])
	}
	if !strings.Contains(cm.Data[config.AppOverlayKey], `app-db-backend = "pebbledb"`) {
		t.Fatalf("ConfigMap did not update app-overlay.toml: %s", cm.Data[config.AppOverlayKey])
	}

	// Pod retains its creation revision annotation (must not be rewritten in place),
	// and CosmosNode surfaces ConfigCurrent=False (ConfigPendingRollout).
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0"}, &pod); err != nil {
		t.Fatal(err)
	}
	if pod.Annotations[configHashAnnotation] != initialHash {
		t.Fatalf("Pod creation hash annotation should remain %q, got %q", initialHash, pod.Annotations[configHashAnnotation])
	}
	if err := c.Get(ctx, req.NamespacedName, &current); err != nil {
		t.Fatal(err)
	}
	cfgCond := meta.FindStatusCondition(current.Status.Conditions, conditionTypeConfigCurrent)
	if cfgCond == nil || cfgCond.Status != metav1.ConditionFalse || cfgCond.Reason != "ConfigPendingRollout" {
		t.Fatalf("expected ConfigCurrent=False (ConfigPendingRollout), got %+v", cfgCond)
	}

	// 3. Once the Pod is replaced and recreated, ConfigCurrent returns to True (ConfigUpToDate).
	if err := c.Delete(ctx, &pod); err != nil {
		t.Fatal(err)
	}
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("recreate reconcile: %v", err)
	}
	if err := c.Get(ctx, req.NamespacedName, &current); err != nil {
		t.Fatal(err)
	}
	cfgCond = meta.FindStatusCondition(current.Status.Conditions, conditionTypeConfigCurrent)
	if cfgCond == nil || cfgCond.Status != metav1.ConditionTrue || cfgCond.Reason != "ConfigUpToDate" {
		t.Fatalf("expected ConfigCurrent=True after Pod recreation, got %+v", cfgCond)
	}
}

func TestCosmosNodeReconciler_OlderPodWithoutProjectionReportsConfigMountMissing(t *testing.T) {
	ctx := context.Background()
	node := sampleCosmosNode(1)
	isController := true
	legacyPod := &corev1.Pod{
		Name:      "cosmos-hub-0",
		Namespace: "default",
		UID:       types.UID("legacy-pod-uid"),
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: cosmosv1alpha1.GroupVersion.String(),
			Kind:       "CosmosNode",
			Name:       node.Name,
			UID:        node.UID,
			Controller: &isController,
		}},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "node", Image: node.Spec.Chain.Image}},
		},
		Status: corev1.PodStatus{
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}

	c, scheme := newFakeClient(t, node, legacyPod)
	reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
	req := ctrl.Request{Namespace: "default", Name: "cosmos-hub"}

	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("Reconcile with legacy pod: %v", err)
	}

	var updated cosmosv1alpha1.CosmosNode
	if err := c.Get(ctx, req.NamespacedName, &updated); err != nil {
		t.Fatal(err)
	}
	cfgCond := meta.FindStatusCondition(updated.Status.Conditions, conditionTypeConfigCurrent)
	if cfgCond == nil || cfgCond.Status != metav1.ConditionFalse || cfgCond.Reason != "ConfigMountMissing" {
		t.Fatalf("expected ConfigCurrent=False (ConfigMountMissing) for pre-1B Pod, got %+v", cfgCond)
	}
}

func TestCosmosNodeReconciler_ConfigMapCreateRaceDoesNotAdoptForeignObject(t *testing.T) {
	ctx := context.Background()
	scheme := newTestScheme(t)
	node := sampleCosmosNode(1)

	foreignCM := &corev1.ConfigMap{
		Name:      "cosmos-hub-0-config",
		Namespace: "default",
		UID:       types.UID("foreign-cm-uid"),
		Data:      map[string]string{"unrelated": "keep-untouched"},
	}

	injected := false
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&cosmosv1alpha1.CosmosNode{}, &corev1.Pod{}).
		WithObjects(node).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if cm, ok := obj.(*corev1.ConfigMap); ok && cm.Name == "cosmos-hub-0-config" && !injected {
					injected = true
					// Another writer creates an unrelated ConfigMap between Get and Create.
					if err := cl.Create(ctx, foreignCM.DeepCopy()); err != nil {
						return err
					}
				}
				return cl.Create(ctx, obj, opts...)
			},
		}).
		Build()

	reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
	req := ctrl.Request{Namespace: "default", Name: "cosmos-hub"}

	// 1. First reconcile fails with AlreadyExists without modifying the foreign ConfigMap or creating PVC/Pod.
	_, err := reconciler.Reconcile(ctx, req)
	if !apierrors.IsAlreadyExists(err) {
		t.Fatalf("expected AlreadyExists on concurrent foreign ConfigMap create, got %v", err)
	}

	var live corev1.ConfigMap
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0-config"}, &live); err != nil {
		t.Fatal(err)
	}
	if live.UID != foreignCM.UID || len(live.OwnerReferences) != 0 ||
		live.Data["unrelated"] != "keep-untouched" || live.Data[config.ConfigOverlayKey] != "" {
		t.Fatalf("foreign ConfigMap was adopted or modified: uid=%q owners=%+v data=%+v", live.UID, live.OwnerReferences, live.Data)
	}

	var pvcs corev1.PersistentVolumeClaimList
	if err := c.List(ctx, &pvcs); err != nil {
		t.Fatal(err)
	}
	var pods corev1.PodList
	if err := c.List(ctx, &pods); err != nil {
		t.Fatal(err)
	}
	if len(pvcs.Items) != 0 || len(pods.Items) != 0 {
		t.Fatalf("expected 0 PVCs and 0 Pods after create race, got pvcs=%d pods=%d", len(pvcs.Items), len(pods.Items))
	}

	// 2. Follow-up reconcile observes the foreign owner and reports ErrOwnershipConflict.
	_, err = reconciler.Reconcile(ctx, req)
	if !errors.Is(err, ErrOwnershipConflict) {
		t.Fatalf("expected ErrOwnershipConflict on follow-up reconcile, got %v", err)
	}
}

func TestCosmosNodeReconciler_ConfigMapReplaceRaceEnforcesUIDAndRVPrecondition(t *testing.T) {
	ctx := context.Background()
	scheme := newTestScheme(t)
	node := sampleCosmosNode(1)
	isController := true

	ownedCM := &corev1.ConfigMap{
		Name:            "cosmos-hub-0-config",
		Namespace:       "default",
		UID:             types.UID("owned-cm-uid"),
		ResourceVersion: "10",
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: cosmosv1alpha1.GroupVersion.String(),
			Kind:       "CosmosNode",
			Name:       node.Name,
			UID:        node.UID,
			Controller: &isController,
		}},
		Data: map[string]string{config.ConfigOverlayKey: "old = true\n"},
	}
	replacementForeignCM := &corev1.ConfigMap{
		Name:      "cosmos-hub-0-config",
		Namespace: "default",
		UID:       types.UID("foreign-replacement-cm-uid"),
		Data:      map[string]string{config.AppOverlayKey: "foreign = true\n"},
	}

	var sawApplyUID types.UID
	var sawApplyRV string
	replaced := false
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&cosmosv1alpha1.CosmosNode{}, &corev1.Pod{}).
		WithObjects(node, ownedCM).
		WithInterceptorFuncs(interceptor.Funcs{
			Apply: func(ctx context.Context, cl client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
				if cmAC, ok := obj.(*corev1ac.ConfigMapApplyConfiguration); ok && !replaced {
					replaced = true
					if cmAC.UID != nil {
						sawApplyUID = *cmAC.UID
					}
					if cmAC.ResourceVersion != nil {
						sawApplyRV = *cmAC.ResourceVersion
					}
					// Replace owned ConfigMap with an unrelated one between Get and Apply.
					if err := cl.Delete(ctx, ownedCM.DeepCopy()); err != nil {
						return err
					}
					created := replacementForeignCM.DeepCopy()
					if err := cl.Create(ctx, created); err != nil {
						return err
					}
					// Enforce API-server UID/ResourceVersion preconditions on SSA.
					if sawApplyUID != created.UID || sawApplyRV != created.ResourceVersion {
						return apierrors.NewConflict(corev1.Resource("configmaps"), "cosmos-hub-0-config",
							errors.New("UID/ResourceVersion precondition mismatch"))
					}
				}
				return cl.Apply(ctx, obj, opts...)
			},
		}).
		Build()

	reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
	req := ctrl.Request{Namespace: "default", Name: "cosmos-hub"}

	// 1. Apply carries observed UID & ResourceVersion and fails with Conflict without touching replacement.
	_, err := reconciler.Reconcile(ctx, req)
	if !apierrors.IsConflict(err) {
		t.Fatalf("expected Conflict on ConfigMap replacement race, got %v", err)
	}
	if sawApplyUID != ownedCM.UID || sawApplyRV != ownedCM.ResourceVersion {
		t.Fatalf("expected SSA preconditions uid=%q rv=%q, got uid=%q rv=%q",
			ownedCM.UID, ownedCM.ResourceVersion, sawApplyUID, sawApplyRV)
	}

	var live corev1.ConfigMap
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0-config"}, &live); err != nil {
		t.Fatal(err)
	}
	if live.UID != replacementForeignCM.UID || len(live.OwnerReferences) != 0 ||
		live.Data[config.AppOverlayKey] != "foreign = true\n" {
		t.Fatalf("foreign replacement ConfigMap was modified: uid=%q owners=%+v data=%+v", live.UID, live.OwnerReferences, live.Data)
	}

	var pvcs corev1.PersistentVolumeClaimList
	if err := c.List(ctx, &pvcs); err != nil {
		t.Fatal(err)
	}
	var pods corev1.PodList
	if err := c.List(ctx, &pods); err != nil {
		t.Fatal(err)
	}
	if len(pvcs.Items) != 0 || len(pods.Items) != 0 {
		t.Fatalf("expected 0 PVCs and 0 Pods after replace race, got pvcs=%d pods=%d", len(pvcs.Items), len(pods.Items))
	}

	// 2. Follow-up reconcile sees foreign owner and reports ErrOwnershipConflict.
	_, err = reconciler.Reconcile(ctx, req)
	if !errors.Is(err, ErrOwnershipConflict) {
		t.Fatalf("expected ErrOwnershipConflict on follow-up reconcile, got %v", err)
	}
}

func TestCosmosNodeReconciler_SkipsApplyingToTerminatingConfigMap(t *testing.T) {
	ctx := context.Background()
	node := sampleCosmosNode(1)
	now := metav1.NewTime(time.Now())
	isController := true
	terminatingCM := &corev1.ConfigMap{
		Name:              "cosmos-hub-0-config",
		Namespace:         "default",
		UID:               types.UID("term-cm-uid"),
		Finalizers:        []string{"cosmos.deferlabs.dev/test-hold"},
		DeletionTimestamp: &now,
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: cosmosv1alpha1.GroupVersion.String(),
			Kind:       "CosmosNode",
			Name:       node.Name,
			UID:        node.UID,
			Controller: &isController,
		}},
	}

	c, scheme := newFakeClient(t, node, terminatingCM)
	reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
	req := ctrl.Request{Namespace: "default", Name: "cosmos-hub"}

	_, err := reconciler.Reconcile(ctx, req)
	if !errors.Is(err, ErrResourceTerminating) {
		t.Fatalf("expected ErrResourceTerminating for terminating ConfigMap, got %v", err)
	}
}

func TestCosmosNodeReconciler_RejectsConflictingConfigMap(t *testing.T) {
	isController := true
	cases := []struct {
		name      string
		ownerRefs []metav1.OwnerReference
	}{
		{name: "unowned_configmap", ownerRefs: nil},
		{
			name: "different_controller_uid",
			ownerRefs: []metav1.OwnerReference{{
				APIVersion: cosmosv1alpha1.GroupVersion.String(),
				Kind:       "CosmosNode",
				Name:       "cosmos-hub",
				UID:        types.UID("previous-uid-9999"),
				Controller: &isController,
			}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			node := sampleCosmosNode(1)
			foreignCM := &corev1.ConfigMap{
				Name:            "cosmos-hub-0-config",
				Namespace:       "default",
				OwnerReferences: tc.ownerRefs,
				Data:            map[string]string{"foreign": "do-not-touch"},
			}

			c, scheme := newFakeClient(t, node, foreignCM)
			reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
			req := ctrl.Request{Namespace: "default", Name: "cosmos-hub"}

			_, err := reconciler.Reconcile(ctx, req)
			if !errors.Is(err, ErrOwnershipConflict) {
				t.Fatalf("expected ErrOwnershipConflict, got %v", err)
			}

			var cm corev1.ConfigMap
			if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0-config"}, &cm); err != nil {
				t.Fatal(err)
			}
			if cm.Data["foreign"] != "do-not-touch" || cm.Data[config.ConfigOverlayKey] != "" {
				t.Fatalf("foreign ConfigMap was modified: %+v", cm.Data)
			}
			var pods corev1.PodList
			if err := c.List(ctx, &pods); err != nil {
				t.Fatal(err)
			}
			if len(pods.Items) != 0 {
				t.Fatalf("expected 0 Pods on ConfigMap ownership conflict, got %d", len(pods.Items))
			}
		})
	}
}

func TestCosmosNodeReconciler_ChainHomeValidationAndCustomHomeMount(t *testing.T) {
	invalidHomes := []string{
		"/etc/cosmos-overlays",
		"/etc/cosmos-overlays/",
		"/etc/cosmos-overlays/data",
		"/etc",
		"/",
		"relative/chain",
	}
	for _, home := range invalidHomes {
		t.Run("invalid_"+home, func(t *testing.T) {
			ctx := context.Background()
			node := sampleCosmosNode(1)
			node.Spec.Chain.Home = home
			c, scheme := newFakeClient(t, node)
			reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
			req := ctrl.Request{Namespace: "default", Name: "cosmos-hub"}

			_, err := reconciler.Reconcile(ctx, req)
			if !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("home=%q: expected ErrInvalidConfig, got %v", home, err)
			}
			var cms corev1.ConfigMapList
			if err := c.List(ctx, &cms); err != nil {
				t.Fatal(err)
			}
			var pods corev1.PodList
			if err := c.List(ctx, &pods); err != nil {
				t.Fatal(err)
			}
			if len(cms.Items) != 0 || len(pods.Items) != 0 {
				t.Fatalf("home=%q: expected 0 child resources on invalid home, got cms=%d pods=%d",
					home, len(cms.Items), len(pods.Items))
			}
		})
	}

	t.Run("valid_custom_home_with_space", func(t *testing.T) {
		ctx := context.Background()
		node := sampleCosmosNode(1)
		node.Spec.Chain.Home = "/var/lib/chain data/"
		wantOverlays, err := config.RenderOverlays(node.Spec.Chain)
		if err != nil {
			t.Fatal(err)
		}

		c, scheme := newFakeClient(t, node)
		reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
		req := ctrl.Request{Namespace: "default", Name: "cosmos-hub"}

		if _, err := reconciler.Reconcile(ctx, req); err != nil {
			t.Fatalf("Reconcile valid custom home: %v", err)
		}

		var pod corev1.Pod
		if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0"}, &pod); err != nil {
			t.Fatal(err)
		}
		if pod.Annotations[configHashAnnotation] != wantOverlays.Hash {
			t.Fatalf("hash mismatch: got %q, want %q", pod.Annotations[configHashAnnotation], wantOverlays.Hash)
		}

		// Verify volume-perms passes chown args directly (no shell word-splitting on spaces).
		if len(pod.Spec.InitContainers) != 1 {
			t.Fatalf("expected 1 init container, got %d", len(pod.Spec.InitContainers))
		}
		initC := pod.Spec.InitContainers[0]
		wantCmd := []string{"chown", "1025:1025", "/var/lib/chain data"}
		if len(initC.Command) != len(wantCmd) ||
			initC.Command[0] != wantCmd[0] ||
			initC.Command[1] != wantCmd[1] ||
			initC.Command[2] != wantCmd[2] {
			t.Fatalf("unexpected volume-perms command: got %q, want %q", initC.Command, wantCmd)
		}
		if len(initC.VolumeMounts) != 1 || initC.VolumeMounts[0].MountPath != "/var/lib/chain data" {
			t.Fatalf("unexpected volume-perms mount: %+v", initC.VolumeMounts)
		}

		mounts := pod.Spec.Containers[0].VolumeMounts
		if len(mounts) != 2 {
			t.Fatalf("expected 2 volume mounts, got %+v", mounts)
		}
		if mounts[0].Name != "chain-data" || mounts[0].MountPath != "/var/lib/chain data" || mounts[0].ReadOnly {
			t.Fatalf("unexpected chain-data mount: %+v", mounts[0])
		}
		if mounts[1].Name != configOverlaysVol || mounts[1].MountPath != configOverlaysMount || !mounts[1].ReadOnly {
			t.Fatalf("unexpected config-overlays mount: %+v", mounts[1])
		}
		if !podHasConfigProjection(&pod, "cosmos-hub-0-config") {
			t.Fatalf("expected config-overlays projection referencing cosmos-hub-0-config")
		}
	})
}

func TestCosmosNodeReconciler_InvalidTOMLFailsCleanly(t *testing.T) {
	ctx := context.Background()
	node := sampleCosmosNode(1)
	node.Spec.Chain.ConfigTOMLOverrides = "not = [valid toml"
	c, scheme := newFakeClient(t, node)
	reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
	req := ctrl.Request{Namespace: "default", Name: "cosmos-hub"}

	_, err := reconciler.Reconcile(ctx, req)
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig, got %v", err)
	}

	var updated cosmosv1alpha1.CosmosNode
	if err := c.Get(ctx, req.NamespacedName, &updated); err != nil {
		t.Fatal(err)
	}
	if updated.Status.Phase != cosmosv1alpha1.PhaseError {
		t.Fatalf("expected Phase=Error on invalid TOML, got %q", updated.Status.Phase)
	}
	var cms corev1.ConfigMapList
	if err := c.List(ctx, &cms); err != nil {
		t.Fatal(err)
	}
	if len(cms.Items) != 0 {
		t.Fatalf("expected 0 ConfigMaps created on invalid TOML, got %d", len(cms.Items))
	}
}
