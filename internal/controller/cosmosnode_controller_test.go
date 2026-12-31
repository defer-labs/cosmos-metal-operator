package controller

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode"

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
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/yaml"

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
	ctx := t.Context()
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
		t.Fatalf("expected valid read-only config-overlays projection on Pod: volumes=%+v initContainers=%+v",
			pod.Spec.Volumes, pod.Spec.InitContainers)
	}
	wantInits := []string{initContainerVolumePerms, initContainerChainInit, initContainerConfigMerge}
	if len(pod.Spec.InitContainers) != len(wantInits) {
		t.Fatalf("expected init containers %v, got %d (%+v)", wantInits, len(pod.Spec.InitContainers), pod.Spec.InitContainers)
	}
	for i, name := range wantInits {
		if pod.Spec.InitContainers[i].Name != name {
			t.Fatalf("initContainer[%d] = %q, want %q", i, pod.Spec.InitContainers[i].Name, name)
		}
	}
	if pod.Spec.InitContainers[2].Image != DefaultHelperImage {
		t.Fatalf("config-merge image = %q, want %q", pod.Spec.InitContainers[2].Image, DefaultHelperImage)
	}
	if len(pod.Spec.Containers) != 2 || pod.Spec.Containers[0].Name != containerNode || pod.Spec.Containers[1].Name != containerHealthcheck {
		t.Fatalf("expected [node, healthcheck] containers, got %+v", pod.Spec.Containers)
	}
	hc := pod.Spec.Containers[1]
	if hc.Image != DefaultHelperImage || len(hc.VolumeMounts) != 1 || !hc.VolumeMounts[0].ReadOnly || hc.VolumeMounts[0].MountPath != "/chain" {
		t.Fatalf("unexpected healthcheck sidecar spec: %+v", hc)
	}
	if hc.ReadinessProbe == nil || hc.ReadinessProbe.HTTPGet == nil || hc.ReadinessProbe.HTTPGet.Path != "/ready" {
		t.Fatalf("expected /ready readiness probe on healthcheck sidecar, got %+v", hc.ReadinessProbe)
	}
	if hc.LivenessProbe == nil || hc.LivenessProbe.HTTPGet == nil || hc.LivenessProbe.HTTPGet.Path != "/livez" {
		t.Fatalf("expected /livez liveness probe on healthcheck sidecar, got %+v", hc.LivenessProbe)
	}

	var updated cosmosv1alpha1.CosmosNode
	if err := c.Get(ctx, req.NamespacedName, &updated); err != nil {
		t.Fatal(err)
	}
	if updated.Status.Phase != cosmosv1alpha1.PhaseProgressing || updated.Status.ObservedGeneration != 1 {
		t.Fatalf("unexpected status after first reconcile: %+v", updated.Status)
	}
	cfgCond := meta.FindStatusCondition(updated.Status.Conditions, cosmosv1alpha1.ConditionConfigCurrent)
	if cfgCond == nil || cfgCond.Status != metav1.ConditionTrue || cfgCond.Reason != cosmosv1alpha1.ReasonConfigUpToDate {
		t.Fatalf("expected ConfigCurrent=True (ConfigUpToDate), got %+v", cfgCond)
	}
	hcCond := meta.FindStatusCondition(updated.Status.Conditions, cosmosv1alpha1.ConditionHealthcheckCurrent)
	if hcCond == nil || hcCond.Status != metav1.ConditionTrue || hcCond.Reason != cosmosv1alpha1.ReasonHealthcheckUpToDate {
		t.Fatalf("expected HealthcheckCurrent=True (HealthcheckUpToDate), got %+v", hcCond)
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
	cfgCond = meta.FindStatusCondition(updated.Status.Conditions, cosmosv1alpha1.ConditionConfigCurrent)
	if cfgCond == nil || cfgCond.Status != metav1.ConditionTrue {
		t.Fatalf("expected ConfigCurrent=True on unchanged render, got %+v", cfgCond)
	}
}

func TestCosmosNodeReconciler_TerminatingParentCreatesNothing(t *testing.T) {
	ctx := t.Context()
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
				Controller: new(true),
			}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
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
				Controller: new(true),
			}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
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
	ctx := t.Context()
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
	ctx := t.Context()
	node := sampleCosmosNode(2)
	c, scheme := newFakeClient(t, node)
	reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
	req := ctrl.Request{Namespace: "default", Name: "cosmos-hub"}

	_, err := reconciler.Reconcile(ctx, req)
	if !errors.Is(err, ErrUnsupportedReplicas) {
		t.Fatalf("expected ErrUnsupportedReplicas for replicas=2, got %v", err)
	}
	if !errors.Is(err, reconcile.TerminalError(nil)) {
		t.Fatalf("expected user-fixable ErrUnsupportedReplicas to be wrapped with reconcile.TerminalError, got %v", err)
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
	ctx := t.Context()
	node := sampleCosmosNode(1)
	now := metav1.NewTime(time.Now())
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
			Controller: new(true),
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
	ctx := t.Context()
	scheme := newTestScheme(t)
	node := sampleCosmosNode(0)

	ownedPod := &corev1.Pod{
		Name:      "cosmos-hub-0",
		Namespace: "default",
		UID:       types.UID("owned-pod-uid"),
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: cosmosv1alpha1.GroupVersion.String(),
			Kind:       "CosmosNode",
			Name:       node.Name,
			UID:        node.UID,
			Controller: new(true),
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
	ctx := t.Context()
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
	cfgCond := meta.FindStatusCondition(current.Status.Conditions, cosmosv1alpha1.ConditionConfigCurrent)
	if cfgCond == nil || cfgCond.Status != metav1.ConditionFalse || cfgCond.Reason != cosmosv1alpha1.ReasonConfigPendingRollout {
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
	cfgCond = meta.FindStatusCondition(current.Status.Conditions, cosmosv1alpha1.ConditionConfigCurrent)
	if cfgCond == nil || cfgCond.Status != metav1.ConditionTrue || cfgCond.Reason != cosmosv1alpha1.ReasonConfigUpToDate {
		t.Fatalf("expected ConfigCurrent=True after Pod recreation, got %+v", cfgCond)
	}
}

func TestCosmosNodeReconciler_OlderPodWithoutProjectionReportsConfigMountMissing(t *testing.T) {
	ctx := t.Context()
	node := sampleCosmosNode(1)
	legacyPod := &corev1.Pod{
		Name:      "cosmos-hub-0",
		Namespace: "default",
		UID:       types.UID("legacy-pod-uid"),
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: cosmosv1alpha1.GroupVersion.String(),
			Kind:       "CosmosNode",
			Name:       node.Name,
			UID:        node.UID,
			Controller: new(true),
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
	cfgCond := meta.FindStatusCondition(updated.Status.Conditions, cosmosv1alpha1.ConditionConfigCurrent)
	if cfgCond == nil || cfgCond.Status != metav1.ConditionFalse || cfgCond.Reason != cosmosv1alpha1.ReasonConfigMountMissing {
		t.Fatalf("expected ConfigCurrent=False (ConfigMountMissing) for pre-1B Pod, got %+v", cfgCond)
	}
	hcCond := meta.FindStatusCondition(updated.Status.Conditions, cosmosv1alpha1.ConditionHealthcheckCurrent)
	if hcCond == nil || hcCond.Status != metav1.ConditionFalse || hcCond.Reason != cosmosv1alpha1.ReasonHealthcheckMissing {
		t.Fatalf("expected HealthcheckCurrent=False (HealthcheckMissing) for legacy Pod, got %+v", hcCond)
	}
}

func TestCosmosNodeReconciler_ConfigMapCreateRaceDoesNotAdoptForeignObject(t *testing.T) {
	ctx := t.Context()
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
	ctx := t.Context()
	scheme := newTestScheme(t)
	node := sampleCosmosNode(1)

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
			Controller: new(true),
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
	ctx := t.Context()
	node := sampleCosmosNode(1)
	now := metav1.NewTime(time.Now())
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
			Controller: new(true),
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
				Controller: new(true),
			}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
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
		"/etc/",
		"/tmp",
		"/tmp/",
		"/tmp/chain-defaults",
		"/tmp/chain-defaults/",
		"/tmp/chain-defaults/sub",
		"/",
		"relative/chain",
	}
	for _, home := range invalidHomes {
		t.Run("invalid_"+home, func(t *testing.T) {
			ctx := t.Context()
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
		ctx := t.Context()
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

		// Verify volume-perms passes chown args directly (no shell word-splitting on spaces)
		// and chain-init + config-merge receive the exact cleaned path.
		if len(pod.Spec.InitContainers) != 3 {
			t.Fatalf("expected 3 init containers, got %d", len(pod.Spec.InitContainers))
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

		chainInit := pod.Spec.InitContainers[1]
		if chainInit.Name != initContainerChainInit || len(chainInit.Command) != 10 ||
			chainInit.Command[7] != "/var/lib/chain data" || chainInit.Command[9] != "false" {
			t.Fatalf("unexpected chain-init command: %q", chainInit.Command)
		}

		configMerge := pod.Spec.InitContainers[2]
		if configMerge.Name != initContainerConfigMerge {
			t.Fatalf("expected config-merge init container, got %q", configMerge.Name)
		}
		if len(configMerge.Args) != 9 ||
			configMerge.Args[6] != "/var/lib/chain data/config" ||
			configMerge.Args[7] != "--expected-hash" ||
			configMerge.Args[8] != wantOverlays.Hash {
			t.Fatalf("unexpected config-merge args: %q", configMerge.Args)
		}

		mounts := pod.Spec.Containers[0].VolumeMounts
		if len(mounts) != 1 {
			t.Fatalf("expected 1 volume mount on node container, got %+v", mounts)
		}
		if mounts[0].Name != "chain-data" || mounts[0].MountPath != "/var/lib/chain data" || mounts[0].ReadOnly {
			t.Fatalf("unexpected chain-data mount: %+v", mounts[0])
		}
		if !podHasConfigProjection(&pod, "cosmos-hub-0-config") {
			t.Fatalf("expected config-overlays projection referencing cosmos-hub-0-config")
		}
	})
}

func TestCosmosNodeReconciler_BootstrapInitPipelineAndValidation(t *testing.T) {
	t.Run("wires_ordered_init_pipeline_with_bootstrap_and_custom_helper_image", func(t *testing.T) {
		ctx := t.Context()
		node := sampleCosmosNode(1)
		sha := strings.Repeat("AB", 32)
		node.Spec.Bootstrap = &cosmosv1alpha1.BootstrapSpec{
			GenesisURL:    "https://snapshots.example.com/genesis.json.gz",
			GenesisSHA256: sha,
			AddrbookURL:   "https://snapshots.example.com/addrbook.json",
		}

		c, scheme := newFakeClient(t, node)
		reconciler := &CosmosNodeReconciler{
			Client:      c,
			Scheme:      scheme,
			HelperImage: "registry.internal/node-agent:v0.1.0",
		}
		req := ctrl.Request{Namespace: "default", Name: "cosmos-hub"}

		if _, err := reconciler.Reconcile(ctx, req); err != nil {
			t.Fatalf("Reconcile with bootstrap: %v", err)
		}

		var pod corev1.Pod
		if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0"}, &pod); err != nil {
			t.Fatal(err)
		}

		wantNames := []string{
			initContainerVolumePerms,
			initContainerChainInit,
			initContainerBootstrap,
			initContainerConfigMerge,
		}
		if len(pod.Spec.InitContainers) != len(wantNames) {
			t.Fatalf("expected %d init containers (%v), got %d", len(wantNames), wantNames, len(pod.Spec.InitContainers))
		}
		for i, want := range wantNames {
			if pod.Spec.InitContainers[i].Name != want {
				t.Fatalf("initContainer[%d] = %q, want %q", i, pod.Spec.InitContainers[i].Name, want)
			}
		}

		chainInitC := pod.Spec.InitContainers[1]
		if len(chainInitC.Command) != 10 || chainInitC.Command[9] != "true" {
			t.Fatalf("expected chain-init has_genesis_url=\"true\", got %q", chainInitC.Command)
		}

		bootstrapC := pod.Spec.InitContainers[2]
		if bootstrapC.Image != "registry.internal/node-agent:v0.1.0" {
			t.Fatalf("bootstrap image = %q, want custom helper image", bootstrapC.Image)
		}
		wantArgs := []string{
			"bootstrap",
			"--home", "/chain",
			"--chain-id", "cosmoshub-4",
			"--genesis-url", "https://snapshots.example.com/genesis.json.gz",
			"--genesis-sha256", strings.ToLower(sha),
			"--addrbook-url", "https://snapshots.example.com/addrbook.json",
		}
		if len(bootstrapC.Args) != len(wantArgs) {
			t.Fatalf("bootstrap args mismatch:\ngot:  %q\nwant: %q", bootstrapC.Args, wantArgs)
		}
		for i := range wantArgs {
			if bootstrapC.Args[i] != wantArgs[i] {
				t.Fatalf("bootstrap arg[%d] = %q, want %q", i, bootstrapC.Args[i], wantArgs[i])
			}
		}

		configMergeC := pod.Spec.InitContainers[3]
		if configMergeC.Image != "registry.internal/node-agent:v0.1.0" {
			t.Fatalf("config-merge image = %q, want custom helper image", configMergeC.Image)
		}
	})

	t.Run("rejects_invalid_bootstrap_before_creating_resources", func(t *testing.T) {
		invalidSpecs := []struct {
			name string
			spec *cosmosv1alpha1.BootstrapSpec
		}{
			{
				name: "sha_without_genesis_url",
				spec: &cosmosv1alpha1.BootstrapSpec{GenesisSHA256: strings.Repeat("a", 64)},
			},
			{
				name: "invalid_genesis_scheme",
				spec: &cosmosv1alpha1.BootstrapSpec{GenesisURL: "file:///etc/passwd"},
			},
			{
				name: "genesis_missing_host",
				spec: &cosmosv1alpha1.BootstrapSpec{GenesisURL: "https://"},
			},
			{
				name: "invalid_sha_length",
				spec: &cosmosv1alpha1.BootstrapSpec{
					GenesisURL:    "https://example.com/genesis.json",
					GenesisSHA256: "deadbeef",
				},
			},
			{
				name: "invalid_addrbook_scheme",
				spec: &cosmosv1alpha1.BootstrapSpec{AddrbookURL: "ftp://example.com/addrbook.json"},
			},
		}

		for _, tc := range invalidSpecs {
			t.Run(tc.name, func(t *testing.T) {
				ctx := t.Context()
				node := sampleCosmosNode(1)
				node.Spec.Bootstrap = tc.spec
				c, scheme := newFakeClient(t, node)
				reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
				req := ctrl.Request{Namespace: "default", Name: "cosmos-hub"}

				_, err := reconciler.Reconcile(ctx, req)
				if !errors.Is(err, ErrInvalidConfig) {
					t.Fatalf("expected ErrInvalidConfig, got %v", err)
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
					t.Fatalf("expected 0 child resources on invalid bootstrap, got cms=%d pods=%d", len(cms.Items), len(pods.Items))
				}
			})
		}
	})
}

func TestCosmosNodeReconciler_BootstrapEditsSurfacedOnReadyAndWaitingPods(t *testing.T) {
	for _, podReady := range []bool{true, false} {
		name := "waiting_on_bootstrap"
		if podReady {
			name = "ready_pod"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			node := sampleCosmosNode(1)
			node.Spec.Bootstrap = &cosmosv1alpha1.BootstrapSpec{
				GenesisURL: "https://snapshots.example.com/v1/genesis.json",
			}

			c, scheme := newFakeClient(t, node)
			reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
			req := ctrl.Request{Namespace: "default", Name: "cosmos-hub"}

			if _, err := reconciler.Reconcile(ctx, req); err != nil {
				t.Fatalf("initial reconcile: %v", err)
			}

			var pod corev1.Pod
			if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0"}, &pod); err != nil {
				t.Fatal(err)
			}
			initialBootstrapHash := pod.Annotations[bootstrapHashAnnotation]
			if podReady {
				pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
				if err := c.Status().Update(ctx, &pod); err != nil {
					t.Fatal(err)
				}
			}

			// Edit bootstrap URL + add SHA-256 checksum on the CosmosNode.
			var current cosmosv1alpha1.CosmosNode
			if err := c.Get(ctx, req.NamespacedName, &current); err != nil {
				t.Fatal(err)
			}
			current.Spec.Bootstrap = &cosmosv1alpha1.BootstrapSpec{
				GenesisURL:    "https://snapshots.example.com/v2/genesis.json",
				GenesisSHA256: strings.Repeat("a", 64),
			}
			current.Generation = 2
			if err := c.Update(ctx, &current); err != nil {
				t.Fatal(err)
			}

			if _, err := reconciler.Reconcile(ctx, req); err != nil {
				t.Fatalf("reconcile after bootstrap edit: %v", err)
			}

			// Phase 1 leaves automatic Pod replacement to Phase 3: Pod stays intact with original revision.
			if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0"}, &pod); err != nil {
				t.Fatalf("Pod should not be automatically replaced on bootstrap edit in Phase 1: %v", err)
			}
			if pod.Annotations[bootstrapHashAnnotation] != initialBootstrapHash {
				t.Fatalf("Pod bootstrap-hash annotation was rewritten in place")
			}

			// Status MUST surface BootstrapCurrent=False (BootstrapPendingRollout) while keeping ConfigCurrent=True.
			if err := c.Get(ctx, req.NamespacedName, &current); err != nil {
				t.Fatal(err)
			}
			bCond := meta.FindStatusCondition(current.Status.Conditions, cosmosv1alpha1.ConditionBootstrapCurrent)
			if bCond == nil || bCond.Status != metav1.ConditionFalse || bCond.Reason != cosmosv1alpha1.ReasonBootstrapPendingRollout {
				t.Fatalf("expected BootstrapCurrent=False (BootstrapPendingRollout), got %+v", bCond)
			}
			cfgCond := meta.FindStatusCondition(current.Status.Conditions, cosmosv1alpha1.ConditionConfigCurrent)
			if cfgCond == nil || cfgCond.Status != metav1.ConditionTrue {
				t.Fatalf("expected ConfigCurrent=True on bootstrap-only edit, got %+v", cfgCond)
			}

			// Once Pod is manually deleted and recreated, BootstrapCurrent returns to True.
			if err := c.Delete(ctx, &pod); err != nil {
				t.Fatal(err)
			}
			if _, err := reconciler.Reconcile(ctx, req); err != nil {
				t.Fatalf("recreate reconcile: %v", err)
			}
			if err := c.Get(ctx, req.NamespacedName, &current); err != nil {
				t.Fatal(err)
			}
			bCond = meta.FindStatusCondition(current.Status.Conditions, cosmosv1alpha1.ConditionBootstrapCurrent)
			if bCond == nil || bCond.Status != metav1.ConditionTrue || bCond.Reason != cosmosv1alpha1.ReasonBootstrapUpToDate {
				t.Fatalf("expected BootstrapCurrent=True after Pod recreation, got %+v", bCond)
			}
		})
	}
}

func TestCosmosNodeReconciler_RecoversStaleConfigMergeMismatchPod(t *testing.T) {
	ctx := t.Context()
	node := sampleCosmosNode(1)
	c, scheme := newFakeClient(t, node)
	reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
	req := ctrl.Request{Namespace: "default", Name: "cosmos-hub"}

	// 1. Initial reconcile creates ConfigMap + PVC + Pod at hash1.
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}

	// 2. User updates TOML overrides -> ConfigMap updates to hash2 while Pod still expects hash1.
	var current cosmosv1alpha1.CosmosNode
	if err := c.Get(ctx, req.NamespacedName, &current); err != nil {
		t.Fatal(err)
	}
	current.Spec.Chain.AppDBBackend = "pebbledb"
	current.Generation = 2
	if err := c.Update(ctx, &current); err != nil {
		t.Fatal(err)
	}

	// Simulate config-merge failing with exit code 1 (non-hash error): Pod MUST NOT be auto-deleted.
	var pod corev1.Pod
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0"}, &pod); err != nil {
		t.Fatal(err)
	}
	pod.Status.InitContainerStatuses = []corev1.ContainerStatus{{
		Name: initContainerConfigMerge,
		State: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{ExitCode: 1},
		},
	}}
	if err := c.Status().Update(ctx, &pod); err != nil {
		t.Fatal(err)
	}
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0"}, &pod); err != nil {
		t.Fatalf("Pod with exit code 1 should not be auto-deleted: %v", err)
	}

	// 3. Simulate config-merge failing with ExitCodeConfigHashMismatch (4) in CrashLoopBackOff:
	// controller deletes the stuck unstarted Pod so the next reconcile recreates it cleanly at hash2.
	pod.Status.InitContainerStatuses = []corev1.ContainerStatus{{
		Name: initContainerConfigMerge,
		State: corev1.ContainerState{
			Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"},
		},
		LastTerminationState: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{ExitCode: configHashMismatchExitCode},
		},
	}}
	if err := c.Status().Update(ctx, &pod); err != nil {
		t.Fatal(err)
	}
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("recovery reconcile: %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0"}, &pod); !apierrors.IsNotFound(err) {
		t.Fatalf("expected stuck Pod to be deleted for recovery, got err=%v", err)
	}

	// Follow-up reconcile creates a fresh Pod with the new desired hash and ConfigCurrent=True.
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("recreate reconcile: %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0"}, &pod); err != nil {
		t.Fatalf("expected recreated Pod: %v", err)
	}
	wantOverlays, err := config.RenderOverlays(current.Spec.Chain)
	if err != nil {
		t.Fatal(err)
	}
	if pod.Annotations[configHashAnnotation] != wantOverlays.Hash {
		t.Fatalf("recreated Pod hash = %q, want %q", pod.Annotations[configHashAnnotation], wantOverlays.Hash)
	}
}

func TestChainInitScript_HandlesInterruptionRestartAndLegacyPopulatedHome(t *testing.T) {
	ctx := t.Context()

	runScript := func(t *testing.T, binPath, homeDir, defaultsDir string, hasGenesisURL bool) ([]byte, error) {
		t.Helper()
		flag := "false"
		if hasGenesisURL {
			flag = "true"
		}
		cmd := exec.CommandContext(ctx, "sh", "-ec", chainInitScript, "_", binPath, "cosmoshub-4", "cosmos-hub-0", homeDir, defaultsDir, flag)
		return cmd.CombinedOutput()
	}

	// Write a stub chain binary that:
	// - logs every "--home <dir>" invocation to $CALL_LOG
	// - if $FAIL_ONCE_FILE exists, creates "$home/data" and exits 21 after removing $FAIL_ONCE_FILE
	// - otherwise creates data/ + config/{genesis,node_key,priv_validator_key}.json + config/{config,app}.toml
	makeStubBinary := func(t *testing.T, dir, callLog, failOnceFile string) string {
		t.Helper()
		binPath := filepath.Join(dir, "stub-chaind")
		script := `#!/bin/sh
set -e
home=""
while [ $# -gt 0 ]; do
  if [ "$1" = "--home" ]; then
    home="$2"
    shift 2
  else
    shift
  fi
done
echo "$home" >> "` + callLog + `"
if [ -f "` + failOnceFile + `" ]; then
  rm -f "` + failOnceFile + `"
  mkdir -p "$home/data"
  exit 21
fi
mkdir -p "$home/data" "$home/config"
printf '{"chain_id":"cosmoshub-4"}\n' > "$home/config/genesis.json"
printf '{"priv_key":"generated"}\n' > "$home/config/node_key.json"
printf '{"priv_key":"val"}\n' > "$home/config/priv_validator_key.json"
printf 'moniker = "fresh-default"\n' > "$home/config/config.toml"
printf 'minimum-gas-prices = "0uatom"\n' > "$home/config/app.toml"
`
		if err := os.WriteFile(binPath, []byte(script), 0o700); err != nil {
			t.Fatal(err)
		}
		return binPath
	}

	t.Run("interruption_after_data_creation_recovers_on_retry", func(t *testing.T) {
		tmp := t.TempDir()
		homeDir := filepath.Join(tmp, "chain home")
		defaultsDir := filepath.Join(tmp, "defaults")
		if err := os.MkdirAll(homeDir, 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(defaultsDir, 0o750); err != nil {
			t.Fatal(err)
		}
		callLog := filepath.Join(tmp, "calls.log")
		failOnce := filepath.Join(tmp, "fail-once")
		if err := os.WriteFile(failOnce, []byte("1"), 0o600); err != nil {
			t.Fatal(err)
		}
		stub := makeStubBinary(t, tmp, callLog, failOnce)

		// Attempt 1 fails with exit 21 after creating data/.
		if _, err := runScript(t, stub, homeDir, defaultsDir, false); err == nil {
			t.Fatalf("expected first run to fail when stub exits 21")
		}
		if _, err := os.Stat(filepath.Join(homeDir, ".chain-init-complete")); !os.IsNotExist(err) {
			t.Fatalf("init marker must not exist after interrupted init")
		}
		if _, err := os.Stat(filepath.Join(homeDir, ".chain-init-in-progress")); err != nil {
			t.Fatalf("expected in-progress marker after interrupted first init: %v", err)
		}

		// Attempt 2 MUST finish initializing homeDir (creating genesis & keys) AND write defaultsDir.
		if out, err := runScript(t, stub, homeDir, defaultsDir, false); err != nil {
			t.Fatalf("retry run failed: %v\n%s", err, out)
		}
		if _, err := os.Stat(filepath.Join(homeDir, ".chain-init-in-progress")); !os.IsNotExist(err) {
			t.Fatalf("in-progress marker must be cleared after successful init")
		}
		for _, p := range []string{
			filepath.Join(homeDir, ".chain-init-complete"),
			filepath.Join(homeDir, "config", "genesis.json"),
			filepath.Join(homeDir, "config", "node_key.json"),
			filepath.Join(homeDir, "config", "priv_validator_key.json"),
			filepath.Join(defaultsDir, "config", "config.toml"),
			filepath.Join(defaultsDir, "config", "app.toml"),
		} {
			if _, err := os.Stat(p); err != nil {
				t.Fatalf("expected %s after retry recovery: %v", p, err)
			}
		}

		// Attempt 3 (normal restart): modifies genesis & node_key, wipes defaultsDir stale file;
		// homeDir MUST NOT be re-initialized while defaultsDir MUST be regenerated.
		if err := os.WriteFile(filepath.Join(homeDir, "config", "genesis.json"), []byte(`{"chain_id":"real-genesis"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(homeDir, "config", "node_key.json"), []byte(`{"priv_key":"keep-me"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(defaultsDir, "stale.txt"), []byte("stale"), 0o600); err != nil {
			t.Fatal(err)
		}
		if out, err := runScript(t, stub, homeDir, defaultsDir, false); err != nil {
			t.Fatalf("restart run failed: %v\n%s", err, out)
		}
		gotGenesis, err := os.ReadFile(filepath.Join(homeDir, "config", "genesis.json"))
		if err != nil || string(gotGenesis) != `{"chain_id":"real-genesis"}` {
			t.Fatalf("restart overwrote genesis.json: %q", gotGenesis)
		}
		gotKey, err := os.ReadFile(filepath.Join(homeDir, "config", "node_key.json"))
		if err != nil || string(gotKey) != `{"priv_key":"keep-me"}` {
			t.Fatalf("restart overwrote node_key.json: %q", gotKey)
		}
		if _, err := os.Stat(filepath.Join(defaultsDir, "stale.txt")); !os.IsNotExist(err) {
			t.Fatalf("stale scratch file was not wiped from defaultsDir")
		}
		if _, err := os.Stat(filepath.Join(defaultsDir, "config", "config.toml")); err != nil {
			t.Fatalf("defaultsDir config.toml missing on restart: %v", err)
		}
	})

	t.Run("interruption_with_partial_genesis_fragment_recovers_and_preserves_keys", func(t *testing.T) {
		tmp := t.TempDir()
		homeDir := filepath.Join(tmp, "partial-home")
		defaultsDir := filepath.Join(tmp, "defaults")
		if err := os.MkdirAll(filepath.Join(homeDir, "data"), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(homeDir, "config"), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(defaultsDir, 0o750); err != nil {
			t.Fatal(err)
		}

		// Simulate a first boot interrupted partway through writing genesis.json after creating both keys.
		const origNodeKey = `{"priv_key":"preserved-node-key-bytes"}`
		const origValKey = `{"priv_key":"preserved-val-key-bytes"}`
		if err := os.WriteFile(filepath.Join(homeDir, ".chain-init-in-progress"), nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(homeDir, "config", "node_key.json"), []byte(origNodeKey), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(homeDir, "config", "priv_validator_key.json"), []byte(origValKey), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(homeDir, "config", "genesis.json"), []byte(`{"chain_id":"cosmoshub-4","app_state":{"bank":`), 0o600); err != nil {
			t.Fatal(err)
		}

		// Write a Gaia-like stub that rejects a preexisting malformed genesis.json even with --overwrite
		// and preserves preexisting node_key.json / priv_validator_key.json when present.
		stub := filepath.Join(tmp, "strict-chaind")
		stubScript := `#!/bin/sh
set -e
home=""
while [ $# -gt 0 ]; do
  if [ "$1" = "--home" ]; then
    home="$2"
    shift 2
  else
    shift
  fi
done
if [ -e "$home/config/genesis.json" ]; then
  if ! grep -q '}$' "$home/config/genesis.json"; then
    echo "unexpected end of JSON input" >&2
    exit 1
  fi
fi
mkdir -p "$home/data" "$home/config"
printf '{"chain_id":"cosmoshub-4"}\n' > "$home/config/genesis.json"
[ -s "$home/config/node_key.json" ] || printf '{"priv_key":"generated"}\n' > "$home/config/node_key.json"
[ -s "$home/config/priv_validator_key.json" ] || printf '{"priv_key":"generated-val"}\n' > "$home/config/priv_validator_key.json"
printf 'moniker = "fresh-default"\n' > "$home/config/config.toml"
printf 'minimum-gas-prices = "0uatom"\n' > "$home/config/app.toml"
`
		if err := os.WriteFile(stub, []byte(stubScript), 0o700); err != nil {
			t.Fatal(err)
		}

		if out, err := runScript(t, stub, homeDir, defaultsDir, true); err != nil {
			t.Fatalf("interrupted partial-genesis retry failed: %v\n%s", err, out)
		}

		if _, err := os.Stat(filepath.Join(homeDir, ".chain-init-complete")); err != nil {
			t.Fatalf("expected .chain-init-complete after recovery: %v", err)
		}
		if _, err := os.Stat(filepath.Join(homeDir, ".chain-init-in-progress")); !os.IsNotExist(err) {
			t.Fatalf("expected .chain-init-in-progress to be removed after recovery")
		}
		if _, err := os.Stat(filepath.Join(homeDir, "config", "genesis.json.interrupted")); !os.IsNotExist(err) {
			t.Fatalf("expected genesis.json.interrupted to be cleaned up after recovery")
		}
		if got, err := os.ReadFile(filepath.Join(homeDir, "config", "node_key.json")); err != nil || string(got) != origNodeKey {
			t.Fatalf("node_key.json was not preserved byte-for-byte: got %q err=%v", got, err)
		}
		if got, err := os.ReadFile(filepath.Join(homeDir, "config", "priv_validator_key.json")); err != nil || string(got) != origValKey {
			t.Fatalf("priv_validator_key.json was not preserved byte-for-byte: got %q err=%v", got, err)
		}
		if got, err := os.ReadFile(filepath.Join(homeDir, "config", "genesis.json")); err != nil || !strings.Contains(string(got), `"chain_id":"cosmoshub-4"`) {
			t.Fatalf("unexpected recovered genesis.json: got %q err=%v", got, err)
		}
		if _, err := os.Stat(filepath.Join(defaultsDir, "config", "config.toml")); err != nil {
			t.Fatalf("defaultsDir config.toml missing after partial-genesis recovery: %v", err)
		}
	})

	t.Run("populated_legacy_home_without_marker_is_preserved", func(t *testing.T) {
		tmp := t.TempDir()
		homeDir := filepath.Join(tmp, "legacy-home")
		defaultsDir := filepath.Join(tmp, "defaults")
		if err := os.MkdirAll(filepath.Join(homeDir, "data"), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(homeDir, "config"), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(defaultsDir, 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(homeDir, "config", "genesis.json"), []byte(`{"chain_id":"legacy-genesis"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(homeDir, "config", "node_key.json"), []byte(`{"priv_key":"legacy-node-key"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(homeDir, "config", "priv_validator_key.json"), []byte(`{"priv_key":"legacy-val-key"}`), 0o600); err != nil {
			t.Fatal(err)
		}

		callLog := filepath.Join(tmp, "calls.log")
		stub := makeStubBinary(t, tmp, callLog, filepath.Join(tmp, "no-fail"))

		if out, err := runScript(t, stub, homeDir, defaultsDir, false); err != nil {
			t.Fatalf("legacy populated home run failed: %v\n%s", err, out)
		}

		// Marker should now exist, existing files must be preserved, and stub init must only have run on defaultsDir.
		if _, err := os.Stat(filepath.Join(homeDir, ".chain-init-complete")); err != nil {
			t.Fatalf("expected init marker to be recorded for populated legacy home: %v", err)
		}
		gotGenesis, err := os.ReadFile(filepath.Join(homeDir, "config", "genesis.json"))
		if err != nil || string(gotGenesis) != `{"chain_id":"legacy-genesis"}` {
			t.Fatalf("legacy genesis.json was overwritten: %q", gotGenesis)
		}
		calls, err := os.ReadFile(callLog)
		if err != nil {
			t.Fatal(err)
		}
		if strings.TrimSpace(string(calls)) != defaultsDir {
			t.Fatalf("expected stub init to run ONLY on defaultsDir %q, got calls:\n%s", defaultsDir, calls)
		}
	})

	for _, withMarker := range []bool{true, false} {
		label := "legacy_db_home"
		if withMarker {
			label = "marked_db_home"
		}
		t.Run(label+"_missing_key_and_truncated_genesis_never_reinit_pvc", func(t *testing.T) {
			seedExistingDBHome := func(t *testing.T) (string, string, string, string) {
				t.Helper()
				tmp := t.TempDir()
				homeDir := filepath.Join(tmp, "home")
				defaultsDir := filepath.Join(tmp, "defaults")
				if err := os.MkdirAll(filepath.Join(homeDir, "data", "application.db"), 0o750); err != nil {
					t.Fatal(err)
				}
				if err := os.MkdirAll(filepath.Join(homeDir, "config"), 0o750); err != nil {
					t.Fatal(err)
				}
				if err := os.MkdirAll(defaultsDir, 0o750); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(homeDir, "data", "application.db", "CURRENT"), []byte("MANIFEST-000001\n"), 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(homeDir, "config", "genesis.json"), []byte(`{"chain_id":"custom-genesis"}`), 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(homeDir, "config", "node_key.json"), []byte(`{"priv_key":"custom-node-key"}`), 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(homeDir, "config", "priv_validator_key.json"), []byte(`{"priv_key":"custom-val-key"}`), 0o600); err != nil {
					t.Fatal(err)
				}
				if withMarker {
					if err := os.WriteFile(filepath.Join(homeDir, ".chain-init-complete"), nil, 0o600); err != nil {
						t.Fatal(err)
					}
				}
				callLog := filepath.Join(tmp, "calls.log")
				stub := makeStubBinary(t, tmp, callLog, filepath.Join(tmp, "no-fail"))
				return homeDir, defaultsDir, callLog, stub
			}

			// 1. Missing node_key.json -> MUST fail with recovery message, NEVER invoke persistent init, and preserve genesis + keys + DB.
			homeDir, defaultsDir, callLog, stub := seedExistingDBHome(t)
			if err := os.Remove(filepath.Join(homeDir, "config", "node_key.json")); err != nil {
				t.Fatal(err)
			}
			out, err := runScript(t, stub, homeDir, defaultsDir, false)
			if err == nil {
				t.Fatalf("expected failure when node_key.json is missing on existing home")
			}
			if !strings.Contains(string(out), "missing config/node_key.json") {
				t.Fatalf("expected recovery message for missing node_key.json, got:\n%s", out)
			}
			if _, statErr := os.Stat(callLog); !os.IsNotExist(statErr) {
				calls, _ := os.ReadFile(callLog)
				t.Fatalf("stub init must not be called when existing home is missing a key, got calls:\n%s", calls)
			}
			if got, _ := os.ReadFile(filepath.Join(homeDir, "config", "genesis.json")); string(got) != `{"chain_id":"custom-genesis"}` {
				t.Fatalf("custom genesis.json was overwritten: %q", got)
			}
			if got, _ := os.ReadFile(filepath.Join(homeDir, "config", "priv_validator_key.json")); string(got) != `{"priv_key":"custom-val-key"}` {
				t.Fatalf("priv_validator_key.json was modified: %q", got)
			}
			if got, _ := os.ReadFile(filepath.Join(homeDir, "data", "application.db", "CURRENT")); string(got) != "MANIFEST-000001\n" {
				t.Fatalf("application.db state was modified: %q", got)
			}

			// 2. Truncated genesis.json WITHOUT genesisURL -> MUST fail with recovery message and never run persistent init.
			homeDir, defaultsDir, callLog, stub = seedExistingDBHome(t)
			if err := os.Truncate(filepath.Join(homeDir, "config", "genesis.json"), 0); err != nil {
				t.Fatal(err)
			}
			out, err = runScript(t, stub, homeDir, defaultsDir, false)
			if err == nil {
				t.Fatalf("expected failure when genesis.json is truncated and no genesisURL is configured")
			}
			if !strings.Contains(string(out), "no bootstrap.genesisURL is configured") {
				t.Fatalf("expected recovery message for truncated genesis without URL, got:\n%s", out)
			}
			if _, statErr := os.Stat(callLog); !os.IsNotExist(statErr) {
				calls, _ := os.ReadFile(callLog)
				t.Fatalf("stub init must not run on truncated genesis without URL, got calls:\n%s", calls)
			}

			// 3. Truncated genesis.json WITH genesisURL -> MUST NOT run persistent init, preserves keys & DB,
			// generates fresh defaultsDir, and exits 0 so bootstrap can repair genesis.json cleanly.
			homeDir, defaultsDir, callLog, stub = seedExistingDBHome(t)
			if err := os.Truncate(filepath.Join(homeDir, "config", "genesis.json"), 0); err != nil {
				t.Fatal(err)
			}
			out, err = runScript(t, stub, homeDir, defaultsDir, true)
			if err != nil {
				t.Fatalf("expected chain-init to defer genesis repair to bootstrap when genesisURL is set: %v\n%s", err, out)
			}
			calls, err := os.ReadFile(callLog)
			if err != nil {
				t.Fatal(err)
			}
			if strings.TrimSpace(string(calls)) != defaultsDir {
				t.Fatalf("expected stub init ONLY on defaultsDir %q, got calls:\n%s", defaultsDir, calls)
			}
			if got, _ := os.ReadFile(filepath.Join(homeDir, "config", "node_key.json")); string(got) != `{"priv_key":"custom-node-key"}` {
				t.Fatalf("node_key.json was modified: %q", got)
			}
			if got, _ := os.ReadFile(filepath.Join(homeDir, "config", "priv_validator_key.json")); string(got) != `{"priv_key":"custom-val-key"}` {
				t.Fatalf("priv_validator_key.json was modified: %q", got)
			}
			if got, _ := os.ReadFile(filepath.Join(homeDir, "data", "application.db", "CURRENT")); string(got) != "MANIFEST-000001\n" {
				t.Fatalf("application.db state was modified: %q", got)
			}
			if _, err := os.Stat(filepath.Join(defaultsDir, "config", "config.toml")); err != nil {
				t.Fatalf("defaultsDir config.toml missing when deferring genesis repair: %v", err)
			}
		})
	}
}

func TestGeneratedCRD_CELValidationRulesAreASCIIAndWellFormed(t *testing.T) {
	crdBytes, err := os.ReadFile(filepath.Join("..", "..", "config", "crd", "bases", "cosmos.deferlabs.dev_cosmosnodes.yaml"))
	if err != nil {
		t.Fatalf("read generated CRD: %v", err)
	}
	var doc map[string]any
	if err := yaml.Unmarshal(crdBytes, &doc); err != nil {
		t.Fatalf("unmarshal generated CRD YAML: %v", err)
	}

	var rules []string
	var walk func(v any)
	walk = func(v any) {
		switch node := v.(type) {
		case map[string]any:
			if vals, ok := node["x-kubernetes-validations"].([]any); ok {
				for _, item := range vals {
					if m, ok := item.(map[string]any); ok {
						if rule, ok := m["rule"].(string); ok {
							rules = append(rules, rule)
						}
					}
				}
			}
			for _, child := range node {
				walk(child)
			}
		case []any:
			for _, child := range node {
				walk(child)
			}
		}
	}
	walk(doc)

	if len(rules) < 6 {
		t.Fatalf("expected at least 6 CEL rules in generated CRD, got %d: %q", len(rules), rules)
	}
	var foundBootstrapRule bool
	for _, rule := range rules {
		for _, r := range rule {
			if r > unicode.MaxASCII {
				t.Fatalf("CEL rule contains non-ASCII character %q (%U): %s", r, r, rule)
			}
		}
		if strings.Contains(rule, "genesisSHA256") && strings.Contains(rule, "size(self.genesisURL) > 0") {
			foundBootstrapRule = true
		}
	}
	if !foundBootstrapRule {
		t.Fatalf("expected size()-based bootstrap CEL rule in generated CRD, got rules: %q", rules)
	}
}

func TestCosmosNodeReconciler_HealthcheckSidecarSpecAndDriftTracking(t *testing.T) {
	ctx := t.Context()
	node := sampleCosmosNode(1)
	node.Spec.Health = &cosmosv1alpha1.HealthSpec{RequireSynced: new(false)}
	c, scheme := newFakeClient(t, node)
	reconciler := &CosmosNodeReconciler{
		Client:      c,
		Scheme:      scheme,
		HelperImage: "registry.internal/node-agent:v0.2.0",
	}
	req := ctrl.Request{Namespace: "default", Name: "cosmos-hub"}

	// 1. Initial reconcile attaches healthcheck sidecar with --require-synced=false and RO chain-data mount.
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}

	var pod corev1.Pod
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0"}, &pod); err != nil {
		t.Fatal(err)
	}
	if len(pod.Spec.Containers) != 2 {
		t.Fatalf("expected 2 containers, got %d", len(pod.Spec.Containers))
	}
	hc := pod.Spec.Containers[1]
	if hc.Name != containerHealthcheck || hc.Image != "registry.internal/node-agent:v0.2.0" {
		t.Fatalf("unexpected healthcheck container: name=%q image=%q", hc.Name, hc.Image)
	}
	if hc.SecurityContext == nil || hc.SecurityContext.ReadOnlyRootFilesystem == nil || !*hc.SecurityContext.ReadOnlyRootFilesystem {
		t.Fatalf("expected ReadOnlyRootFilesystem=true on healthcheck sidecar: %+v", hc.SecurityContext)
	}
	wantArgs := []string{
		"healthcheck",
		"--listen", ":1251",
		"--rpc-url", "http://127.0.0.1:26657",
		"--home", "/chain",
		"--chain-id", "cosmoshub-4",
		"--require-synced=false",
	}
	if len(hc.Args) != len(wantArgs) {
		t.Fatalf("healthcheck args mismatch:\ngot:  %q\nwant: %q", hc.Args, wantArgs)
	}
	for i := range wantArgs {
		if hc.Args[i] != wantArgs[i] {
			t.Fatalf("healthcheck arg[%d] = %q, want %q", i, hc.Args[i], wantArgs[i])
		}
	}

	// Mark Pod Ready and populate Kubernetes API-server defaults on ports & probes -> MUST stay HealthcheckUpToDate!
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	if err := c.Status().Update(ctx, &pod); err != nil {
		t.Fatal(err)
	}
	pod.Spec.Containers[1].Ports[0].Protocol = corev1.ProtocolTCP
	pod.Spec.Containers[1].ReadinessProbe.HTTPGet.Scheme = corev1.URISchemeHTTP
	pod.Spec.Containers[1].ReadinessProbe.SuccessThreshold = 1
	pod.Spec.Containers[1].LivenessProbe.HTTPGet.Scheme = corev1.URISchemeHTTP
	pod.Spec.Containers[1].LivenessProbe.SuccessThreshold = 1
	if err := c.Update(ctx, &pod); err != nil {
		t.Fatal(err)
	}
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile with defaulted Pod: %v", err)
	}
	var current cosmosv1alpha1.CosmosNode
	if err := c.Get(ctx, req.NamespacedName, &current); err != nil {
		t.Fatal(err)
	}
	hcCond := meta.FindStatusCondition(current.Status.Conditions, cosmosv1alpha1.ConditionHealthcheckCurrent)
	if hcCond == nil || hcCond.Status != metav1.ConditionTrue || hcCond.Reason != cosmosv1alpha1.ReasonHealthcheckUpToDate {
		t.Fatalf("expected HealthcheckCurrent=True on K8s-defaulted Pod, got %+v", hcCond)
	}

	// Single-field mutations on the sidecar container MUST each report HealthcheckPendingRollout.
	mutations := []struct {
		name   string
		mutate func(hc *corev1.Container)
	}{
		{
			name:   "named_port_mismatch_1252",
			mutate: func(hc *corev1.Container) { hc.Ports[0].ContainerPort = 1252 },
		},
		{
			name:   "missing_liveness_probe",
			mutate: func(hc *corev1.Container) { hc.LivenessProbe = nil },
		},
		{
			name:   "wrong_command",
			mutate: func(hc *corev1.Container) { hc.Command = []string{"other-bin"} },
		},
		{
			name:   "changed_listen_endpoint",
			mutate: func(hc *corev1.Container) { hc.Args[2] = ":1252" },
		},
		{
			name:   "changed_rpc_url_endpoint",
			mutate: func(hc *corev1.Container) { hc.Args[4] = "http://127.0.0.1:28657" },
		},
		{
			name:   "conflicting_trailing_require_synced_flag",
			mutate: func(hc *corev1.Container) { hc.Args = append(hc.Args, "--require-synced=true") },
		},
		{
			name:   "writable_chain_data_mount",
			mutate: func(hc *corev1.Container) { hc.VolumeMounts[0].ReadOnly = false },
		},
		{
			name:   "missing_security_context",
			mutate: func(hc *corev1.Container) { hc.SecurityContext = nil },
		},
	}

	for _, tc := range mutations {
		t.Run("detects_"+tc.name, func(t *testing.T) {
			mutatedPod := pod.DeepCopy()
			tc.mutate(&mutatedPod.Spec.Containers[1])
			mc, ms := newFakeClient(t, current.DeepCopy(), mutatedPod)
			mr := &CosmosNodeReconciler{
				Client:      mc,
				Scheme:      ms,
				HelperImage: reconciler.HelperImage,
			}
			if _, err := mr.Reconcile(ctx, req); err != nil {
				t.Fatalf("reconcile mutated pod (%s): %v", tc.name, err)
			}
			var gotNode cosmosv1alpha1.CosmosNode
			if err := mc.Get(ctx, req.NamespacedName, &gotNode); err != nil {
				t.Fatal(err)
			}
			cond := meta.FindStatusCondition(gotNode.Status.Conditions, cosmosv1alpha1.ConditionHealthcheckCurrent)
			if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != cosmosv1alpha1.ReasonHealthcheckPendingRollout {
				t.Fatalf("%s: expected HealthcheckCurrent=False (HealthcheckPendingRollout), got %+v", tc.name, cond)
			}
		})
	}

	// Toggle spec.health.requireSynced -> true on live node -> HealthcheckPendingRollout until recreated.
	current.Spec.Health = &cosmosv1alpha1.HealthSpec{RequireSynced: new(true)}
	current.Generation = 2
	if err := c.Update(ctx, &current); err != nil {
		t.Fatal(err)
	}

	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile after health edit: %v", err)
	}
	if err := c.Get(ctx, req.NamespacedName, &current); err != nil {
		t.Fatal(err)
	}
	hcCond = meta.FindStatusCondition(current.Status.Conditions, cosmosv1alpha1.ConditionHealthcheckCurrent)
	if hcCond == nil || hcCond.Status != metav1.ConditionFalse || hcCond.Reason != cosmosv1alpha1.ReasonHealthcheckPendingRollout {
		t.Fatalf("expected HealthcheckCurrent=False (HealthcheckPendingRollout), got %+v", hcCond)
	}

	// Recreate Pod -> HealthcheckCurrent returns to True (HealthcheckUpToDate).
	if err := c.Delete(ctx, &pod); err != nil {
		t.Fatal(err)
	}
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("recreate reconcile: %v", err)
	}
	if err := c.Get(ctx, req.NamespacedName, &current); err != nil {
		t.Fatal(err)
	}
	hcCond = meta.FindStatusCondition(current.Status.Conditions, cosmosv1alpha1.ConditionHealthcheckCurrent)
	if hcCond == nil || hcCond.Status != metav1.ConditionTrue || hcCond.Reason != cosmosv1alpha1.ReasonHealthcheckUpToDate {
		t.Fatalf("expected HealthcheckCurrent=True after Pod recreation, got %+v", hcCond)
	}

	// Edit fsOwnership UID/GID (1025 -> 2050) -> HealthcheckPendingRollout until Pod is recreated with 2050:2050.
	current.Spec.Storage.FSOwnership.RunAsUser = new(int64(2050))
	current.Spec.Storage.FSOwnership.RunAsGroup = new(int64(2050))
	current.Generation = 3
	if err := c.Update(ctx, &current); err != nil {
		t.Fatal(err)
	}
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile after fsOwnership edit: %v", err)
	}
	if err := c.Get(ctx, req.NamespacedName, &current); err != nil {
		t.Fatal(err)
	}
	hcCond = meta.FindStatusCondition(current.Status.Conditions, cosmosv1alpha1.ConditionHealthcheckCurrent)
	if hcCond == nil || hcCond.Status != metav1.ConditionFalse || hcCond.Reason != cosmosv1alpha1.ReasonHealthcheckPendingRollout {
		t.Fatalf("expected HealthcheckCurrent=False (HealthcheckPendingRollout) after UID/GID edit, got %+v", hcCond)
	}

	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0"}, &pod); err != nil {
		t.Fatal(err)
	}
	if err := c.Delete(ctx, &pod); err != nil {
		t.Fatal(err)
	}
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("recreate reconcile with updated UID/GID: %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0"}, &pod); err != nil {
		t.Fatal(err)
	}
	recreatedSC := pod.Spec.Containers[1].SecurityContext
	if recreatedSC == nil || recreatedSC.RunAsUser == nil || *recreatedSC.RunAsUser != 2050 ||
		recreatedSC.RunAsGroup == nil || *recreatedSC.RunAsGroup != 2050 {
		t.Fatalf("expected recreated sidecar UID/GID 2050:2050, got %+v", recreatedSC)
	}
	if err := c.Get(ctx, req.NamespacedName, &current); err != nil {
		t.Fatal(err)
	}
	hcCond = meta.FindStatusCondition(current.Status.Conditions, cosmosv1alpha1.ConditionHealthcheckCurrent)
	if hcCond == nil || hcCond.Status != metav1.ConditionTrue || hcCond.Reason != cosmosv1alpha1.ReasonHealthcheckUpToDate {
		t.Fatalf("expected HealthcheckCurrent=True after UID/GID recreation, got %+v", hcCond)
	}
}

func TestCosmosNodeReconciler_CustomRPCListenerPropagationAndRejection(t *testing.T) {
	t.Run("custom_rpc_port_propagates_to_node_port_and_sidecar", func(t *testing.T) {
		ctx := t.Context()
		node := sampleCosmosNode(1)
		node.Spec.Chain.ConfigTOMLOverrides = "[rpc]\nladdr = \"tcp://0.0.0.0:28657\"\n"
		c, scheme := newFakeClient(t, node)
		reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
		req := ctrl.Request{Namespace: "default", Name: "cosmos-hub"}

		if _, err := reconciler.Reconcile(ctx, req); err != nil {
			t.Fatalf("reconcile custom RPC port: %v", err)
		}

		var pod corev1.Pod
		if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0"}, &pod); err != nil {
			t.Fatal(err)
		}
		if pod.Spec.Containers[0].Ports[1].Name != "rpc" || pod.Spec.Containers[0].Ports[1].ContainerPort != 28657 {
			t.Fatalf("expected node rpc port 28657, got %+v", pod.Spec.Containers[0].Ports)
		}
		if !hasFlagValue(pod.Spec.Containers[1].Args, "--rpc-url", "http://127.0.0.1:28657") {
			t.Fatalf("expected sidecar --rpc-url http://127.0.0.1:28657, got %q", pod.Spec.Containers[1].Args)
		}
	})

	t.Run("non_conflicting_rpc_override_keeps_default_26657", func(t *testing.T) {
		ctx := t.Context()
		node := sampleCosmosNode(1)
		node.Spec.Chain.ConfigTOMLOverrides = "[rpc]\nmax_open_connections = 900\n"
		c, scheme := newFakeClient(t, node)
		reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
		req := ctrl.Request{Namespace: "default", Name: "cosmos-hub"}

		if _, err := reconciler.Reconcile(ctx, req); err != nil {
			t.Fatalf("reconcile non-conflicting RPC override: %v", err)
		}

		var pod corev1.Pod
		if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0"}, &pod); err != nil {
			t.Fatal(err)
		}
		if pod.Spec.Containers[0].Ports[1].ContainerPort != 26657 {
			t.Fatalf("expected default node rpc port 26657, got %+v", pod.Spec.Containers[0].Ports)
		}
		if !hasFlagValue(pod.Spec.Containers[1].Args, "--rpc-url", "http://127.0.0.1:26657") {
			t.Fatalf("expected default sidecar --rpc-url http://127.0.0.1:26657, got %q", pod.Spec.Containers[1].Args)
		}
	})

	t.Run("disabled_rpc_listener_fails_before_creating_resources", func(t *testing.T) {
		ctx := t.Context()
		node := sampleCosmosNode(1)
		node.Spec.Chain.ConfigTOMLOverrides = "[rpc]\nladdr = \"\"\n"
		c, scheme := newFakeClient(t, node)
		reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
		req := ctrl.Request{Namespace: "default", Name: "cosmos-hub"}

		_, err := reconciler.Reconcile(ctx, req)
		if !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for disabled rpc.laddr, got %v", err)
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
			t.Fatalf("expected 0 child resources on disabled rpc.laddr, got cms=%d pods=%d", len(cms.Items), len(pods.Items))
		}
	})

	for _, laddr := range []string{"tcp://0.0.0.0:1251", "tcp://127.0.0.1:1251", "tcp://[::1]:1251"} {
		t.Run("sidecar_port_conflict_"+laddr, func(t *testing.T) {
			ctx := t.Context()
			node := sampleCosmosNode(1)
			node.Spec.Chain.ConfigTOMLOverrides = "[rpc]\nladdr = \"" + laddr + "\"\n"
			c, scheme := newFakeClient(t, node)
			reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
			req := ctrl.Request{Namespace: "default", Name: "cosmos-hub"}

			_, err := reconciler.Reconcile(ctx, req)
			if !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("laddr=%q: expected ErrInvalidConfig, got %v", laddr, err)
			}
			if !strings.Contains(err.Error(), "1251") {
				t.Fatalf("laddr=%q: expected conflicting port 1251 in error message, got %q", laddr, err.Error())
			}

			var cms corev1.ConfigMapList
			if err := c.List(ctx, &cms); err != nil {
				t.Fatal(err)
			}
			var pvcs corev1.PersistentVolumeClaimList
			if err := c.List(ctx, &pvcs); err != nil {
				t.Fatal(err)
			}
			var pods corev1.PodList
			if err := c.List(ctx, &pods); err != nil {
				t.Fatal(err)
			}
			if len(cms.Items) != 0 || len(pvcs.Items) != 0 || len(pods.Items) != 0 {
				t.Fatalf("laddr=%q: expected 0 child resources on port conflict, got cms=%d pvcs=%d pods=%d",
					laddr, len(cms.Items), len(pvcs.Items), len(pods.Items))
			}

			var updated cosmosv1alpha1.CosmosNode
			if err := c.Get(ctx, req.NamespacedName, &updated); err != nil {
				t.Fatal(err)
			}
			if updated.Status.Phase != cosmosv1alpha1.PhaseError {
				t.Fatalf("laddr=%q: expected Phase=Error, got %q", laddr, updated.Status.Phase)
			}
		})
	}
}

func TestCosmosNodeReconciler_InvalidTOMLFailsCleanly(t *testing.T) {
	ctx := t.Context()
	node := sampleCosmosNode(1)
	node.Spec.Chain.ConfigTOMLOverrides = "not = [valid toml"
	c, scheme := newFakeClient(t, node)
	reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
	req := ctrl.Request{Namespace: "default", Name: "cosmos-hub"}

	_, err := reconciler.Reconcile(ctx, req)
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig, got %v", err)
	}
	if !errors.Is(err, reconcile.TerminalError(nil)) {
		t.Fatalf("expected user-fixable ErrInvalidConfig to be wrapped with reconcile.TerminalError, got %v", err)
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
