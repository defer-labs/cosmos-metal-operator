package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	cosmosv1alpha1 "github.com/defer-labs/cosmos-metal-operator/api/v1alpha1"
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
		ObjectMeta: metav1.ObjectMeta{
			Name:       "cosmos-hub",
			Namespace:  "default",
			Generation: 1,
			UID:        types.UID("test-uid-1234"),
		},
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

func TestCosmosNodeReconciler_CreatesPVCAndPod(t *testing.T) {
	ctx := context.Background()
	node := sampleCosmosNode(1)
	c, scheme := newFakeClient(t, node)

	reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "cosmos-hub"}}

	// 1. First Reconcile: creates owned PVC-0 and Pod-0, sets Phase=Progressing.
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("first Reconcile: %v", err)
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

	// 2. Simulate kubelet marking Pod Ready, then Reconcile again -> Phase=Ready.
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
}

func TestCosmosNodeReconciler_TerminatingParentCreatesNothing(t *testing.T) {
	ctx := context.Background()
	now := metav1.NewTime(time.Now())
	node := sampleCosmosNode(1)
	node.Finalizers = []string{"cosmos.deferlabs.dev/test-hold"}
	node.DeletionTimestamp = &now

	c, scheme := newFakeClient(t, node)
	reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "cosmos-hub"}}

	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("Reconcile terminating parent: %v", err)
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
				ObjectMeta: metav1.ObjectMeta{
					Name:            "cosmos-hub-0",
					Namespace:       "default",
					OwnerReferences: tc.ownerRefs,
				},
			}

			c, scheme := newFakeClient(t, node, foreignPVC)
			reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
			req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "cosmos-hub"}}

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
				ObjectMeta: metav1.ObjectMeta{
					Name:            "cosmos-hub-0",
					Namespace:       "default",
					OwnerReferences: tc.ownerRefs,
				},
				Status: corev1.PodStatus{
					Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
				},
			}

			c, scheme := newFakeClient(t, node, foreignPod)
			reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
			req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "cosmos-hub"}}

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
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "cosmos-hub"}}

	// 1. Scale = 1: create PVC + Pod.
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
	// Reconcile again after Pod is gone -> Phase=Pending.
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
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "cosmos-hub"}}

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
		ObjectMeta: metav1.ObjectMeta{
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
		},
		Status: corev1.PodStatus{
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}

	c, scheme := newFakeClient(t, node, terminatingPod)
	reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "cosmos-hub"}}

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
		ObjectMeta: metav1.ObjectMeta{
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
		},
	}
	replacementForeignPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "cosmos-hub-0",
			Namespace: "default",
			UID:       types.UID("foreign-replacement-uid"),
		},
	}

	var sawUIDPrecondition types.UID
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
				if delOpts.Preconditions != nil && delOpts.Preconditions.UID != nil {
					sawUIDPrecondition = *delOpts.Preconditions.UID
				}
				// Simulate a race where the owned Pod disappeared and an unrelated Pod
				// took the same name before DELETE reached the API server.
				if err := cl.Delete(ctx, obj); err != nil {
					return err
				}
				if err := cl.Create(ctx, replacementForeignPod.DeepCopy()); err != nil {
					return err
				}
				// Enforce Kubernetes API server UID precondition check against the live object.
				if delOpts.Preconditions == nil || delOpts.Preconditions.UID == nil ||
					*delOpts.Preconditions.UID != replacementForeignPod.UID {
					return apierrors.NewConflict(corev1.Resource("pods"), obj.GetName(), errors.New("UID precondition failed"))
				}
				return cl.Delete(ctx, replacementForeignPod)
			},
		}).
		Build()

	reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "cosmos-hub"}}

	_, err := reconciler.Reconcile(ctx, req)
	if !apierrors.IsConflict(err) {
		t.Fatalf("expected Conflict from UID precondition mismatch, got %v", err)
	}
	if sawUIDPrecondition != ownedPod.UID {
		t.Fatalf("expected Delete UID precondition %q, got %q", ownedPod.UID, sawUIDPrecondition)
	}

	// Verify the foreign replacement Pod survived untouched.
	var live corev1.Pod
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0"}, &live); err != nil {
		t.Fatalf("foreign replacement Pod should still exist: %v", err)
	}
	if live.UID != replacementForeignPod.UID {
		t.Fatalf("expected live Pod UID %q, got %q", replacementForeignPod.UID, live.UID)
	}

	// Subsequent reconcile sees the foreign owner and reports ErrOwnershipConflict without deleting it.
	_, err = reconciler.Reconcile(ctx, req)
	if !errors.Is(err, ErrOwnershipConflict) {
		t.Fatalf("expected ErrOwnershipConflict on follow-up reconcile, got %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: "cosmos-hub-0"}, &live); err != nil {
		t.Fatalf("foreign replacement Pod must remain untouched after ownership conflict: %v", err)
	}
}
