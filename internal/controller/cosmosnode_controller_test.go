package controller

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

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

func TestCosmosNodeReconciler_CreatesPVCAndPod(t *testing.T) {
	ctx := context.Background()
	scheme := newTestScheme(t)

	node := &cosmosv1alpha1.CosmosNode{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "cosmos-hub",
			Namespace:  "default",
			Generation: 1,
			UID:        types.UID("test-uid-1234"),
		},
		Spec: cosmosv1alpha1.CosmosNodeSpec{
			Replicas: 1,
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

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&cosmosv1alpha1.CosmosNode{}, &corev1.Pod{}).
		WithObjects(node).
		Build()

	reconciler := &CosmosNodeReconciler{Client: c, Scheme: scheme}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "cosmos-hub"}}

	// 1. First Reconcile: should create PVC-0, Pod-0, and set Phase=Progressing.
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
