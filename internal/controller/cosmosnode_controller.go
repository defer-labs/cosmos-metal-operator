package controller

import (
	"context"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	cosmosv1alpha1 "github.com/defer-labs/cosmos-metal-operator/api/v1alpha1"
)

const conditionTypeReady = "Ready"

var (
	// ErrOwnershipConflict indicates an existing PVC or Pod with the target ordinal name
	// is not controlled by the current CosmosNode UID.
	ErrOwnershipConflict = errors.New("resource ownership conflict")

	// ErrUnsupportedReplicas indicates spec.replicas exceeds the Phase 1 single-node limit.
	ErrUnsupportedReplicas = errors.New("unsupported replica count")
)

// CosmosNodeReconciler reconciles a CosmosNode object.
type CosmosNodeReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=cosmos.deferlabs.dev,resources=cosmosnodes,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=cosmos.deferlabs.dev,resources=cosmosnodes/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=cosmos.deferlabs.dev,resources=cosmosnodes/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=pods;persistentvolumeclaims;configmaps;secrets;services,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

func (r *CosmosNodeReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	var node cosmosv1alpha1.CosmosNode
	if err := r.Get(ctx, req.NamespacedName, &node); err != nil {
		// If the CosmosNode was deleted, K8s garbage collection cleans up owned objects.
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// Never create or reconcile children while the parent is terminating (e.g. held by a finalizer).
	if !node.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	if node.Spec.Replicas > 1 {
		msg := fmt.Sprintf("spec.replicas=%d is not supported in Phase 1 (maximum 1)", node.Spec.Replicas)
		if statusErr := r.updateStatus(ctx, &node, cosmosv1alpha1.PhaseError, metav1.ConditionFalse, "UnsupportedReplicas", msg); statusErr != nil {
			return ctrl.Result{}, statusErr
		}
		return ctrl.Result{}, fmt.Errorf("%w: %s", ErrUnsupportedReplicas, msg)
	}

	instanceName := fmt.Sprintf("%s-0", node.Name)

	// Scale-to-zero: gracefully delete the owned Pod while retaining the local NVMe PVC.
	if node.Spec.Replicas == 0 {
		phase, err := r.scaleDownPod(ctx, &node, instanceName)
		if err != nil {
			if errors.Is(err, ErrOwnershipConflict) {
				_ = r.updateStatus(ctx, &node, cosmosv1alpha1.PhaseError, metav1.ConditionFalse, "OwnershipConflict", err.Error())
			}
			return ctrl.Result{}, err
		}
		reason, msg := "ScaledToZero", "Replicas set to 0; Pod stopped and PVC retained"
		if phase == cosmosv1alpha1.PhaseProgressing {
			reason, msg = "ScalingDown", "Gracefully terminating Pod"
		}
		return ctrl.Result{}, r.updateStatus(ctx, &node, phase, metav1.ConditionFalse, reason, msg)
	}

	// 1. Ensure the local-nvme PVC exists and is owned by this CosmosNode.
	// Note: With WaitForFirstConsumer, the PVC remains Pending until the Pod is scheduled.
	if err := r.ensurePVC(ctx, &node, instanceName); err != nil {
		if errors.Is(err, ErrOwnershipConflict) {
			_ = r.updateStatus(ctx, &node, cosmosv1alpha1.PhaseError, metav1.ConditionFalse, "OwnershipConflict", err.Error())
		}
		return ctrl.Result{}, err
	}

	// 2. Ensure the node Pod exists alongside the PVC and is owned by this CosmosNode.
	pod, err := r.ensurePod(ctx, &node, instanceName)
	if err != nil {
		if errors.Is(err, ErrOwnershipConflict) {
			_ = r.updateStatus(ctx, &node, cosmosv1alpha1.PhaseError, metav1.ConditionFalse, "OwnershipConflict", err.Error())
		}
		return ctrl.Result{}, err
	}

	// 3. Reflect observed Pod readiness back into CosmosNode.Status.
	phase := cosmosv1alpha1.PhaseProgressing
	condStatus := metav1.ConditionFalse
	reason := "PodNotReady"
	msg := fmt.Sprintf("Waiting for Pod %s to become Ready", instanceName)
	if !pod.DeletionTimestamp.IsZero() {
		reason = "PodTerminating"
		msg = fmt.Sprintf("Pod %s is terminating", instanceName)
	} else if isPodReady(pod) {
		phase = cosmosv1alpha1.PhaseReady
		condStatus = metav1.ConditionTrue
		reason = "PodReady"
		msg = fmt.Sprintf("Pod %s is Ready", instanceName)
	}
	if err := r.updateStatus(ctx, &node, phase, condStatus, reason, msg); err != nil {
		return ctrl.Result{}, err
	}

	logger.Info("Reconciled CosmosNode", "instance", instanceName, "phase", phase)
	return ctrl.Result{}, nil
}

func (r *CosmosNodeReconciler) scaleDownPod(ctx context.Context, node *cosmosv1alpha1.CosmosNode, name string) (cosmosv1alpha1.NodePhase, error) {
	var existing corev1.Pod
	err := r.Get(ctx, types.NamespacedName{Namespace: node.Namespace, Name: name}, &existing)
	if apierrors.IsNotFound(err) {
		return cosmosv1alpha1.PhasePending, nil
	}
	if err != nil {
		return cosmosv1alpha1.PhaseError, err
	}
	if !metav1.IsControlledBy(&existing, node) {
		return cosmosv1alpha1.PhaseError, fmt.Errorf("%w: Pod %s/%s is not controlled by CosmosNode %s (uid=%s)",
			ErrOwnershipConflict, node.Namespace, name, node.Name, node.UID)
	}
	if existing.DeletionTimestamp.IsZero() {
		// Graceful delete only with UID precondition so an unrelated replacement Pod
		// taking the same name between Get and Delete can never be deleted.
		if err := r.Delete(ctx, &existing, client.Preconditions{UID: &existing.UID}); err != nil && !apierrors.IsNotFound(err) {
			return cosmosv1alpha1.PhaseError, err
		}
	}
	return cosmosv1alpha1.PhaseProgressing, nil
}

func (r *CosmosNodeReconciler) ensurePVC(ctx context.Context, node *cosmosv1alpha1.CosmosNode, name string) error {
	var existing corev1.PersistentVolumeClaim
	err := r.Get(ctx, types.NamespacedName{Namespace: node.Namespace, Name: name}, &existing)
	if err == nil {
		if !metav1.IsControlledBy(&existing, node) {
			return fmt.Errorf("%w: PVC %s/%s is not controlled by CosmosNode %s (uid=%s)",
				ErrOwnershipConflict, node.Namespace, name, node.Name, node.UID)
		}
		return nil // Owned PVC already exists; local-nvme fields are immutable.
	}
	if !apierrors.IsNotFound(err) {
		return err
	}

	sc := node.Spec.Storage.StorageClassName
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: node.Namespace,
			Labels:    defaultLabels(node, name),
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &sc,
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: node.Spec.Storage.Size,
				},
			},
		},
	}
	if err := ctrl.SetControllerReference(node, pvc, r.Scheme); err != nil {
		return err
	}
	return r.Create(ctx, pvc)
}

func (r *CosmosNodeReconciler) ensurePod(ctx context.Context, node *cosmosv1alpha1.CosmosNode, name string) (*corev1.Pod, error) {
	var existing corev1.Pod
	err := r.Get(ctx, types.NamespacedName{Namespace: node.Namespace, Name: name}, &existing)
	if err == nil {
		if !metav1.IsControlledBy(&existing, node) {
			return nil, fmt.Errorf("%w: Pod %s/%s is not controlled by CosmosNode %s (uid=%s)",
				ErrOwnershipConflict, node.Namespace, name, node.Name, node.UID)
		}
		return &existing, nil
	}
	if !apierrors.IsNotFound(err) {
		return nil, err
	}

	home := node.Spec.Chain.Home
	if home == "" {
		home = "/chain"
	}
	uid := int64(1025)
	if node.Spec.Storage.FSOwnership.RunAsUser != nil {
		uid = *node.Spec.Storage.FSOwnership.RunAsUser
	}
	gid := int64(1025)
	if node.Spec.Storage.FSOwnership.RunAsGroup != nil {
		gid = *node.Spec.Storage.FSOwnership.RunAsGroup
	}
	runChown := true
	if node.Spec.Storage.FSOwnership.ChownInitContainer != nil {
		runChown = *node.Spec.Storage.FSOwnership.ChownInitContainer
	}

	var initContainers []corev1.Container
	if runChown {
		rootUID := int64(0)
		initContainers = append(initContainers, corev1.Container{
			Name:            "volume-perms",
			Image:           "busybox:1.36",
			Command:         []string{"sh", "-c", fmt.Sprintf("chown %d:%d %s", uid, gid, home)},
			SecurityContext: &corev1.SecurityContext{RunAsUser: &rootUID},
			VolumeMounts:    []corev1.VolumeMount{{Name: "chain-data", MountPath: home}},
		})
	}

	nonRoot := true
	gracePeriod := int64(60)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: node.Namespace,
			Labels:    defaultLabels(node, name),
		},
		Spec: corev1.PodSpec{
			NodeSelector:                  node.Spec.NodeSelector,
			TerminationGracePeriodSeconds: &gracePeriod,
			InitContainers:                initContainers,
			Containers: []corev1.Container{
				{
					Name:    "node",
					Image:   node.Spec.Chain.Image,
					Command: []string{node.Spec.Chain.Binary},
					Args:    []string{"start", "--home", home},
					SecurityContext: &corev1.SecurityContext{
						RunAsUser:    &uid,
						RunAsGroup:   &gid,
						RunAsNonRoot: &nonRoot,
					},
					Ports: []corev1.ContainerPort{
						{Name: "p2p", ContainerPort: 26656},
						{Name: "rpc", ContainerPort: 26657},
					},
					VolumeMounts: []corev1.VolumeMount{{Name: "chain-data", MountPath: home}},
				},
			},
			Volumes: []corev1.Volume{
				{
					Name: "chain-data",
					VolumeSource: corev1.VolumeSource{
						PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
							ClaimName: name,
						},
					},
				},
			},
		},
	}
	if err := ctrl.SetControllerReference(node, pod, r.Scheme); err != nil {
		return nil, err
	}
	if err := r.Create(ctx, pod); err != nil {
		return nil, err
	}
	return pod, nil
}

func (r *CosmosNodeReconciler) updateStatus(
	ctx context.Context,
	node *cosmosv1alpha1.CosmosNode,
	phase cosmosv1alpha1.NodePhase,
	readyStatus metav1.ConditionStatus,
	reason, message string,
) error {
	existingCond := meta.FindStatusCondition(node.Status.Conditions, conditionTypeReady)
	condUnchanged := existingCond != nil &&
		existingCond.Status == readyStatus &&
		existingCond.Reason == reason &&
		existingCond.Message == message &&
		existingCond.ObservedGeneration == node.Generation

	if node.Status.ObservedGeneration == node.Generation && node.Status.Phase == phase && condUnchanged {
		return nil
	}

	node.Status.ObservedGeneration = node.Generation
	node.Status.Phase = phase
	meta.SetStatusCondition(&node.Status.Conditions, metav1.Condition{
		Type:               conditionTypeReady,
		Status:             readyStatus,
		ObservedGeneration: node.Generation,
		Reason:             reason,
		Message:            message,
	})
	return r.Status().Update(ctx, node)
}

func isPodReady(pod *corev1.Pod) bool {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func defaultLabels(node *cosmosv1alpha1.CosmosNode, instance string) map[string]string {
	return map[string]string{
		"app.kubernetes.io/name":       node.Name,
		"app.kubernetes.io/instance":   instance,
		"app.kubernetes.io/managed-by": "cosmos-metal-operator",
	}
}

// SetupWithManager registers the controller and its watches with the Manager.
func (r *CosmosNodeReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&cosmosv1alpha1.CosmosNode{}).
		Owns(&corev1.PersistentVolumeClaim{}).
		Owns(&corev1.Pod{}).
		Complete(r)
}
