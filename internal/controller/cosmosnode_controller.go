package controller

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	cosmosv1alpha1 "github.com/defer-labs/cosmos-metal-operator/api/v1alpha1"
	"github.com/defer-labs/cosmos-metal-operator/internal/config"
)

const (
	fieldOwner                 = "cosmos-metal-operator"
	conditionTypeReady         = "Ready"
	conditionTypeConfigCurrent = "ConfigCurrent"
	configHashAnnotation       = "cosmos.deferlabs.dev/config-hash"
	configOverlaysVol          = "config-overlays"
	configOverlaysMount        = "/etc/cosmos-overlays"
)

var (
	// ErrOwnershipConflict indicates an existing ConfigMap, PVC, or Pod with the target ordinal
	// name is not controlled by the current CosmosNode UID.
	ErrOwnershipConflict = errors.New("resource ownership conflict")

	// ErrResourceTerminating indicates an owned resource is currently terminating and
	// reconciliation must wait before modifying or recreating it.
	ErrResourceTerminating = errors.New("owned resource is terminating")

	// ErrUnsupportedReplicas indicates spec.replicas exceeds the Phase 1 single-node limit.
	ErrUnsupportedReplicas = errors.New("unsupported replica count")

	// ErrInvalidConfig indicates the user's chain configuration (home path or TOML overrides) is invalid.
	ErrInvalidConfig = errors.New("invalid chain configuration")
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
		if statusErr := r.updateStatus(ctx, &node, cosmosv1alpha1.PhaseError,
			readyCondition(node.Generation, metav1.ConditionFalse, "UnsupportedReplicas", msg), nil); statusErr != nil {
			return ctrl.Result{}, statusErr
		}
		return ctrl.Result{}, fmt.Errorf("%w: %s", ErrUnsupportedReplicas, msg)
	}

	instanceName := fmt.Sprintf("%s-0", node.Name)
	configMapName := fmt.Sprintf("%s-config", instanceName)

	// Scale-to-zero: gracefully delete the owned Pod while retaining the local NVMe PVC.
	if node.Spec.Replicas == 0 {
		phase, err := r.scaleDownPod(ctx, &node, instanceName)
		if err != nil {
			if errors.Is(err, ErrOwnershipConflict) {
				_ = r.updateStatus(ctx, &node, cosmosv1alpha1.PhaseError,
					readyCondition(node.Generation, metav1.ConditionFalse, "OwnershipConflict", err.Error()), nil)
			}
			return ctrl.Result{}, err
		}
		reason, msg := "ScaledToZero", "Replicas set to 0; Pod stopped and PVC retained"
		if phase == cosmosv1alpha1.PhaseProgressing {
			reason, msg = "ScalingDown", "Gracefully terminating Pod"
		}
		return ctrl.Result{}, r.updateStatus(ctx, &node, phase,
			readyCondition(node.Generation, metav1.ConditionFalse, reason, msg), nil)
	}

	// 1. Validate chain.home and render deterministic TOML overlays before touching any resources.
	chainHome, err := resolveChainHome(node.Spec.Chain.Home)
	if err != nil {
		_ = r.updateStatus(ctx, &node, cosmosv1alpha1.PhaseError,
			readyCondition(node.Generation, metav1.ConditionFalse, "InvalidConfig", err.Error()), nil)
		return ctrl.Result{}, err
	}

	overlays, err := config.RenderOverlays(node.Spec.Chain)
	if err != nil {
		wrapped := fmt.Errorf("%w: %w", ErrInvalidConfig, err)
		_ = r.updateStatus(ctx, &node, cosmosv1alpha1.PhaseError,
			readyCondition(node.Generation, metav1.ConditionFalse, "InvalidConfig", wrapped.Error()), nil)
		return ctrl.Result{}, wrapped
	}

	// 2. Reconcile the per-ordinal ConfigMap (<name>-0-config): create-only when missing,
	// typed Server-Side Apply with UID + ResourceVersion preconditions when already owned.
	if err := r.ensureConfigMap(ctx, &node, instanceName, configMapName, overlays); err != nil {
		if errors.Is(err, ErrOwnershipConflict) {
			_ = r.updateStatus(ctx, &node, cosmosv1alpha1.PhaseError,
				readyCondition(node.Generation, metav1.ConditionFalse, "OwnershipConflict", err.Error()), nil)
		}
		return ctrl.Result{}, err
	}

	// 3. Ensure the local-nvme PVC exists and is owned by this CosmosNode.
	// Note: With WaitForFirstConsumer, the PVC remains Pending until the Pod is scheduled.
	if err := r.ensurePVC(ctx, &node, instanceName); err != nil {
		if errors.Is(err, ErrOwnershipConflict) {
			_ = r.updateStatus(ctx, &node, cosmosv1alpha1.PhaseError,
				readyCondition(node.Generation, metav1.ConditionFalse, "OwnershipConflict", err.Error()), nil)
		}
		return ctrl.Result{}, err
	}

	// 4. Ensure the node Pod exists alongside the PVC and is owned by this CosmosNode.
	pod, err := r.ensurePod(ctx, &node, instanceName, configMapName, chainHome, overlays)
	if err != nil {
		if errors.Is(err, ErrOwnershipConflict) {
			_ = r.updateStatus(ctx, &node, cosmosv1alpha1.PhaseError,
				readyCondition(node.Generation, metav1.ConditionFalse, "OwnershipConflict", err.Error()), nil)
		}
		return ctrl.Result{}, err
	}

	// 5. Reflect observed Pod readiness and config revision currency into CosmosNode.Status.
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

	cfgCond := evaluatePodConfigCondition(pod, node.Generation, configMapName, overlays.Hash)
	if err := r.updateStatus(ctx, &node, phase,
		readyCondition(node.Generation, condStatus, reason, msg), &cfgCond); err != nil {
		return ctrl.Result{}, err
	}

	logger.Info("Reconciled CosmosNode",
		"instance", instanceName,
		"phase", phase,
		"configCurrent", cfgCond.Status,
		"configHash", overlays.Hash[:12],
	)
	return ctrl.Result{}, nil
}

func resolveChainHome(raw string) (string, error) {
	if strings.TrimSpace(raw) == "" {
		return "/chain", nil
	}
	if !strings.HasPrefix(raw, "/") {
		return "", fmt.Errorf("%w: chain.home %q must be an absolute path", ErrInvalidConfig, raw)
	}
	cleaned := path.Clean(raw)
	if cleaned == "/" {
		return "", fmt.Errorf("%w: chain.home must not be root directory %q", ErrInvalidConfig, cleaned)
	}
	if cleaned == configOverlaysMount ||
		strings.HasPrefix(cleaned, configOverlaysMount+"/") ||
		strings.HasPrefix(configOverlaysMount, cleaned+"/") {
		return "", fmt.Errorf("%w: chain.home %q overlaps reserved overlay mount path %q",
			ErrInvalidConfig, raw, configOverlaysMount)
	}
	return cleaned, nil
}

func (r *CosmosNodeReconciler) ensureConfigMap(
	ctx context.Context,
	node *cosmosv1alpha1.CosmosNode,
	instanceName string,
	configMapName string,
	overlays config.Overlays,
) error {
	var existing corev1.ConfigMap
	err := r.Get(ctx, types.NamespacedName{Namespace: node.Namespace, Name: configMapName}, &existing)
	if apierrors.IsNotFound(err) {
		// Create-only when absent so a concurrent foreign create fails with AlreadyExists
		// instead of SSA merging our ownerRef/data into another writer's ConfigMap.
		cm := &corev1.ConfigMap{
			Name:      configMapName,
			Namespace: node.Namespace,
			Labels:    defaultLabels(node, instanceName),
			Data: map[string]string{
				config.ConfigOverlayKey: overlays.ConfigTOML,
				config.AppOverlayKey:    overlays.AppTOML,
			},
		}
		if err := ctrl.SetControllerReference(node, cm, r.Scheme); err != nil {
			return err
		}
		return r.Create(ctx, cm, client.FieldOwner(fieldOwner))
	}
	if err != nil {
		return err
	}

	if !metav1.IsControlledBy(&existing, node) {
		return fmt.Errorf("%w: ConfigMap %s/%s is not controlled by CosmosNode %s (uid=%s)",
			ErrOwnershipConflict, node.Namespace, configMapName, node.Name, node.UID)
	}
	if !existing.DeletionTimestamp.IsZero() {
		return fmt.Errorf("%w: ConfigMap %s/%s", ErrResourceTerminating, node.Namespace, configMapName)
	}

	// Tie typed SSA to the exact observed UID and ResourceVersion so a concurrent
	// replacement with an unrelated ConfigMap conflicts instead of being adopted.
	cmApply := corev1ac.ConfigMap(configMapName, node.Namespace).
		WithLabels(defaultLabels(node, instanceName)).
		WithOwnerReferences(controllerOwnerRef(node)).
		WithData(map[string]string{
			config.ConfigOverlayKey: overlays.ConfigTOML,
			config.AppOverlayKey:    overlays.AppTOML,
		})
	if existing.UID != "" {
		cmApply.WithUID(existing.UID)
	}
	if existing.ResourceVersion != "" {
		cmApply.WithResourceVersion(existing.ResourceVersion)
	}

	return r.Apply(ctx, cmApply, client.FieldOwner(fieldOwner), client.ForceOwnership)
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
		Name:      name,
		Namespace: node.Namespace,
		Labels:    defaultLabels(node, name),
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

func (r *CosmosNodeReconciler) ensurePod(
	ctx context.Context,
	node *cosmosv1alpha1.CosmosNode,
	name string,
	configMapName string,
	home string,
	overlays config.Overlays,
) (*corev1.Pod, error) {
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
			Command:         []string{"chown", fmt.Sprintf("%d:%d", uid, gid), home},
			SecurityContext: &corev1.SecurityContext{RunAsUser: &rootUID},
			VolumeMounts:    []corev1.VolumeMount{{Name: "chain-data", MountPath: home}},
		})
	}

	nonRoot := true
	gracePeriod := int64(60)
	pod := &corev1.Pod{
		Name:      name,
		Namespace: node.Namespace,
		Labels:    defaultLabels(node, name),
		Annotations: map[string]string{
			configHashAnnotation: overlays.Hash,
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
					VolumeMounts: []corev1.VolumeMount{
						{Name: "chain-data", MountPath: home},
						{Name: configOverlaysVol, MountPath: configOverlaysMount, ReadOnly: true},
					},
				},
			},
			Volumes: []corev1.Volume{
				{
					Name: "chain-data",
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
						ClaimName: name,
					},
				},
				{
					Name: configOverlaysVol,
					ConfigMap: &corev1.ConfigMapVolumeSource{
						Name: configMapName,
						Items: []corev1.KeyToPath{
							{Key: config.ConfigOverlayKey, Path: config.ConfigOverlayKey},
							{Key: config.AppOverlayKey, Path: config.AppOverlayKey},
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

func evaluatePodConfigCondition(pod *corev1.Pod, generation int64, configMapName, desiredHash string) metav1.Condition {
	if !podHasConfigProjection(pod, configMapName) {
		return metav1.Condition{
			Type:               conditionTypeConfigCurrent,
			Status:             metav1.ConditionFalse,
			ObservedGeneration: generation,
			Reason:             "ConfigMountMissing",
			Message:            fmt.Sprintf("Pod %s is missing read-only ConfigMap projection %s at %s", pod.Name, configMapName, configOverlaysMount),
		}
	}
	podHash := pod.Annotations[configHashAnnotation]
	if podHash != desiredHash {
		return metav1.Condition{
			Type:               conditionTypeConfigCurrent,
			Status:             metav1.ConditionFalse,
			ObservedGeneration: generation,
			Reason:             "ConfigPendingRollout",
			Message:            fmt.Sprintf("Pod %s config hash %q does not match desired %q", pod.Name, shortHash(podHash), shortHash(desiredHash)),
		}
	}
	return metav1.Condition{
		Type:               conditionTypeConfigCurrent,
		Status:             metav1.ConditionTrue,
		ObservedGeneration: generation,
		Reason:             "ConfigUpToDate",
		Message:            fmt.Sprintf("Pod %s matches desired config revision %s", pod.Name, shortHash(desiredHash)),
	}
}

func podHasConfigProjection(pod *corev1.Pod, configMapName string) bool {
	hasVolume := false
	for _, v := range pod.Spec.Volumes {
		if v.Name != configOverlaysVol || v.ConfigMap == nil || v.ConfigMap.Name != configMapName {
			continue
		}
		var hasConfigKey, hasAppKey bool
		for _, item := range v.ConfigMap.Items {
			if item.Key == config.ConfigOverlayKey && item.Path == config.ConfigOverlayKey {
				hasConfigKey = true
			}
			if item.Key == config.AppOverlayKey && item.Path == config.AppOverlayKey {
				hasAppKey = true
			}
		}
		if hasConfigKey && hasAppKey {
			hasVolume = true
			break
		}
	}
	if !hasVolume {
		return false
	}

	for _, c := range pod.Spec.Containers {
		if c.Name != "node" {
			continue
		}
		for _, m := range c.VolumeMounts {
			if m.Name == configOverlaysVol && m.MountPath == configOverlaysMount && m.ReadOnly {
				return true
			}
		}
	}
	return false
}

func shortHash(h string) string {
	if len(h) > 12 {
		return h[:12]
	}
	return h
}

func readyCondition(generation int64, status metav1.ConditionStatus, reason, message string) metav1.Condition {
	return metav1.Condition{
		Type:               conditionTypeReady,
		Status:             status,
		ObservedGeneration: generation,
		Reason:             reason,
		Message:            message,
	}
}

func conditionMatches(existing *metav1.Condition, desired metav1.Condition) bool {
	return existing != nil &&
		existing.Status == desired.Status &&
		existing.Reason == desired.Reason &&
		existing.Message == desired.Message &&
		existing.ObservedGeneration == desired.ObservedGeneration
}

func (r *CosmosNodeReconciler) updateStatus(
	ctx context.Context,
	node *cosmosv1alpha1.CosmosNode,
	phase cosmosv1alpha1.NodePhase,
	readyCond metav1.Condition,
	configCond *metav1.Condition,
) error {
	existingReady := meta.FindStatusCondition(node.Status.Conditions, conditionTypeReady)
	existingCfg := meta.FindStatusCondition(node.Status.Conditions, conditionTypeConfigCurrent)

	cfgUnchanged := (configCond == nil && existingCfg == nil) ||
		(configCond != nil && conditionMatches(existingCfg, *configCond))

	if node.Status.ObservedGeneration == node.Generation &&
		node.Status.Phase == phase &&
		conditionMatches(existingReady, readyCond) &&
		cfgUnchanged {
		return nil
	}

	node.Status.ObservedGeneration = node.Generation
	node.Status.Phase = phase
	meta.SetStatusCondition(&node.Status.Conditions, readyCond)
	if configCond != nil {
		meta.SetStatusCondition(&node.Status.Conditions, *configCond)
	} else {
		meta.RemoveStatusCondition(&node.Status.Conditions, conditionTypeConfigCurrent)
	}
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
		"app.kubernetes.io/managed-by": fieldOwner,
	}
}

func controllerOwnerRef(node *cosmosv1alpha1.CosmosNode) *metav1ac.OwnerReferenceApplyConfiguration {
	return metav1ac.OwnerReference().
		WithAPIVersion(cosmosv1alpha1.GroupVersion.String()).
		WithKind("CosmosNode").
		WithName(node.Name).
		WithUID(node.UID).
		WithController(true).
		WithBlockOwnerDeletion(true)
}

// SetupWithManager registers the controller and its watches with the Manager.
func (r *CosmosNodeReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&cosmosv1alpha1.CosmosNode{}).
		Owns(&corev1.ConfigMap{}).
		Owns(&corev1.PersistentVolumeClaim{}).
		Owns(&corev1.Pod{}).
		Complete(r)
}
