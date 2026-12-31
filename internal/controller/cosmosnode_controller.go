package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"path"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	cosmosv1alpha1 "github.com/defer-labs/cosmos-metal-operator/api/v1alpha1"
	"github.com/defer-labs/cosmos-metal-operator/internal/config"
	"github.com/defer-labs/cosmos-metal-operator/internal/sidecar"
)

const (
	fieldOwner                 = "cosmos-metal-operator"
	configHashAnnotation       = "cosmos.deferlabs.dev/config-hash"
	bootstrapHashAnnotation    = "cosmos.deferlabs.dev/bootstrap-hash"
	defaultChainHome           = "/chain"
	chainDataVol               = "chain-data"
	configOverlaysVol          = "config-overlays"
	configOverlaysMount        = "/etc/cosmos-overlays"
	chainDefaultsVol           = "chain-defaults"
	chainDefaultsMount         = "/tmp/chain-defaults"
	initContainerVolumePerms   = "volume-perms"
	initContainerChainInit     = "chain-init"
	initContainerBootstrap     = "bootstrap"
	initContainerConfigMerge   = "config-merge"
	containerNode              = "node"
	containerHealthcheck       = "healthcheck"
	healthcheckPortName        = "healthcheck"
	healthcheckPort            = int32(1251)
	configHashMismatchExitCode = int32(4)
	defaultReconcileTimeout    = 30 * time.Second

	// DefaultHelperImage is the default container image providing the node-agent helper binary.
	DefaultHelperImage = "ghcr.io/defer-labs/cosmos-metal-operator-node-agent:latest"
)

const chainInitScript = `bin="$1"
chain_id="$2"
moniker="$3"
home_dir="$4"
defaults_dir="$5"
has_genesis_url="$6"
init_marker="$home_dir/.chain-init-complete"
init_in_progress="$home_dir/.chain-init-in-progress"

is_complete_home() {
  [ -d "$home_dir/data" ] &&
    [ -s "$home_dir/config/genesis.json" ] &&
    [ -s "$home_dir/config/node_key.json" ] &&
    [ -s "$home_dir/config/priv_validator_key.json" ]
}

has_existing_db_state() {
  [ -d "$home_dir/data/application.db" ] ||
    [ -d "$home_dir/data/blockstore.db" ] ||
    [ -d "$home_dir/data/state.db" ] ||
    [ -d "$home_dir/data/tx_index.db" ] ||
    [ -d "$home_dir/data/evidence.db" ] ||
    [ -d "$home_dir/data/snapshots" ]
}

has_any_prior_state() {
  [ -f "$init_marker" ] ||
    has_existing_db_state ||
    [ -e "$home_dir/data" ] ||
    [ -e "$home_dir/config" ]
}

write_marker_atomic() {
  tmp="$1.tmp.$$"
  : > "$tmp"
  mv -f "$tmp" "$1"
}

if [ -f "$init_in_progress" ] && [ ! -f "$init_marker" ] && ! has_existing_db_state; then
  if [ -e "$home_dir/config/genesis.json" ]; then
    mv -f "$home_dir/config/genesis.json" "$home_dir/config/genesis.json.interrupted"
  fi
  "$bin" init "$moniker" --chain-id "$chain_id" --home "$home_dir" --overwrite
  is_complete_home
  rm -f "$home_dir/config/genesis.json.interrupted"
  write_marker_atomic "$init_marker"
  rm -f "$init_in_progress"
elif ! has_any_prior_state; then
  write_marker_atomic "$init_in_progress"
  "$bin" init "$moniker" --chain-id "$chain_id" --home "$home_dir" --overwrite
  is_complete_home
  write_marker_atomic "$init_marker"
  rm -f "$init_in_progress"
else
  if [ ! -d "$home_dir/data" ]; then
    echo "chain-init: existing home $home_dir is missing data directory; restore from snapshot or recreate PVC (refusing to reinitialize existing volume)" >&2
    exit 1
  fi
  if [ ! -s "$home_dir/config/node_key.json" ]; then
    echo "chain-init: existing home $home_dir is missing config/node_key.json; restore the node key before restarting (refusing to reinitialize existing volume)" >&2
    exit 1
  fi
  if [ ! -s "$home_dir/config/priv_validator_key.json" ]; then
    echo "chain-init: existing home $home_dir is missing config/priv_validator_key.json; restore the validator key before restarting (refusing to reinitialize existing volume)" >&2
    exit 1
  fi
  if [ ! -s "$home_dir/config/genesis.json" ]; then
    if [ "$has_genesis_url" = "true" ]; then
      echo "chain-init: genesis.json is missing or empty on existing home $home_dir; deferring repair to bootstrap" >&2
    else
      echo "chain-init: existing home $home_dir has missing or empty config/genesis.json and no bootstrap.genesisURL is configured; restore genesis.json or configure bootstrap.genesisURL" >&2
      exit 1
    fi
  else
    if [ ! -f "$init_marker" ]; then
      write_marker_atomic "$init_marker"
    fi
    rm -f "$init_in_progress"
  fi
fi

rm -rf "$defaults_dir"/* "$defaults_dir"/.[!.]* "$defaults_dir"/..?*
"$bin" init "$moniker" --chain-id "$chain_id" --home "$defaults_dir" --overwrite`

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
	Scheme      *runtime.Scheme
	HelperImage string
}

func (r *CosmosNodeReconciler) helperImage() string {
	if strings.TrimSpace(r.HelperImage) != "" {
		return r.HelperImage
	}
	return DefaultHelperImage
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
			readyCondition(node.Generation, metav1.ConditionFalse, cosmosv1alpha1.ReasonUnsupportedReplicas, msg), nil, nil, nil); statusErr != nil {
			return ctrl.Result{}, statusErr
		}
		return ctrl.Result{}, reconcile.TerminalError(fmt.Errorf("%w: %s", ErrUnsupportedReplicas, msg))
	}

	instanceName := fmt.Sprintf("%s-0", node.Name)
	configMapName := fmt.Sprintf("%s-config", instanceName)

	// Scale-to-zero: gracefully delete the owned Pod while retaining the local NVMe PVC.
	if node.Spec.Replicas == 0 {
		phase, err := r.scaleDownPod(ctx, &node, instanceName)
		if err != nil {
			if errors.Is(err, ErrOwnershipConflict) {
				_ = r.updateStatus(ctx, &node, cosmosv1alpha1.PhaseError,
					readyCondition(node.Generation, metav1.ConditionFalse, cosmosv1alpha1.ReasonOwnershipConflict, err.Error()), nil, nil, nil)
			}
			return ctrl.Result{}, err
		}
		reason, msg := cosmosv1alpha1.ReasonScaledToZero, "Replicas set to 0; Pod stopped and PVC retained"
		if phase == cosmosv1alpha1.PhaseProgressing {
			reason, msg = cosmosv1alpha1.ReasonScalingDown, "Gracefully terminating Pod"
		}
		return ctrl.Result{}, r.updateStatus(ctx, &node, phase,
			readyCondition(node.Generation, metav1.ConditionFalse, reason, msg), nil, nil, nil)
	}

	// 1. Validate chain.home, bootstrap settings, and render deterministic TOML overlays before touching any resources.
	chainHome, err := resolveChainHome(node.Spec.Chain.Home)
	if err != nil {
		if statusErr := r.updateStatus(ctx, &node, cosmosv1alpha1.PhaseError,
			readyCondition(node.Generation, metav1.ConditionFalse, cosmosv1alpha1.ReasonInvalidConfig, err.Error()), nil, nil, nil); statusErr != nil {
			return ctrl.Result{}, statusErr
		}
		return ctrl.Result{}, reconcile.TerminalError(err)
	}

	if err := validateBootstrap(node.Spec.Bootstrap); err != nil {
		if statusErr := r.updateStatus(ctx, &node, cosmosv1alpha1.PhaseError,
			readyCondition(node.Generation, metav1.ConditionFalse, cosmosv1alpha1.ReasonInvalidConfig, err.Error()), nil, nil, nil); statusErr != nil {
			return ctrl.Result{}, statusErr
		}
		return ctrl.Result{}, reconcile.TerminalError(err)
	}

	overlays, err := config.RenderOverlays(node.Spec.Chain)
	if err != nil {
		wrapped := fmt.Errorf("%w: %w", ErrInvalidConfig, err)
		if statusErr := r.updateStatus(ctx, &node, cosmosv1alpha1.PhaseError,
			readyCondition(node.Generation, metav1.ConditionFalse, cosmosv1alpha1.ReasonInvalidConfig, wrapped.Error()), nil, nil, nil); statusErr != nil {
			return ctrl.Result{}, statusErr
		}
		return ctrl.Result{}, reconcile.TerminalError(wrapped)
	}
	if overlays.RPC.Port == healthcheckPort {
		conflictErr := fmt.Errorf("%w: rpc.laddr port %d conflicts with reserved healthcheck sidecar port %d",
			ErrInvalidConfig, overlays.RPC.Port, healthcheckPort)
		if statusErr := r.updateStatus(ctx, &node, cosmosv1alpha1.PhaseError,
			readyCondition(node.Generation, metav1.ConditionFalse, cosmosv1alpha1.ReasonInvalidConfig, conflictErr.Error()), nil, nil, nil); statusErr != nil {
			return ctrl.Result{}, statusErr
		}
		return ctrl.Result{}, reconcile.TerminalError(conflictErr)
	}

	desiredBootstrapHash := bootstrapHash(node.Spec.Bootstrap)
	requireSynced := resolveRequireSynced(node.Spec.Health)

	// 2. Reconcile the per-ordinal ConfigMap (<name>-0-config): create-only when missing,
	// typed Server-Side Apply with UID + ResourceVersion preconditions when already owned.
	if err := r.ensureConfigMap(ctx, &node, instanceName, configMapName, overlays); err != nil {
		if errors.Is(err, ErrOwnershipConflict) {
			_ = r.updateStatus(ctx, &node, cosmosv1alpha1.PhaseError,
				readyCondition(node.Generation, metav1.ConditionFalse, cosmosv1alpha1.ReasonOwnershipConflict, err.Error()), nil, nil, nil)
		}
		return ctrl.Result{}, err
	}

	// 3. Ensure the local-nvme PVC exists and is owned by this CosmosNode.
	// Note: With WaitForFirstConsumer, the PVC remains Pending until the Pod is scheduled.
	if err := r.ensurePVC(ctx, &node, instanceName); err != nil {
		if errors.Is(err, ErrOwnershipConflict) {
			_ = r.updateStatus(ctx, &node, cosmosv1alpha1.PhaseError,
				readyCondition(node.Generation, metav1.ConditionFalse, cosmosv1alpha1.ReasonOwnershipConflict, err.Error()), nil, nil, nil)
		}
		return ctrl.Result{}, err
	}

	// 4. Ensure the node Pod exists alongside the PVC and is owned by this CosmosNode.
	pod, err := r.ensurePod(ctx, &node, instanceName, configMapName, chainHome, overlays, desiredBootstrapHash, requireSynced)
	if err != nil {
		if errors.Is(err, ErrOwnershipConflict) {
			_ = r.updateStatus(ctx, &node, cosmosv1alpha1.PhaseError,
				readyCondition(node.Generation, metav1.ConditionFalse, cosmosv1alpha1.ReasonOwnershipConflict, err.Error()), nil, nil, nil)
		}
		return ctrl.Result{}, err
	}

	cfgCond := evaluatePodConfigCondition(pod, node.Generation, configMapName, overlays.Hash)
	bootstrapCond := evaluatePodBootstrapCondition(pod, node.Generation, desiredBootstrapHash)
	uid, gid := resolveFSOwnership(node.Spec.Storage.FSOwnership)
	desiredHealthcheck := buildHealthcheckContainer(r.helperImage(), chainHome, node.Spec.Chain.ID, overlays.RPC.LocalURL, requireSynced, uid, gid)
	healthCond := evaluatePodHealthcheckCondition(pod, node.Generation, desiredHealthcheck)

	// Recover an unstarted Pod whose config-merge init container rejected a changed ConfigMap
	// projection so it cannot loop in Init:CrashLoopBackOff indefinitely.
	if pod.DeletionTimestamp.IsZero() &&
		pod.Annotations[configHashAnnotation] != overlays.Hash &&
		isPodBlockedByConfigHashMismatch(pod) {
		if err := r.Delete(ctx, pod, client.Preconditions{UID: &pod.UID}); err != nil && !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		msg := fmt.Sprintf("Recreating unstarted Pod %s after config-merge rejected stale ConfigMap projection", instanceName)
		if err := r.updateStatus(ctx, &node, cosmosv1alpha1.PhaseProgressing,
			readyCondition(node.Generation, metav1.ConditionFalse, cosmosv1alpha1.ReasonRecreatingStaleConfigPod, msg),
			&cfgCond, &bootstrapCond, &healthCond); err != nil {
			return ctrl.Result{}, err
		}
		logger.Info("Deleted Pod stuck on stale config-merge revision", "instance", instanceName)
		return ctrl.Result{}, nil
	}

	// 5. Reflect observed Pod readiness, config, bootstrap, and healthcheck status into CosmosNode.Status.
	phase := cosmosv1alpha1.PhaseProgressing
	condStatus := metav1.ConditionFalse
	reason := cosmosv1alpha1.ReasonPodNotReady
	msg := fmt.Sprintf("Waiting for Pod %s to become Ready", instanceName)
	if !pod.DeletionTimestamp.IsZero() {
		reason = cosmosv1alpha1.ReasonPodTerminating
		msg = fmt.Sprintf("Pod %s is terminating", instanceName)
	} else if isPodReady(pod) {
		phase = cosmosv1alpha1.PhaseReady
		condStatus = metav1.ConditionTrue
		reason = cosmosv1alpha1.ReasonPodReady
		msg = fmt.Sprintf("Pod %s is Ready", instanceName)
	}

	if err := r.updateStatus(ctx, &node, phase,
		readyCondition(node.Generation, condStatus, reason, msg), &cfgCond, &bootstrapCond, &healthCond); err != nil {
		return ctrl.Result{}, err
	}

	logger.Info("Reconciled CosmosNode",
		"instance", instanceName,
		"phase", phase,
		"configCurrent", cfgCond.Status,
		"bootstrapCurrent", bootstrapCond.Status,
		"healthcheckCurrent", healthCond.Status,
		"configHash", overlays.Hash[:12],
	)
	return ctrl.Result{}, nil
}

func resolveChainHome(raw string) (string, error) {
	if strings.TrimSpace(raw) == "" {
		return defaultChainHome, nil
	}
	if !strings.HasPrefix(raw, "/") {
		return "", fmt.Errorf("%w: chain.home %q must be an absolute path", ErrInvalidConfig, raw)
	}
	cleaned := path.Clean(raw)
	if cleaned == "/" {
		return "", fmt.Errorf("%w: chain.home must not be root directory %q", ErrInvalidConfig, cleaned)
	}
	for _, reserved := range []string{configOverlaysMount, chainDefaultsMount} {
		if cleaned == reserved ||
			strings.HasPrefix(cleaned, reserved+"/") ||
			strings.HasPrefix(reserved, cleaned+"/") {
			return "", fmt.Errorf("%w: chain.home %q overlaps reserved mount path %q",
				ErrInvalidConfig, raw, reserved)
		}
	}
	return cleaned, nil
}

func validateBootstrap(b *cosmosv1alpha1.BootstrapSpec) error {
	if b == nil {
		return nil
	}
	if b.GenesisSHA256 != "" && b.GenesisURL == "" {
		return fmt.Errorf("%w: bootstrap.genesisSHA256 requires bootstrap.genesisURL", ErrInvalidConfig)
	}
	if b.GenesisURL != "" {
		if err := validateBootstrapURL("bootstrap.genesisURL", b.GenesisURL); err != nil {
			return err
		}
	}
	if b.GenesisSHA256 != "" {
		if len(b.GenesisSHA256) != 64 {
			return fmt.Errorf("%w: bootstrap.genesisSHA256 must be 64 hex characters", ErrInvalidConfig)
		}
		if _, err := hex.DecodeString(b.GenesisSHA256); err != nil {
			return fmt.Errorf("%w: bootstrap.genesisSHA256 must be valid hex: %w", ErrInvalidConfig, err)
		}
	}
	if b.AddrbookURL != "" {
		if err := validateBootstrapURL("bootstrap.addrbookURL", b.AddrbookURL); err != nil {
			return err
		}
	}
	return nil
}

func validateBootstrapURL(field, raw string) error {
	if strings.TrimSpace(raw) != raw {
		return fmt.Errorf("%w: %s %q must not contain leading or trailing whitespace", ErrInvalidConfig, field, raw)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("%w: %s %q is not a valid URL: %w", ErrInvalidConfig, field, raw, err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("%w: %s %q must use http:// or https:// with a host", ErrInvalidConfig, field, raw)
	}
	return nil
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
	desiredBootstrapHash string,
	requireSynced bool,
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

	uid, gid := resolveFSOwnership(node.Spec.Storage.FSOwnership)
	runChown := true
	if node.Spec.Storage.FSOwnership.ChownInitContainer != nil {
		runChown = *node.Spec.Storage.FSOwnership.ChownInitContainer
	}

	nonRootSC := &corev1.SecurityContext{
		RunAsUser:    new(uid),
		RunAsGroup:   new(gid),
		RunAsNonRoot: new(true),
	}

	var initContainers []corev1.Container
	if runChown {
		initContainers = append(initContainers, corev1.Container{
			Name:            initContainerVolumePerms,
			Image:           "busybox:1.36",
			Command:         []string{"chown", fmt.Sprintf("%d:%d", uid, gid), home},
			SecurityContext: &corev1.SecurityContext{RunAsUser: new(int64(0))},
			VolumeMounts:    []corev1.VolumeMount{{Name: chainDataVol, MountPath: home}},
		})
	}

	hasGenesisURL := "false"
	if node.Spec.Bootstrap != nil && node.Spec.Bootstrap.GenesisURL != "" {
		hasGenesisURL = "true"
	}

	// chain-init initializes a fresh home (or known interrupted first attempt) once and always
	// generates fresh default config.toml/app.toml into /tmp/chain-defaults for config-merge.
	initContainers = append(initContainers, corev1.Container{
		Name:            initContainerChainInit,
		Image:           node.Spec.Chain.Image,
		Command:         []string{"sh", "-ec", chainInitScript, "_", node.Spec.Chain.Binary, node.Spec.Chain.ID, name, home, chainDefaultsMount, hasGenesisURL},
		SecurityContext: nonRootSC.DeepCopy(),
		VolumeMounts: []corev1.VolumeMount{
			{Name: chainDataVol, MountPath: home},
			{Name: chainDefaultsVol, MountPath: chainDefaultsMount},
		},
	})

	if b := node.Spec.Bootstrap; b != nil && (b.GenesisURL != "" || b.AddrbookURL != "") {
		bootstrapArgs := []string{"bootstrap", "--home", home}
		if b.GenesisURL != "" {
			bootstrapArgs = append(bootstrapArgs, "--chain-id", node.Spec.Chain.ID, "--genesis-url", b.GenesisURL)
		}
		if b.GenesisSHA256 != "" {
			bootstrapArgs = append(bootstrapArgs, "--genesis-sha256", strings.ToLower(b.GenesisSHA256))
		}
		if b.AddrbookURL != "" {
			bootstrapArgs = append(bootstrapArgs, "--addrbook-url", b.AddrbookURL)
		}
		initContainers = append(initContainers, corev1.Container{
			Name:            initContainerBootstrap,
			Image:           r.helperImage(),
			Command:         []string{"node-agent"},
			Args:            bootstrapArgs,
			SecurityContext: nonRootSC.DeepCopy(),
			VolumeMounts:    []corev1.VolumeMount{{Name: chainDataVol, MountPath: home}},
		})
	}

	initContainers = append(initContainers, corev1.Container{
		Name:    initContainerConfigMerge,
		Image:   r.helperImage(),
		Command: []string{"node-agent"},
		Args: []string{
			"config-merge",
			"--defaults-dir", path.Join(chainDefaultsMount, "config"),
			"--overlay-dir", configOverlaysMount,
			"--target-dir", path.Join(home, "config"),
			"--expected-hash", overlays.Hash,
		},
		SecurityContext: nonRootSC.DeepCopy(),
		VolumeMounts: []corev1.VolumeMount{
			{Name: chainDataVol, MountPath: home},
			{Name: chainDefaultsVol, MountPath: chainDefaultsMount, ReadOnly: true},
			{Name: configOverlaysVol, MountPath: configOverlaysMount, ReadOnly: true},
		},
	})

	annotations := map[string]string{
		configHashAnnotation: overlays.Hash,
	}
	if desiredBootstrapHash != "" {
		annotations[bootstrapHashAnnotation] = desiredBootstrapHash
	}

	healthcheckContainer := buildHealthcheckContainer(r.helperImage(), home, node.Spec.Chain.ID, overlays.RPC.LocalURL, requireSynced, uid, gid)

	pod := &corev1.Pod{
		Name:        name,
		Namespace:   node.Namespace,
		Labels:      defaultLabels(node, name),
		Annotations: annotations,
		Spec: corev1.PodSpec{
			NodeSelector:                  node.Spec.NodeSelector,
			TerminationGracePeriodSeconds: new(int64(60)),
			InitContainers:                initContainers,
			Containers: []corev1.Container{
				{
					Name:            containerNode,
					Image:           node.Spec.Chain.Image,
					Command:         []string{node.Spec.Chain.Binary},
					Args:            []string{"start", "--home", home},
					SecurityContext: nonRootSC.DeepCopy(),
					Ports: []corev1.ContainerPort{
						{Name: "p2p", ContainerPort: 26656},
						{Name: "rpc", ContainerPort: overlays.RPC.Port},
					},
					VolumeMounts: []corev1.VolumeMount{
						{Name: chainDataVol, MountPath: home},
					},
				},
				healthcheckContainer,
			},
			Volumes: []corev1.Volume{
				{
					Name: chainDataVol,
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
						ClaimName: name,
					},
				},
				{
					Name:     chainDefaultsVol,
					EmptyDir: &corev1.EmptyDirVolumeSource{},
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
			Type:               cosmosv1alpha1.ConditionConfigCurrent,
			Status:             metav1.ConditionFalse,
			ObservedGeneration: generation,
			Reason:             cosmosv1alpha1.ReasonConfigMountMissing,
			Message:            fmt.Sprintf("Pod %s is missing read-only ConfigMap projection %s at %s", pod.Name, configMapName, configOverlaysMount),
		}
	}
	podHash := pod.Annotations[configHashAnnotation]
	if podHash != desiredHash {
		return metav1.Condition{
			Type:               cosmosv1alpha1.ConditionConfigCurrent,
			Status:             metav1.ConditionFalse,
			ObservedGeneration: generation,
			Reason:             cosmosv1alpha1.ReasonConfigPendingRollout,
			Message:            fmt.Sprintf("Pod %s config hash %q does not match desired %q", pod.Name, shortHash(podHash), shortHash(desiredHash)),
		}
	}
	return metav1.Condition{
		Type:               cosmosv1alpha1.ConditionConfigCurrent,
		Status:             metav1.ConditionTrue,
		ObservedGeneration: generation,
		Reason:             cosmosv1alpha1.ReasonConfigUpToDate,
		Message:            fmt.Sprintf("Pod %s matches desired config revision %s", pod.Name, shortHash(desiredHash)),
	}
}

func podHasConfigProjection(pod *corev1.Pod, configMapName string) bool {
	var hasOverlayVol, hasDefaultsVol bool
	for _, v := range pod.Spec.Volumes {
		if v.Name == chainDefaultsVol && v.EmptyDir != nil {
			hasDefaultsVol = true
			continue
		}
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
			hasOverlayVol = true
		}
	}
	if !hasOverlayVol || !hasDefaultsVol {
		return false
	}

	expectedHash := pod.Annotations[configHashAnnotation]
	for _, c := range pod.Spec.InitContainers {
		if c.Name != initContainerConfigMerge {
			continue
		}
		var hasOverlayMount, hasDefaultsMount bool
		for _, m := range c.VolumeMounts {
			if m.Name == configOverlaysVol && m.MountPath == configOverlaysMount && m.ReadOnly {
				hasOverlayMount = true
			}
			if m.Name == chainDefaultsVol && m.MountPath == chainDefaultsMount && m.ReadOnly {
				hasDefaultsMount = true
			}
		}
		if hasOverlayMount && hasDefaultsMount && (expectedHash == "" || hasFlagValue(c.Args, "--expected-hash", expectedHash)) {
			return true
		}
	}
	return false
}

func hasFlagValue(args []string, flagName, want string) bool {
	for i := range len(args) - 1 {
		if args[i] == flagName && args[i+1] == want {
			return true
		}
	}
	return false
}

func bootstrapHash(b *cosmosv1alpha1.BootstrapSpec) string {
	if b == nil || (b.GenesisURL == "" && b.GenesisSHA256 == "" && b.AddrbookURL == "") {
		return ""
	}
	sum := sha256.New()
	sum.Write([]byte(b.GenesisURL))
	sum.Write([]byte{0})
	sum.Write([]byte(strings.ToLower(b.GenesisSHA256)))
	sum.Write([]byte{0})
	sum.Write([]byte(b.AddrbookURL))
	return hex.EncodeToString(sum.Sum(nil))
}

func evaluatePodBootstrapCondition(pod *corev1.Pod, generation int64, desiredHash string) metav1.Condition {
	podHash := pod.Annotations[bootstrapHashAnnotation]
	if podHash != desiredHash {
		return metav1.Condition{
			Type:               cosmosv1alpha1.ConditionBootstrapCurrent,
			Status:             metav1.ConditionFalse,
			ObservedGeneration: generation,
			Reason:             cosmosv1alpha1.ReasonBootstrapPendingRollout,
			Message: fmt.Sprintf("Pod %s bootstrap revision %q does not match desired %q; recreate Pod to apply updated bootstrap inputs",
				pod.Name, shortHash(podHash), shortHash(desiredHash)),
		}
	}
	return metav1.Condition{
		Type:               cosmosv1alpha1.ConditionBootstrapCurrent,
		Status:             metav1.ConditionTrue,
		ObservedGeneration: generation,
		Reason:             cosmosv1alpha1.ReasonBootstrapUpToDate,
		Message:            fmt.Sprintf("Pod %s matches desired bootstrap configuration", pod.Name),
	}
}

func resolveFSOwnership(fs cosmosv1alpha1.FSOwnershipSpec) (uid, gid int64) {
	uid = int64(1025)
	if fs.RunAsUser != nil {
		uid = *fs.RunAsUser
	}
	gid = int64(1025)
	if fs.RunAsGroup != nil {
		gid = *fs.RunAsGroup
	}
	return uid, gid
}

func resolveRequireSynced(h *cosmosv1alpha1.HealthSpec) bool {
	if h == nil || h.RequireSynced == nil {
		return true
	}
	return *h.RequireSynced
}

func buildHealthcheckContainer(
	helperImage string,
	home string,
	chainID string,
	rpcURL string,
	requireSynced bool,
	uid int64,
	gid int64,
) corev1.Container {
	return corev1.Container{
		Name:    containerHealthcheck,
		Image:   helperImage,
		Command: []string{"node-agent"},
		Args: []string{
			"healthcheck",
			"--listen", fmt.Sprintf(":%d", healthcheckPort),
			"--rpc-url", rpcURL,
			"--home", home,
			"--chain-id", chainID,
			fmt.Sprintf("--require-synced=%t", requireSynced),
		},
		SecurityContext: &corev1.SecurityContext{
			RunAsUser:                new(uid),
			RunAsGroup:               new(gid),
			RunAsNonRoot:             new(true),
			ReadOnlyRootFilesystem:   new(true),
			AllowPrivilegeEscalation: new(false),
		},
		Ports: []corev1.ContainerPort{
			{Name: healthcheckPortName, ContainerPort: healthcheckPort},
		},
		VolumeMounts: []corev1.VolumeMount{
			{Name: chainDataVol, MountPath: home, ReadOnly: true},
		},
		ReadinessProbe: &corev1.Probe{
			HTTPGet: &corev1.HTTPGetAction{
				Path: sidecar.PathReady,
				Port: intstr.FromString(healthcheckPortName),
			},
			InitialDelaySeconds: 5,
			PeriodSeconds:       5,
			TimeoutSeconds:      4,
			FailureThreshold:    2,
		},
		LivenessProbe: &corev1.Probe{
			HTTPGet: &corev1.HTTPGetAction{
				Path: sidecar.PathLivez,
				Port: intstr.FromString(healthcheckPortName),
			},
			InitialDelaySeconds: 5,
			PeriodSeconds:       15,
			TimeoutSeconds:      3,
			FailureThreshold:    3,
		},
	}
}

func evaluatePodHealthcheckCondition(
	pod *corev1.Pod,
	generation int64,
	desired corev1.Container,
) metav1.Condition {
	var sidecar *corev1.Container
	for i := range pod.Spec.Containers {
		if pod.Spec.Containers[i].Name == containerHealthcheck {
			sidecar = &pod.Spec.Containers[i]
			break
		}
	}
	if sidecar == nil {
		return metav1.Condition{
			Type:               cosmosv1alpha1.ConditionHealthcheckCurrent,
			Status:             metav1.ConditionFalse,
			ObservedGeneration: generation,
			Reason:             cosmosv1alpha1.ReasonHealthcheckMissing,
			Message:            fmt.Sprintf("Pod %s is missing healthcheck sidecar container", pod.Name),
		}
	}

	if !healthcheckContainerMatches(sidecar, desired) {
		return metav1.Condition{
			Type:               cosmosv1alpha1.ConditionHealthcheckCurrent,
			Status:             metav1.ConditionFalse,
			ObservedGeneration: generation,
			Reason:             cosmosv1alpha1.ReasonHealthcheckPendingRollout,
			Message:            fmt.Sprintf("Pod %s healthcheck sidecar settings do not match desired spec; recreate Pod to apply", pod.Name),
		}
	}

	return metav1.Condition{
		Type:               cosmosv1alpha1.ConditionHealthcheckCurrent,
		Status:             metav1.ConditionTrue,
		ObservedGeneration: generation,
		Reason:             cosmosv1alpha1.ReasonHealthcheckUpToDate,
		Message:            fmt.Sprintf("Pod %s healthcheck sidecar matches desired configuration", pod.Name),
	}
}

func healthcheckContainerMatches(actual *corev1.Container, desired corev1.Container) bool {
	if actual.Image != desired.Image ||
		!slices.Equal(actual.Command, desired.Command) ||
		!slices.Equal(actual.Args, desired.Args) {
		return false
	}

	if len(desired.VolumeMounts) != 1 || !hasExactReadOnlyMount(actual.VolumeMounts, desired.VolumeMounts[0]) {
		return false
	}

	if !hasExactTCPPort(actual.Ports, healthcheckPortName, healthcheckPort) {
		return false
	}

	if !httpProbeMatches(actual.ReadinessProbe, desired.ReadinessProbe, actual.Ports) ||
		!httpProbeMatches(actual.LivenessProbe, desired.LivenessProbe, actual.Ports) {
		return false
	}

	if !securityContextIdentityMatches(actual.SecurityContext, desired.SecurityContext) {
		return false
	}

	return true
}

func securityContextIdentityMatches(actual, desired *corev1.SecurityContext) bool {
	if desired == nil {
		return true
	}
	if actual == nil {
		return false
	}
	return int64PtrEqual(actual.RunAsUser, desired.RunAsUser) &&
		int64PtrEqual(actual.RunAsGroup, desired.RunAsGroup)
}

func int64PtrEqual(a, b *int64) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func hasExactReadOnlyMount(mounts []corev1.VolumeMount, want corev1.VolumeMount) bool {
	found := false
	for _, m := range mounts {
		if m.Name != want.Name {
			continue
		}
		if m.MountPath != want.MountPath || !m.ReadOnly || m.SubPath != want.SubPath {
			return false
		}
		found = true
	}
	return found
}

func hasExactTCPPort(ports []corev1.ContainerPort, name string, containerPort int32) bool {
	found := false
	for _, p := range ports {
		if p.Name != name {
			continue
		}
		proto := p.Protocol
		if proto == "" {
			proto = corev1.ProtocolTCP
		}
		if p.ContainerPort != containerPort || proto != corev1.ProtocolTCP {
			return false
		}
		found = true
	}
	return found
}

func httpProbeMatches(actual, desired *corev1.Probe, actualPorts []corev1.ContainerPort) bool {
	if actual == nil || desired == nil || actual.HTTPGet == nil || desired.HTTPGet == nil {
		return false
	}

	aHG, dHG := actual.HTTPGet, desired.HTTPGet
	aScheme := aHG.Scheme
	if aScheme == "" {
		aScheme = corev1.URISchemeHTTP
	}
	dScheme := dHG.Scheme
	if dScheme == "" {
		dScheme = corev1.URISchemeHTTP
	}
	if aScheme != dScheme || aHG.Host != dHG.Host || aHG.Path != dHG.Path {
		return false
	}

	actualPort, ok := resolveProbePort(actualPorts, aHG.Port)
	if !ok || actualPort != healthcheckPort {
		return false
	}

	aSuccess := actual.SuccessThreshold
	if aSuccess == 0 {
		aSuccess = 1
	}
	dSuccess := desired.SuccessThreshold
	if dSuccess == 0 {
		dSuccess = 1
	}

	return actual.InitialDelaySeconds == desired.InitialDelaySeconds &&
		actual.PeriodSeconds == desired.PeriodSeconds &&
		actual.TimeoutSeconds == desired.TimeoutSeconds &&
		actual.FailureThreshold == desired.FailureThreshold &&
		aSuccess == dSuccess
}

func resolveProbePort(ports []corev1.ContainerPort, target intstr.IntOrString) (int32, bool) {
	if target.Type == intstr.Int {
		return target.IntVal, target.IntVal > 0
	}
	for _, p := range ports {
		if p.Name == target.StrVal && p.ContainerPort > 0 {
			return p.ContainerPort, true
		}
	}
	return 0, false
}

func isPodBlockedByConfigHashMismatch(pod *corev1.Pod) bool {
	if isPodReady(pod) {
		return false
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if cs.Name != containerNode {
			continue
		}
		if (cs.Started != nil && *cs.Started) || cs.State.Running != nil || cs.State.Terminated != nil {
			return false
		}
	}
	for _, ics := range pod.Status.InitContainerStatuses {
		if ics.Name != initContainerConfigMerge {
			continue
		}
		if ics.State.Terminated != nil && ics.State.Terminated.ExitCode == configHashMismatchExitCode {
			return true
		}
		if ics.State.Waiting != nil &&
			ics.LastTerminationState.Terminated != nil &&
			ics.LastTerminationState.Terminated.ExitCode == configHashMismatchExitCode {
			return true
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
		Type:               cosmosv1alpha1.ConditionReady,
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
	bootstrapCond *metav1.Condition,
	healthCond *metav1.Condition,
) error {
	existingReady := meta.FindStatusCondition(node.Status.Conditions, cosmosv1alpha1.ConditionReady)
	existingCfg := meta.FindStatusCondition(node.Status.Conditions, cosmosv1alpha1.ConditionConfigCurrent)
	existingBootstrap := meta.FindStatusCondition(node.Status.Conditions, cosmosv1alpha1.ConditionBootstrapCurrent)
	existingHealth := meta.FindStatusCondition(node.Status.Conditions, cosmosv1alpha1.ConditionHealthcheckCurrent)

	cfgUnchanged := (configCond == nil && existingCfg == nil) ||
		(configCond != nil && conditionMatches(existingCfg, *configCond))
	bootstrapUnchanged := (bootstrapCond == nil && existingBootstrap == nil) ||
		(bootstrapCond != nil && conditionMatches(existingBootstrap, *bootstrapCond))
	healthUnchanged := (healthCond == nil && existingHealth == nil) ||
		(healthCond != nil && conditionMatches(existingHealth, *healthCond))

	if node.Status.ObservedGeneration == node.Generation &&
		node.Status.Phase == phase &&
		conditionMatches(existingReady, readyCond) &&
		cfgUnchanged &&
		bootstrapUnchanged &&
		healthUnchanged {
		return nil
	}

	node.Status.ObservedGeneration = node.Generation
	node.Status.Phase = phase
	meta.SetStatusCondition(&node.Status.Conditions, readyCond)
	if configCond != nil {
		meta.SetStatusCondition(&node.Status.Conditions, *configCond)
	} else {
		meta.RemoveStatusCondition(&node.Status.Conditions, cosmosv1alpha1.ConditionConfigCurrent)
	}
	if bootstrapCond != nil {
		meta.SetStatusCondition(&node.Status.Conditions, *bootstrapCond)
	} else {
		meta.RemoveStatusCondition(&node.Status.Conditions, cosmosv1alpha1.ConditionBootstrapCurrent)
	}
	if healthCond != nil {
		meta.SetStatusCondition(&node.Status.Conditions, *healthCond)
	} else {
		meta.RemoveStatusCondition(&node.Status.Conditions, cosmosv1alpha1.ConditionHealthcheckCurrent)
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
		WithOptions(ctrlcontroller.Options{
			ReconciliationTimeout: defaultReconcileTimeout,
		}).
		Complete(r)
}
