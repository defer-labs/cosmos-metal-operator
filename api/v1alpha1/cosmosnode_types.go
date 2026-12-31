package v1alpha1

import (
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ChainSpec configures the Cosmos SDK / CometBFT chain binary and settings.
type ChainSpec struct {
	// Genesis chain-id (e.g. "cosmoshub-4").
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="chain.id is immutable"
	ID string `json:"id"`

	// Binary executable name on $PATH (e.g. "gaiad").
	// +kubebuilder:validation:MinLength=1
	Binary string `json:"binary"`

	// Chain home directory mounted inside the container (e.g. "/chain").
	// Must be an absolute non-root path that does not overlap /etc/cosmos-overlays.
	// +kubebuilder:default="/chain"
	// +kubebuilder:validation:XValidation:rule="self == '' || (self.startsWith('/') && self != '/' && self != '/etc' && self != '/etc/cosmos-overlays' && !self.startsWith('/etc/cosmos-overlays/'))",message="chain.home must be an absolute non-root path that does not overlap /etc/cosmos-overlays"
	// +optional
	Home string `json:"home,omitempty"`

	// Container image for the chain node (e.g. "ghcr.io/cosmos/gaia:v29.2.1").
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`

	// CometBFT config.toml db_backend.
	// +kubebuilder:validation:Enum=goleveldb;pebbledb
	// +kubebuilder:default="goleveldb"
	// +optional
	DBBackend string `json:"dbBackend,omitempty"`

	// Optional Cosmos SDK app.toml app-db-backend; defaults to dbBackend if unset.
	// +kubebuilder:validation:Enum=goleveldb;pebbledb
	// +optional
	AppDBBackend string `json:"appDbBackend,omitempty"`

	// Optional raw TOML snippet merged into config.toml.
	// +optional
	ConfigTOMLOverrides string `json:"configTomlOverrides,omitempty"`

	// Optional raw TOML snippet merged into app.toml.
	// +optional
	AppTOMLOverrides string `json:"appTomlOverrides,omitempty"`
}

// FSOwnershipSpec configures non-root UID/GID ownership for local-path HostPath PVs.
type FSOwnershipSpec struct {
	// +kubebuilder:default=1025
	// +optional
	RunAsUser *int64 `json:"runAsUser,omitempty"`

	// +kubebuilder:default=1025
	// +optional
	RunAsGroup *int64 `json:"runAsGroup,omitempty"`

	// Run a root init container to chown the chain home directory (required on K3s local-path
	// because kubelet ignores securityContext.fsGroup on HostPath-backed PVs).
	// +kubebuilder:default=true
	// +optional
	ChownInitContainer *bool `json:"chownInitContainer,omitempty"`
}

// StorageSpec configures the per-ordinal local NVMe PersistentVolumeClaim.
type StorageSpec struct {
	// StorageClassName for K3s local NVMe provisioning (e.g. "local-nvme").
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="storageClassName is immutable"
	StorageClassName string `json:"storageClassName"`

	// Requested PVC size (advisory only on local-path-provisioner).
	Size resource.Quantity `json:"size"`

	// +optional
	FSOwnership FSOwnershipSpec `json:"fsOwnership,omitempty"`
}

// CosmosNodeSpec defines the desired state of a CosmosNode.
type CosmosNodeSpec struct {
	// Number of RPC node replicas (Phase 1 supports 0 or 1; Phase 2 lifts the upper bound).
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1
	// +kubebuilder:default=1
	Replicas int32 `json:"replicas"`

	Chain   ChainSpec   `json:"chain"`
	Storage StorageSpec `json:"storage"`

	// Optional nodeSelector to target NVMe-equipped hosts (never use nodeName).
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`
}

// NodePhase summarizes the current lifecycle phase.
type NodePhase string

const (
	PhasePending     NodePhase = "Pending"
	PhaseProgressing NodePhase = "Progressing"
	PhaseReady       NodePhase = "Ready"
	PhaseError       NodePhase = "Error"
)

// CosmosNodeStatus defines the observed state of a CosmosNode.
type CosmosNodeStatus struct {
	// Most recent .metadata.generation observed by the controller.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// +optional
	Phase NodePhase `json:"phase,omitempty"`

	// Standard Kubernetes status conditions.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=cnode
// +kubebuilder:printcolumn:name="Replicas",type=integer,JSONPath=`.spec.replicas`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// CosmosNode is the Schema for the cosmosnodes API.
type CosmosNode struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +kubebuilder:validation:Required
	Spec   CosmosNodeSpec   `json:"spec"`
	Status CosmosNodeStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// CosmosNodeList contains a list of CosmosNode.
type CosmosNodeList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []CosmosNode `json:"items"`
}
