// Package v1alpha1 contains API Schema definitions for the cosmos v1alpha1 API group
// +kubebuilder:object:generate=true
// +groupName=cosmos.deferlabs.dev
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const GroupName = "cosmos.deferlabs.dev"

var (
	// GroupVersion is the group version used to register these objects.
	GroupVersion = schema.GroupVersion{Group: GroupName, Version: "v1alpha1"}

	// SchemeBuilder collects functions that add types from this package to a Scheme.
	SchemeBuilder = runtime.NewSchemeBuilder(addKnownTypes)

	// AddToScheme adds the types in this group-version to the given scheme.
	AddToScheme = SchemeBuilder.AddToScheme
)

func addKnownTypes(s *runtime.Scheme) error {
	s.AddKnownTypes(
		GroupVersion,
		&CosmosNode{},
		&CosmosNodeList{},
	)
	metav1.AddToGroupVersion(s, GroupVersion)
	return nil
}
