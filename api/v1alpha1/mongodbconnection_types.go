package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// MongoDBConnectionSpec holds how to reach one physical Mongo deployment.
// A connection answers "where is my cluster" - it says nothing about which
// databases or collections matter; that is MongoDBTarget's job.
type MongoDBConnectionSpec struct {
	// ConnectionSecretRef points at the Secret holding the connection URI.
	ConnectionSecretRef SecretKeyRef `json:"connectionSecretRef"`
	// TLSCASecretRef optionally points at a Secret with a CA bundle for TLS.
	// +optional
	TLSCASecretRef *SecretKeyRef `json:"tlsCaSecretRef,omitempty"`
	// JobTemplate is the base Pod template for every migration Job that uses
	// this connection: service account, security contexts, client-certificate
	// volumes, mesh labels. Settings for the migration itself go on a
	// container named "migrate"; the controller sets its image and args.
	// +optional
	// +kubebuilder:validation:Schemaless
	// +kubebuilder:pruning:PreserveUnknownFields
	// +kubebuilder:validation:Type=object
	JobTemplate *corev1.PodTemplateSpec `json:"jobTemplate,omitempty"`
}

// MongoDBConnectionStatus reports whether the connection's credentials are usable.
type MongoDBConnectionStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty" patchStrategy:"merge" patchMergeKey:"type"`
}

// MongoDBConnection is "here's my Mongo cluster": one connection string and
// credential, shared by every MongoDBTarget that selects databases within it.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
type MongoDBConnection struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   MongoDBConnectionSpec   `json:"spec,omitempty"`
	Status MongoDBConnectionStatus `json:"status,omitempty"`
}

// MongoDBConnectionList contains a list of MongoDBConnection.
// +kubebuilder:object:root=true
type MongoDBConnectionList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []MongoDBConnection `json:"items"`
}

func init() {
	SchemeBuilder.Register(&MongoDBConnection{}, &MongoDBConnectionList{})
}
