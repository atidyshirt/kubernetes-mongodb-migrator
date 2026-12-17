package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// MongoDBTargetPhase is the lock phase of one matched database.
type MongoDBTargetPhase string

const (
	MongoDBTargetPhaseIdle     MongoDBTargetPhase = "Idle"
	MongoDBTargetPhaseLocked   MongoDBTargetPhase = "Locked"
	MongoDBTargetPhaseDegraded MongoDBTargetPhase = "Degraded"
)

// ReadPreference is used only by migration Jobs, never by the app.
type ReadPreference string

const (
	ReadPreferencePrimary            ReadPreference = "primary"
	ReadPreferencePrimaryPreferred   ReadPreference = "primaryPreferred"
	ReadPreferenceSecondary          ReadPreference = "secondary"
	ReadPreferenceSecondaryPreferred ReadPreference = "secondaryPreferred"
	ReadPreferenceNearest            ReadPreference = "nearest"
)

// SecretKeyRef names a Secret, optionally in another namespace.
type SecretKeyRef struct {
	// Name of the Secret.
	Name string `json:"name"`
	// Namespace of the Secret. Defaults to this object's namespace.
	// +optional
	Namespace string `json:"namespace,omitempty"`
}

// DatabaseSelector picks which real databases, on one MongoDBConnection,
// this MongoDBTarget means. Mongo has no native label concept on databases,
// so matching is by name: either an explicit list, or a regular expression.
// Exactly one of Names or NamePattern should be set.
type DatabaseSelector struct {
	// Names is an explicit list of database names to match.
	// +optional
	Names []string `json:"names,omitempty"`
	// NamePattern is a regular expression matched against database names.
	// +optional
	NamePattern string `json:"namePattern,omitempty"`
}

// MongoDBTargetSpec is "these are my tenant databases": a selector over the
// database names found live on one MongoDBConnection. One MongoDBTarget can
// match one database or thousands; the set is discovered, not pre-declared.
type MongoDBTargetSpec struct {
	// ConnectionRef points at the MongoDBConnection to discover databases on.
	ConnectionRef corev1.LocalObjectReference `json:"connectionRef"`
	// DatabaseSelector picks which of that connection's databases match.
	DatabaseSelector DatabaseSelector `json:"databaseSelector"`
	// ReadPreference is used only by migration Jobs, never by the app.
	// +optional
	// +kubebuilder:validation:Enum=primary;primaryPreferred;secondary;secondaryPreferred;nearest
	// +kubebuilder:default=primary
	ReadPreference ReadPreference `json:"readPreference,omitempty"`
}

// MatchedDatabaseStatus is the lock and version state of one real database
// that currently matches this target's selector.
type MatchedDatabaseStatus struct {
	// +optional
	// +kubebuilder:validation:Enum=Idle;Locked;Degraded
	Phase MongoDBTargetPhase `json:"phase,omitempty"`
	// +optional
	ActiveRunRef *corev1.LocalObjectReference `json:"activeRunRef,omitempty"`
	// +optional
	LockAcquiredAt *metav1.Time `json:"lockAcquiredAt,omitempty"`
	// +optional
	AppliedVersion int64 `json:"appliedVersion,omitempty"`
}

// MongoDBTargetStatus holds the lock/version state of every database
// currently matched by this target's selector, keyed by database name.
type MongoDBTargetStatus struct {
	// MatchedDatabases maps a real database name to its lock/version state.
	// A database stops appearing here if it no longer matches the selector
	// on a later discovery pass; an in-flight run against it is not aborted.
	// +optional
	MatchedDatabases map[string]MatchedDatabaseStatus `json:"matchedDatabases,omitempty"`
	// +optional
	LastDiscoveredAt *metav1.Time `json:"lastDiscoveredAt,omitempty"`
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// +optional
	// +patchMergeKey=type
	// +patchStrategy=merge
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty" patchStrategy:"merge" patchMergeKey:"type"`
}

// MongoDBTarget is "these are my tenant databases": a live selector over the
// database names found on one MongoDBConnection, plus the per-database lock
// used to serialize migrations against each matched database.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Matched",type=integer,JSONPath=".status.matchedDatabases"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"
type MongoDBTarget struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   MongoDBTargetSpec   `json:"spec,omitempty"`
	Status MongoDBTargetStatus `json:"status,omitempty"`
}

// MongoDBTargetList contains a list of MongoDBTarget.
// +kubebuilder:object:root=true
type MongoDBTargetList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []MongoDBTarget `json:"items"`
}

func init() {
	SchemeBuilder.Register(&MongoDBTarget{}, &MongoDBTargetList{})
}
