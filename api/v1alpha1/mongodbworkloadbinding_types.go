package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// SignalChannel picks how read-only state is delivered to Pods.
type SignalChannel string

const (
	SignalChannelWatch       SignalChannel = "Watch"
	SignalChannelDownwardAPI SignalChannel = "DownwardAPI"
)

// ReadonlyState is the handshake state for one database, as observed by the binding controller.
type ReadonlyState string

const (
	ReadonlyStateClear           ReadonlyState = "Clear"
	ReadonlyStateSignalSent      ReadonlyState = "SignalSent"
	ReadonlyStateAcked           ReadonlyState = "Acked"
	ReadonlyStateAckTimeout      ReadonlyState = "AckTimeout"
	ReadonlyStateClearSignalSent ReadonlyState = "ClearSignalSent"
)

// BindingTargetRef names one MongoDBTarget this binding covers. Since a
// MongoDBTarget's selector can resolve to many real databases, one entry
// here can mean "every database this target currently matches."
type BindingTargetRef struct {
	Name string `json:"name"`
}

// MongoDBWorkloadBindingSpec links one or more MongoDBTarget objects to the Pods
// that use them. TargetRefs is always a list, even for a single-tenant workload,
// so there is one code path regardless of how many targets, or how many
// databases those targets resolve to, a Pod serves.
type MongoDBWorkloadBindingSpec struct {
	// +kubebuilder:validation:MinItems=1
	TargetRefs []BindingTargetRef `json:"targetRefs"`
	// WorkloadSelector selects the Pods for this workload.
	WorkloadSelector metav1.LabelSelector `json:"workloadSelector"`
	// +optional
	// +kubebuilder:validation:Enum=Watch;DownwardAPI
	// +kubebuilder:default=Watch
	SignalChannel SignalChannel `json:"signalChannel,omitempty"`
	// ReadonlyAnnotationKey is used only when SignalChannel is DownwardAPI.
	// +optional
	// +kubebuilder:default="mongodb.example.com/readonly-targets"
	ReadonlyAnnotationKey string `json:"readonlyAnnotationKey,omitempty"`
	// +optional
	// +kubebuilder:default=90
	AckTimeoutSeconds int32 `json:"ackTimeoutSeconds,omitempty"`
}

// PerDatabaseStatus is the handshake state for one real database.
type PerDatabaseStatus struct {
	// +optional
	// +kubebuilder:validation:Enum=Clear;SignalSent;Acked;AckTimeout;ClearSignalSent
	ReadonlyState ReadonlyState `json:"readonlyState,omitempty"`
	// +optional
	AckedPods []string `json:"ackedPods,omitempty"`
	// +optional
	PendingPods []string `json:"pendingPods,omitempty"`
	// +optional
	LastTransitionTime *metav1.Time `json:"lastTransitionTime,omitempty"`
}

// MongoDBWorkloadBindingStatus holds the ack state of every real database
// this binding covers, resolved by looking up each TargetRef's matched
// databases. A database disappearing from its owning MongoDBTarget's match
// set (see MongoDBTargetStatus.MatchedDatabases) also drops it from here.
type MongoDBWorkloadBindingStatus struct {
	// +optional
	ObservedPodCount int32 `json:"observedPodCount,omitempty"`
	// PerDatabase maps a real database name to its handshake state.
	// +optional
	PerDatabase map[string]PerDatabaseStatus `json:"perDatabase,omitempty"`
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty" patchStrategy:"merge" patchMergeKey:"type"`
}

// MongoDBWorkloadBinding links a database to its workloads and runs the two-phase
// read-only handshake described in DESIGN.md section D.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Pods",type=integer,JSONPath=".status.observedPodCount"
type MongoDBWorkloadBinding struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   MongoDBWorkloadBindingSpec   `json:"spec,omitempty"`
	Status MongoDBWorkloadBindingStatus `json:"status,omitempty"`
}

// MongoDBWorkloadBindingList contains a list of MongoDBWorkloadBinding.
// +kubebuilder:object:root=true
type MongoDBWorkloadBindingList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []MongoDBWorkloadBinding `json:"items"`
}

func init() {
	SchemeBuilder.Register(&MongoDBWorkloadBinding{}, &MongoDBWorkloadBindingList{})
}
