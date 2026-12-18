package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// SchemaMigrationRunPhase is a state in the per-target migration state machine.
type SchemaMigrationRunPhase string

const (
	RunPhasePending        SchemaMigrationRunPhase = "Pending"
	RunPhaseQuiescing      SchemaMigrationRunPhase = "Quiescing"
	RunPhaseQuiesced       SchemaMigrationRunPhase = "Quiesced"
	RunPhaseRunning        SchemaMigrationRunPhase = "Running"
	RunPhaseVerifying      SchemaMigrationRunPhase = "Verifying"
	RunPhaseSucceeded      SchemaMigrationRunPhase = "Succeeded"
	RunPhaseFailed         SchemaMigrationRunPhase = "Failed"
	RunPhaseRollingBack    SchemaMigrationRunPhase = "RollingBack"
	RunPhaseRolledBack     SchemaMigrationRunPhase = "RolledBack"
	RunPhaseRollbackFailed SchemaMigrationRunPhase = "RollbackFailed"
	RunPhaseReadyToResume  SchemaMigrationRunPhase = "ReadyToResume"
)

// FailureReason explains why a run moved to Failed.
type FailureReason string

const (
	FailureReasonQuiesceTimeout     FailureReason = "QuiesceTimeout"
	FailureReasonUpJobFailed        FailureReason = "UpJobFailed"
	FailureReasonVerificationFailed FailureReason = "VerificationFailed"
)

// RunQuiesceSpec names the bindings this run must quiesce before it starts the up Job.
type RunQuiesceSpec struct {
	// +optional
	// +kubebuilder:default=true
	Required bool `json:"required"`
	// +optional
	// +kubebuilder:default=90
	AckTimeoutSeconds int32 `json:"ackTimeoutSeconds,omitempty"`
	// BindingRefs names the MongoDBWorkloadBinding objects to signal for this target.
	// +optional
	BindingRefs []string `json:"bindingRefs,omitempty"`
}

// SchemaMigrationRunSpec runs one migration against one real database matched
// by one MongoDBTarget. Created by the SchemaMigration controller; not meant
// to be created directly by a person.
type SchemaMigrationRunSpec struct {
	// TargetRef is the MongoDBTarget whose selector matched DatabaseName.
	TargetRef corev1.LocalObjectReference `json:"targetRef"`
	// DatabaseName is the one real database, matched by TargetRef's selector,
	// that this run applies to.
	DatabaseName string `json:"databaseName"`
	// Collections names which collections this migration touches, within
	// DatabaseName. Copied from the parent SchemaMigration.
	// +kubebuilder:validation:MinItems=1
	Collections []string `json:"collections"`
	// +kubebuilder:validation:Minimum=1
	Version int64          `json:"version"`
	Image   string         `json:"image"`
	Steps   MigrationSteps `json:"steps"`
	// +optional
	BackoffLimit int32 `json:"backoffLimit,omitempty"`
	// +optional
	ActiveDeadlineSeconds int64 `json:"activeDeadlineSeconds,omitempty"`
	// +optional
	RollbackPolicy RollbackPolicy `json:"rollbackPolicy,omitempty"`
	// RollbackApproved must be set true by a person before the down Job runs when
	// RollbackPolicy is Manual.
	// +optional
	RollbackApproved bool `json:"rollbackApproved,omitempty"`
	// +optional
	Quiesce RunQuiesceSpec `json:"quiesce,omitempty"`
}

// BindingQuiesceState is the last observed readonlyState of one binding, for this target.
type BindingQuiesceState struct {
	ReadonlyState string `json:"readonlyState,omitempty"`
}

// SchemaMigrationRunStatus reports the current state-machine phase and its evidence.
type SchemaMigrationRunStatus struct {
	// +optional
	// +kubebuilder:validation:Enum=Pending;Quiescing;Quiesced;Running;Verifying;Succeeded;Failed;RollingBack;RolledBack;RollbackFailed;ReadyToResume
	Phase SchemaMigrationRunPhase `json:"phase,omitempty"`
	// +optional
	AppliedVersion int64 `json:"appliedVersion,omitempty"`
	// +optional
	CurrentJobRef *corev1.LocalObjectReference `json:"currentJobRef,omitempty"`
	// +optional
	Attempts int32 `json:"attempts,omitempty"`
	// +optional
	FailureReason FailureReason `json:"failureReason,omitempty"`
	// BindingStates maps binding name to its readonlyState for this target.
	// +optional
	BindingStates map[string]BindingQuiesceState `json:"bindingStates,omitempty"`
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`
	// +optional
	CompletedAt *metav1.Time `json:"completedAt,omitempty"`
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty" patchStrategy:"merge" patchMergeKey:"type"`
}

// SchemaMigrationRun runs one migration's full up/quiesce/rollback lifecycle against
// exactly one real database. See DESIGN.md section C for the full state machine.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Target",type=string,JSONPath=".spec.targetRef.name"
// +kubebuilder:printcolumn:name="Database",type=string,JSONPath=".spec.databaseName"
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Version",type=integer,JSONPath=".spec.version"
type SchemaMigrationRun struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   SchemaMigrationRunSpec   `json:"spec,omitempty"`
	Status SchemaMigrationRunStatus `json:"status,omitempty"`
}

// SchemaMigrationRunList contains a list of SchemaMigrationRun.
// +kubebuilder:object:root=true
type SchemaMigrationRunList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []SchemaMigrationRun `json:"items"`
}

func init() {
	SchemeBuilder.Register(&SchemaMigrationRun{}, &SchemaMigrationRunList{})
}
