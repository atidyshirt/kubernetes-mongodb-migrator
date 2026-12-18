package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// RollbackPolicy controls whether a failed run automatically triggers the down step.
type RollbackPolicy string

const (
	RollbackPolicyAutomatic RollbackPolicy = "Automatic"
	RollbackPolicyManual    RollbackPolicy = "Manual"
)

// MigrationStep holds the arguments passed to the migration image for one direction.
type MigrationStep struct {
	// +optional
	Args []string `json:"args,omitempty"`
}

// MigrationSteps holds the up and down steps for one migration.
type MigrationSteps struct {
	Up   MigrationStep `json:"up"`
	Down MigrationStep `json:"down"`
}

// QuiesceSpec controls the read-only handshake for a migration.
type QuiesceSpec struct {
	// Required says whether this migration must quiesce its bound workloads before it runs.
	// +optional
	// +kubebuilder:default=true
	Required bool `json:"required"`
	// AckTimeoutSeconds is how long to wait for every bound workload to acknowledge.
	// +optional
	// +kubebuilder:default=90
	AckTimeoutSeconds int32 `json:"ackTimeoutSeconds,omitempty"`
	// BindingSelector selects MongoDBWorkloadBinding objects, resolved per target namespace.
	// +optional
	BindingSelector *metav1.LabelSelector `json:"bindingSelector,omitempty"`
}

// SchemaMigrationSpec states one migration, which collections it touches, and
// which targets it applies to. The controller never runs the migration itself;
// it creates one SchemaMigrationRun per matching real database, always, even
// when there is only one match.
type SchemaMigrationSpec struct {
	// TargetSelector selects the MongoDBTarget objects this migration applies to.
	// Each matched MongoDBTarget may itself resolve to many real databases.
	TargetSelector metav1.LabelSelector `json:"targetSelector"`
	// Collections names which collections this migration touches, within
	// every matched database. Unlike databases, collections are not
	// discovered live: the migration author already knows their names,
	// the same way a SQL migration names its tables.
	// +kubebuilder:validation:MinItems=1
	Collections []string `json:"collections"`
	// Version is the migration ordering number. Must be a positive whole number.
	// +kubebuilder:validation:Minimum=1
	Version int64 `json:"version"`
	// Image is the container image used for the migration Job.
	Image string `json:"image"`
	// Steps holds the up and down arguments passed to the image.
	Steps MigrationSteps `json:"steps"`
	// +optional
	// +kubebuilder:default=2
	BackoffLimit int32 `json:"backoffLimit,omitempty"`
	// +optional
	// +kubebuilder:default=600
	ActiveDeadlineSeconds int64 `json:"activeDeadlineSeconds,omitempty"`
	// +optional
	// +kubebuilder:validation:Enum=Automatic;Manual
	// +kubebuilder:default=Manual
	RollbackPolicy RollbackPolicy `json:"rollbackPolicy,omitempty"`
	// +optional
	Quiesce QuiesceSpec `json:"quiesce,omitempty"`
	// MaxFailures stops the controller from creating new runs once this many runs have
	// failed. Zero means unlimited. Runs already in progress are never stopped by this.
	// +optional
	MaxFailures int32 `json:"maxFailures,omitempty"`
	// MaxConcurrentRuns caps how many runs of this migration are in progress at once,
	// so the fan-out over many databases does not all hit one MongoDB together.
	// Zero means unlimited.
	// +optional
	// +kubebuilder:default=10
	// +kubebuilder:validation:Minimum=0
	MaxConcurrentRuns int32 `json:"maxConcurrentRuns,omitempty"`
}

// SchemaMigrationRunRef is a pointer to one child run and its last observed phase.
type SchemaMigrationRunRef struct {
	Name         string `json:"name"`
	TargetName   string `json:"targetName"`
	DatabaseName string `json:"databaseName"`
	Phase        string `json:"phase"`
}

// SchemaMigrationStatus aggregates the phases of every child SchemaMigrationRun.
type SchemaMigrationStatus struct {
	// +optional
	Total int32 `json:"total,omitempty"`
	// +optional
	Succeeded int32 `json:"succeeded,omitempty"`
	// +optional
	Failed int32 `json:"failed,omitempty"`
	// +optional
	Pending int32 `json:"pending,omitempty"`
	// +optional
	RollingBack int32 `json:"rollingBack,omitempty"`
	// +optional
	RunRefs []SchemaMigrationRunRef `json:"runRefs,omitempty"`
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty" patchStrategy:"merge" patchMergeKey:"type"`
}

// SchemaMigration states one versioned, reversible migration and fans it out across
// every MongoDBTarget matched by TargetSelector.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Version",type=integer,JSONPath=".spec.version"
// +kubebuilder:printcolumn:name="Total",type=integer,JSONPath=".status.total"
// +kubebuilder:printcolumn:name="Succeeded",type=integer,JSONPath=".status.succeeded"
// +kubebuilder:printcolumn:name="Failed",type=integer,JSONPath=".status.failed"
type SchemaMigration struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   SchemaMigrationSpec   `json:"spec,omitempty"`
	Status SchemaMigrationStatus `json:"status,omitempty"`
}

// SchemaMigrationList contains a list of SchemaMigration.
// +kubebuilder:object:root=true
type SchemaMigrationList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []SchemaMigration `json:"items"`
}

func init() {
	SchemeBuilder.Register(&SchemaMigration{}, &SchemaMigrationList{})
}
