package controller

import (
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
)

// labelsFromMap adapts a plain label map for use with a labels.Selector.
func labelsFromMap(m map[string]string) labels.Labels {
	return labels.Set(m)
}

// setCondition records a condition on the given slice, preserving LastTransitionTime
// when the status has not changed. Returns true if the slice was modified, so
// callers can avoid writing a status update when nothing actually changed.
func setCondition(conditions *[]metav1.Condition, condType string, isTrue bool, reason, message string) bool {
	status := metav1.ConditionFalse
	if isTrue {
		status = metav1.ConditionTrue
	}
	return apimeta.SetStatusCondition(conditions, metav1.Condition{
		Type:    condType,
		Status:  status,
		Reason:  reason,
		Message: message,
	})
}

const (
	// LabelSchemaMigration names the parent SchemaMigration on a SchemaMigrationRun.
	LabelSchemaMigration = "mongodb.example.com/schema-migration"
	// LabelTarget names the MongoDBTarget a SchemaMigrationRun or Job applies to.
	LabelTarget = "mongodb.example.com/target"
	// LabelSchemaMigrationRun names the parent SchemaMigrationRun on a Job.
	LabelSchemaMigrationRun = "mongodb.example.com/schema-migration-run"
	// LabelDirection marks a migration Job as the up or down step.
	LabelDirection = "mongodb.example.com/direction"
)
