package controller

import (
	"encoding/json"
	"strings"
	"testing"

	mongodbv1alpha1 "github.com/jordanp/mongodb-operator/api/v1alpha1"
)

// The CRD defaults `required` to true, so a dropped false comes back as true.
func TestQuiesceRequired_FalseSurvivesSerialization(t *testing.T) {
	for _, spec := range []any{mongodbv1alpha1.QuiesceSpec{}, mongodbv1alpha1.RunQuiesceSpec{}} {
		raw, err := json.Marshal(spec)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(raw), `"required":false`) {
			t.Fatalf("%T serializes as %s, without required", spec, raw)
		}
	}
}

func TestClearRequestMutator_ClearsEveryPausedState(t *testing.T) {
	for _, state := range []mongodbv1alpha1.ReadonlyState{
		mongodbv1alpha1.ReadonlyStateSignalSent, mongodbv1alpha1.ReadonlyStateAcked, mongodbv1alpha1.ReadonlyStateAckTimeout,
	} {
		if got := clearRequestMutator(state); got != mongodbv1alpha1.ReadonlyStateClearSignalSent {
			t.Fatalf("clearRequestMutator(%s) = %s", state, got)
		}
	}
	if got := clearRequestMutator(mongodbv1alpha1.ReadonlyStateClear); got != mongodbv1alpha1.ReadonlyStateClear {
		t.Fatalf("clearRequestMutator(Clear) = %s", got)
	}
}
