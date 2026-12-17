package controller

import "testing"

// Regression coverage for a real bug a live-cluster validation run caught:
// Mongo database names commonly contain uppercase letters (e.g. a
// camelCase or PascalCase tenant naming convention), but Kubernetes object
// names must be lowercase RFC 1123 - runNameFor must never pass a raw
// database name straight through into an object name.
func TestRunNameFor_SanitizesUppercaseDatabaseNames(t *testing.T) {
	got := runNameFor("add-index-v1", "customer-dbs", "customerA-db")
	want := "add-index-v1-customer-dbs-customera-db"
	if got != want {
		t.Fatalf("runNameFor() = %q, want %q", got, want)
	}
}

func TestRunNameFor_IsDeterministicAndDistinctPerDatabase(t *testing.T) {
	a := runNameFor("m", "t", "customerA-db")
	b := runNameFor("m", "t", "customerB-db")
	if a == b {
		t.Fatalf("expected distinct names for distinct databases, both got %q", a)
	}
	if runNameFor("m", "t", "customerA-db") != a {
		t.Fatalf("runNameFor is not deterministic for the same input")
	}
}
