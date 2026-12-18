package controller

import (
	"strings"
	"testing"
)

// Regression coverage for a real bug a live-cluster validation run caught:
// Mongo database names commonly contain uppercase letters (e.g. a
// camelCase or PascalCase tenant naming convention), but Kubernetes object
// names must be lowercase RFC 1123 - runNameFor must never pass a raw
// database name straight through into an object name.
func TestRunNameFor_SanitizesUppercaseDatabaseNames(t *testing.T) {
	got := runNameFor("add-index-v1", "customer-dbs", "customerA-db")
	want := "add-index-v1-customer-dbs-customera-db-"
	if !strings.HasPrefix(got, want) {
		t.Fatalf("runNameFor() = %q, want prefix %q", got, want)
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

func TestRunNameFor_LeavesRoomForTheJobSuffix(t *testing.T) {
	for _, db := range []string{"0e000000-0000-4000-8000-000000000001", strings.Repeat("x", 63)} {
		got := runNameFor("feed-in-aw-plus-v1-product", "feed-in-aw-plus", db) + "-down"
		if len(got) > 63 {
			t.Fatalf("job name %q is %d characters, over the 63 a label value allows", got, len(got))
		}
	}
	a := runNameFor("feed-in-aw-plus-v1-product", "feed-in-aw-plus", "0e000000-0000-4000-8000-000000000001")
	b := runNameFor("feed-in-aw-plus-v1-product", "feed-in-aw-plus", "0e000000-0000-4000-8000-000000000002")
	if a == b {
		t.Fatalf("truncation made two databases share the run name %q", a)
	}
}

func TestRunNameFor_IsDistinctWhenSanitizedNamesMatch(t *testing.T) {
	if a, b := runNameFor("m", "t", "Org_A"), runNameFor("m", "t", "org-a"); a == b {
		t.Fatalf("Org_A and org-a share the run name %q", a)
	}
}
