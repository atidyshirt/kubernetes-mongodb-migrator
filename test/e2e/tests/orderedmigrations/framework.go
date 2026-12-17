package orderedmigrations

import "github.com/onsi/ginkgo/v2"

// E2EDescribe annotates the test with a label, mirroring devspace's
// per-package DevSpaceDescribe wrapper.
func E2EDescribe(text string, body func()) bool {
	return ginkgo.Describe("[ordered-migrations] "+text, body)
}
