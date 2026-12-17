// Package e2e is the Ginkgo entrypoint, mirroring devspace's
// e2e/e2e_suite_test.go: side-effect imports register each test package's
// specs, and TestRunE2ETests hands control to the Ginkgo runner.
//
// This suite assumes a cluster is already up, the operator is already
// deployed, and the shared MongoDB is already reachable - see
// hack/kind-e2e.sh, which bootstraps all of that and then runs
// `go test ./test/e2e/...`.
package e2e

import (
	"testing"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	_ "github.com/jordanp/mongodb-operator/test/e2e/tests/multidatabase"
	_ "github.com/jordanp/mongodb-operator/test/e2e/tests/orderedmigrations"
)

func TestRunE2ETests(t *testing.T) {
	// Silences controller-runtime's "log.SetLogger(...) was never called"
	// warning from client.New - this suite doesn't need its own logging,
	// but an unset logger otherwise prints a stack trace on first use.
	ctrl.SetLogger(zap.New(zap.WriteTo(ginkgo.GinkgoWriter)))

	gomega.RegisterFailHandler(ginkgo.Fail)
	ginkgo.RunSpecs(t, "mongodb-operator e2e suite")
}
