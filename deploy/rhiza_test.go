//go:build rhizadeploy

package deploy

import (
	"os"
	"os/exec"
	"testing"

	op "github.com/mrchypark/rhiza/pkg/operator"
)

func TestEmbeddedGuard(t *testing.T) {
	f, err := os.Open("rhiza-managed/runtime.example.json")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	p, err := op.DecodeV1Alpha2RuntimeProfile(f)
	if err != nil {
		t.Fatal(err)
	}
	data, err := exec.Command("yq", "-o=json", "rhiza-managed/compos.example.yaml").Output()
	if err != nil {
		t.Fatal(err)
	}
	c, err := op.DecodeV1Alpha2Cluster(data)
	if err != nil {
		t.Fatal(err)
	}
	if err = op.ValidateV1Alpha2Cluster(c); err != nil {
		t.Fatal(err)
	}
	ref := op.V1Alpha2ClusterRef{Name: "compos", Namespace: "replace-me", UID: "test-uid"}
	if _, err = op.V1Alpha2ManagedSQLPodSpec(ref, p, c.Spec.Workload.PodTemplate.Spec.Containers, c.Spec.RuntimeProfileRef.Key); err != nil {
		t.Fatal(err)
	}
}
