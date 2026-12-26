package kiri

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/mrchypark/rhiza/pkg/operator"
	"gopkg.in/yaml.v3"
)

func TestEmbeddedGuard(t *testing.T)      { checkGuard(t, "", "cluster.yaml", true) }
func TestReferenceHostGuard(t *testing.T) { checkGuard(t, "dr/", "source.yaml", false) }

func checkGuard(t *testing.T, dir, clusterFile string, embedded bool) {
	writer := "example.invalid/conductor@sha256:" + strings.Repeat("a", 64)
	initImage := "ghcr.io/mrchypark/rhiza-operator@sha256:b461e1e46e726f5f1d1d3ef043bebf3e32fd781f9c8cd00e4c68694d8f9202ab"
	if !embedded {
		writer = initImage
	}
	render := func(path string) []byte {
		b, err := os.ReadFile(dir + path)
		if err != nil {
			t.Fatal(err)
		}
		return []byte(strings.NewReplacer("IMAGE_REF", writer, "RHIZA_IMAGE", initImage, "NS_ID", "proof", "SOURCE_UID", "source").Replace(string(b)))
	}
	var fixture map[string]any
	if err := json.Unmarshal(render("runtime.json"), &fixture); err != nil {
		t.Fatal(err)
	}
	fixture["Storage"].(map[string]any)["admin_token"] = strings.Repeat("0", 64)
	runtime, err := json.Marshal(fixture)
	if err != nil {
		t.Fatal(err)
	}
	profile, err := operator.DecodeV1Alpha2RuntimeProfile(bytes.NewReader(runtime))
	if err != nil {
		t.Fatal(err)
	}
	if !profile.HasGuardProfile() || profile.GuardVersion() != operator.BeforeAckVersion || profile.WriterImage != writer || profile.InitImage != initImage {
		t.Fatal("invalid guard profile")
	}
	if embedded && (!profile.Storage.ObjStoreArchiveCompression || !profile.Storage.ObjStoreArchiveInline) {
		t.Fatal("embedded profile must enable objstore_archive_compression and objstore_archive_inline")
	}
	expectedService := "conductor"
	if !embedded {
		expectedService = "rhiza-sql"
	}
	if profile.Service != expectedService {
		t.Fatal("service name mismatch")
	}
	var cluster struct{ Spec operator.V1Alpha2ClusterSpec }
	var raw map[string]any
	if err := yaml.Unmarshal(render(clusterFile), &raw); err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(raw)
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(b, &cluster); err != nil {
		t.Fatal(err)
	}
	expectedAuto := "OFF"
	if embedded {
		expectedAuto = "A"
	}
	if cluster.Spec.AutomaticRecovery != expectedAuto || cluster.Spec.ApplicationProtocol != profile.ApplicationProtocol {
		t.Fatal("cluster profile mismatch")
	}
	containers := cluster.Spec.Workload.PodTemplate.Spec.Containers
	if len(containers) != 1 || containers[0].Image != writer {
		t.Fatal("writer mismatch")
	}
	pod, err := operator.V1Alpha2ManagedSQLPodSpec(operator.V1Alpha2ClusterRef{Name: "conductor", Namespace: "proof", UID: "source"}, profile, containers)
	if err != nil {
		t.Fatal(err)
	}
	b, err = json.Marshal(pod)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(b, []byte(`"name":"RHIZA_GENERATION_GUARD","value":"before-ack-v1"`)) {
		t.Fatal("missing guard")
	}
	var service struct {
		Metadata struct{ Name string }
		Spec     struct{ Selector map[string]string }
	}
	if err = yaml.Unmarshal(render("service.yaml"), &service); err != nil {
		t.Fatal(err)
	}
	if embedded && service.Metadata.Name != profile.Service || service.Spec.Selector["rhiza.mrchypark.dev/cluster-uid"] != "source" || service.Spec.Selector["rhiza.mrchypark.dev/generation"] != "0" {
		t.Fatal("service mismatch")
	}
}
