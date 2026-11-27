package v1alpha1

import (
	"slices"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
)

func TestSchemeRecognizesApplication(t *testing.T) {
	scheme := runtime.NewScheme()

	if err := AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	obj := &Application{}
	gvk, _, err := scheme.ObjectKinds(obj)
	if err != nil {
		t.Fatal(err)
	}

	expected := GroupVersion.WithKind("Application")

	if slices.Contains(gvk, expected) {
		return
	}

	t.Fatalf("expected %v to be registered; got %v", expected, gvk)
}
