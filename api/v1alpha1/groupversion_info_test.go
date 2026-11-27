package v1alpha1

import (
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
)

func TestAddToScheme(t *testing.T) {
	scheme := runtime.NewScheme()

	if err := AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme() error = %v", err)
	}

	tests := []struct {
		name string
		obj  runtime.Object
	}{
		{
			name: "Application",
			obj:  &Application{},
		},
		{
			name: "ApplicationList",
			obj:  &ApplicationList{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gvks, _, err := scheme.ObjectKinds(tt.obj)
			if err != nil {
				t.Fatalf("ObjectKinds() error = %v", err)
			}

			found := false
			for _, gvk := range gvks {
				if gvk == GroupVersion.WithKind(tt.name) {
					found = true
					break
				}
			}

			if !found {
				t.Fatalf("%s was not registered; got GVKs: %v", tt.name, gvks)
			}
		})
	}
}
