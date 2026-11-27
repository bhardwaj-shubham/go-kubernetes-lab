package main

import (
	"context"
	"fmt"
	"os"

	v1alpha1 "go-kubernetes-lab/api/v1alpha1"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func main() {
	scheme := runtime.NewScheme()

	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(v1alpha1.AddToScheme(scheme))

	cfg := ctrl.GetConfigOrDie()

	k8sClient, err := client.New(cfg, client.Options{
		Scheme: scheme,
	})
	if err != nil {
		panic(fmt.Errorf("create client: %w", err))
	}

	var app v1alpha1.Application

	err = k8sClient.Get(
		context.Background(),
		types.NamespacedName{
			Namespace: "default",
			Name:      "payments",
		},
		&app,
	)
	if err != nil {
		fmt.Fprintf(os.Stderr, "get application: %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("Name: %s\n", app.Name)
	fmt.Printf("Namespace: %s\n", app.Namespace)
	fmt.Printf("Image: %s\n", app.Spec.Image)

	if app.Spec.Replicas != nil {
		fmt.Printf("Desired replicas: %d\n", *app.Spec.Replicas)
	} else {
		fmt.Println("Desired replicas: unset")
	}
}
