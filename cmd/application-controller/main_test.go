package main

import (
	"context"
	"testing"

	v1alpha1 "go-kubernetes-lab/api/v1alpha1"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	controllerruntime "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestBuildDeployment(t *testing.T) {
	replicas := int32(3)

	application := &v1alpha1.Application{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "payments",
			Namespace: "default",
		},
		Spec: v1alpha1.ApplicationSpec{
			Replicas: &replicas,
			Image:    "payments:v1",
			Resources: v1alpha1.ApplicationResources{
				CPU:    "500m",
				Memory: "256Mi",
			},
		},
	}

	deployment, err := buildDeployment(application)
	if err != nil {
		t.Fatalf("buildDeployment() error = %v", err)
	}

	if deployment.Name != "payments" {
		t.Fatalf("expected name payments, got %s", deployment.Name)
	}

	if deployment.Spec.Replicas == nil {
		t.Fatal("expected replicas to be set")
	}

	if *deployment.Spec.Replicas != 3 {
		t.Fatalf("expected 3 replicas, got %d", *deployment.Spec.Replicas)
	}

	if deployment.Spec.Template.Spec.Containers[0].Image != "payments:v1" {
		t.Fatalf("unexpected container image")
	}

	container := deployment.Spec.Template.Spec.Containers[0]

	if container.Resources.Requests.Cpu().String() != "500m" {
		t.Fatalf("unexpected CPU request: %s", container.Resources.Requests.Cpu())
	}

	if container.Resources.Requests.Memory().String() != "256Mi" {
		t.Fatalf("unexpected Memory request: %s", container.Resources.Requests.Memory())
	}

	if deployment.Spec.Selector.MatchLabels["app"] != "payments" {
		t.Fatalf("unexpected Deployment selector")
	}

	if deployment.Spec.Template.Labels["app"] != "payments" {
		t.Fatalf("unexpected Pod template labels")
	}

	_ = corev1.ResourceCPU
}

func TestBuildDeploymentRejectsInvalidResourceQuantities(t *testing.T) {
	tests := []struct {
		name   string
		cpu    string
		memory string
	}{
		{
			name:   "invalid CPU quantity",
			cpu:    "invalid-cpu",
			memory: "256Mi",
		},
		{
			name:   "invalid memory quantity",
			cpu:    "500m",
			memory: "invalid-memory",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			application := &v1alpha1.Application{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "payments",
					Namespace: "default",
				},
				Spec: v1alpha1.ApplicationSpec{
					Image: "payments:v1",
					Resources: v1alpha1.ApplicationResources{
						CPU:    tt.cpu,
						Memory: tt.memory,
					},
				},
			}

			deployment, err := buildDeployment(application)

			if err == nil {
				t.Fatal("expected an error for invalid resource quantity")
			}

			if deployment != nil {
				t.Fatal("expected nil Deployment for invalid resource quantity")
			}
		})
	}
}

func TestReconcileCreatesDeployment(t *testing.T) {
	scheme := runtime.NewScheme()

	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	replicas := int32(3)

	application := &v1alpha1.Application{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "payments",
			Namespace: "default",
			UID:       types.UID("application-uid"),
		},
		Spec: v1alpha1.ApplicationSpec{
			Replicas: &replicas,
			Image:    "payments:v1",
			Resources: v1alpha1.ApplicationResources{
				CPU:    "500m",
				Memory: "256Mi",
			},
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(application).
		Build()

	reconciler := &ApplicationReconciler{
		Client: fakeClient,
		Scheme: scheme,
	}

	// 1st Reconciliation
	_, err := reconciler.Reconcile(
		context.Background(),
		controllerruntime.Request{
			NamespacedName: types.NamespacedName{
				Namespace: "default",
				Name:      "payments",
			},
		},
	)
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	// assertion checks func
	assertDeployment := func() {
		t.Helper()

		var deployment appsv1.Deployment

		err := fakeClient.Get(
			context.Background(),
			types.NamespacedName{
				Namespace: "default",
				Name:      "payments",
			},
			&deployment,
		)
		if err != nil {
			t.Fatalf("expected Deployment: %v", err)
		}

		if deployment.Spec.Replicas == nil || *deployment.Spec.Replicas != 3 {
			t.Errorf("expected 3 replicas")
		}

		if deployment.Spec.Template.Spec.Containers[0].Image != "payments:v1" {
			t.Errorf("unexpected image")
		}

		if len(deployment.OwnerReferences) != 1 {
			t.Fatalf("expected 1 owner reference")
		}

		owner := deployment.OwnerReferences[0]

		if owner.UID != application.UID {
			t.Errorf("unexpected owner UID %q", owner.UID)
		}

		if owner.Kind != "Application" {
			t.Errorf("expected owner kind Application, got %q", owner.Kind)
		}

		if owner.Controller == nil || !*owner.Controller {
			t.Error("expected Application to be the controller owner")
		}
	}

	assertDeployment()

	// Simulate manual modification of the Deployment
	var deployment appsv1.Deployment

	err = fakeClient.Get(
		context.Background(),
		types.NamespacedName{
			Namespace: "default",
			Name:      "payments",
		},
		&deployment,
	)
	if err != nil {
		t.Fatal(err)
	}

	// Add annotation to validate reconciliation does not affect it.
	deployment.Annotations = map[string]string{
		"monitoring": "enabled",
	}

	// Add a sidecar to verify it survives reconciliation.
	deployment.Spec.Template.Spec.Containers = append(
		deployment.Spec.Template.Spec.Containers,
		corev1.Container{
			Name:  "monitoring-agent",
			Image: "monitoring:v1",
		},
	)

	// Introduce drift.
	driftedReplicas := int32(5)
	deployment.Spec.Replicas = &driftedReplicas
	deployment.Spec.Template.Spec.Containers[0].Image = "payments:v3"

	if err := fakeClient.Update(context.Background(), &deployment); err != nil {
		t.Fatal(err)
	}

	// 2nd Reconciliation
	_, err = reconciler.Reconcile(
		context.Background(),
		controllerruntime.Request{
			NamespacedName: types.NamespacedName{
				Namespace: "default",
				Name:      "payments",
			},
		},
	)
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	var actualDeployment appsv1.Deployment

	err = fakeClient.Get(
		context.Background(),
		types.NamespacedName{
			Namespace: "default",
			Name:      "payments",
		},
		&actualDeployment,
	)
	if err != nil {
		t.Fatal(err)
	}

	if actualDeployment.Spec.Replicas == nil {
		t.Fatal("expected 3 replicas, got no replicas")
	}

	if *actualDeployment.Spec.Replicas != int32(3) {
		t.Fatalf(
			"expected 3 replicas after reconciliation, got %v",
			*actualDeployment.Spec.Replicas,
		)
	}

	if actualDeployment.Spec.Template.Spec.Containers[0].Image != application.Spec.Image {
		t.Fatalf(
			"expected image %s, got %s",
			application.Spec.Image,
			actualDeployment.Spec.Template.Spec.Containers[0].Image,
		)
	}

	// verifying annotation
	if actualDeployment.Annotations["monitoring"] != "enabled" {
		t.Fatal("expected monitoring annotation to be preserved")
	}

	containers := actualDeployment.Spec.Template.Spec.Containers

	if len(containers) != 2 {
		t.Fatalf("expected 2 containers, got %d", len(containers))
	}

	var sidecar *corev1.Container

	for i := range containers {
		if containers[i].Name == "monitoring-agent" {
			sidecar = &containers[i]
			break
		}
	}

	if sidecar == nil {
		t.Fatal("expected monitoring-agent sidecar to be preserved")
	}

	if sidecar.Image != "monitoring:v1" {
		t.Errorf(
			"expected sidecar image monitoring:v1, got %s",
			sidecar.Image,
		)
	}
}

type countingClient struct {
	client.Client
	patchCalls int
}

func (c *countingClient) Patch(
	ctx context.Context,
	obj client.Object,
	patch client.Patch,
	opts ...client.PatchOption,
) error {
	c.patchCalls++
	return c.Client.Patch(ctx, obj, patch, opts...)
}

func TestReconcileDoesNotPatchWhenDeploymentIsInDesiredState(t *testing.T) {
	scheme := runtime.NewScheme()

	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	replicas := int32(3)

	application := &v1alpha1.Application{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "payments",
			Namespace: "default",
			UID:       types.UID("application-uid"),
		},
		Spec: v1alpha1.ApplicationSpec{
			Replicas: &replicas,
			Image:    "payments:v1",
			Resources: v1alpha1.ApplicationResources{
				CPU:    "500m",
				Memory: "256Mi",
			},
		},
	}

	deployment, err := buildDeployment(application)
	if err != nil {
		t.Fatalf("buildDeployment() error = %v", err)
	}

	if err := controllerruntime.SetControllerReference(
		application,
		deployment,
		scheme,
	); err != nil {
		t.Fatal(err)
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(application, deployment).
		Build()

	counting := &countingClient{
		Client: fakeClient,
	}

	reconciler := &ApplicationReconciler{
		Client: counting,
		Scheme: scheme,
	}

	// 1st Reconciliation
	_, err = reconciler.Reconcile(
		context.Background(),
		controllerruntime.Request{
			NamespacedName: types.NamespacedName{
				Namespace: "default",
				Name:      "payments",
			},
		},
	)
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	// assertion checks func
	var fetchedDeployment appsv1.Deployment

	err = fakeClient.Get(
		context.Background(),
		types.NamespacedName{
			Namespace: "default",
			Name:      "payments",
		},
		&fetchedDeployment,
	)
	if err != nil {
		t.Fatalf("expected Deployment: %v", err)
	}

	if counting.patchCalls != 0 {
		t.Fatalf(
			"expected 0 patch calls, got %d",
			counting.patchCalls,
		)
	}

	if fetchedDeployment.Spec.Replicas == nil || *fetchedDeployment.Spec.Replicas != 3 {
		t.Errorf("expected 3 replicas")
	}

	if fetchedDeployment.Spec.Template.Spec.Containers[0].Image != "payments:v1" {
		t.Errorf("unexpected image")
	}

	if len(fetchedDeployment.OwnerReferences) != 1 {
		t.Fatalf("expected 1 owner reference")
	}

	owner := fetchedDeployment.OwnerReferences[0]

	if owner.UID != application.UID {
		t.Errorf("unexpected owner UID %q", owner.UID)
	}

	if owner.Kind != "Application" {
		t.Errorf("expected owner kind Application, got %q", owner.Kind)
	}

	if owner.Controller == nil || !*owner.Controller {
		t.Error("expected Application to be the controller owner")
	}
}

func TestReconcileCorrectsResourceRequestDrift(t *testing.T) {
	scheme := runtime.NewScheme()

	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	replicas := int32(3)

	application := &v1alpha1.Application{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "payments",
			Namespace: "default",
			UID:       types.UID("application-uid"),
		},
		Spec: v1alpha1.ApplicationSpec{
			Replicas: &replicas,
			Image:    "payments:v1",
			Resources: v1alpha1.ApplicationResources{
				CPU:    "500m",
				Memory: "256Mi",
			},
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(application).
		Build()

	reconciler := &ApplicationReconciler{
		Client: fakeClient,
		Scheme: scheme,
	}

	// 1st Reconciliation
	_, err := reconciler.Reconcile(
		context.Background(),
		controllerruntime.Request{
			NamespacedName: types.NamespacedName{
				Namespace: "default",
				Name:      "payments",
			},
		},
	)
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	// assertion checks func
	assertDeployment := func() {
		t.Helper()

		var deployment appsv1.Deployment

		err := fakeClient.Get(
			context.Background(),
			types.NamespacedName{
				Namespace: "default",
				Name:      "payments",
			},
			&deployment,
		)
		if err != nil {
			t.Fatalf("expected Deployment: %v", err)
		}

		if deployment.Spec.Replicas == nil || *deployment.Spec.Replicas != 3 {
			t.Errorf("expected 3 replicas")
		}

		if deployment.Spec.Template.Spec.Containers[0].Image != "payments:v1" {
			t.Errorf("unexpected image")
		}

		if len(deployment.OwnerReferences) != 1 {
			t.Fatalf("expected 1 owner reference")
		}

		owner := deployment.OwnerReferences[0]

		if owner.UID != application.UID {
			t.Errorf("unexpected owner UID %q", owner.UID)
		}

		if owner.Kind != "Application" {
			t.Errorf("expected owner kind Application, got %q", owner.Kind)
		}

		if owner.Controller == nil || !*owner.Controller {
			t.Error("expected Application to be the controller owner")
		}
	}

	assertDeployment()

	// Simulate manual modification of the Deployment
	var deployment appsv1.Deployment

	err = fakeClient.Get(
		context.Background(),
		types.NamespacedName{
			Namespace: "default",
			Name:      "payments",
		},
		&deployment,
	)
	if err != nil {
		t.Fatal(err)
	}

	// Add annotation to validate reconciliation does not affect it.
	deployment.Annotations = map[string]string{
		"monitoring": "enabled",
	}

	// Add a sidecar to verify it survives reconciliation.
	deployment.Spec.Template.Spec.Containers = append(
		deployment.Spec.Template.Spec.Containers,
		corev1.Container{
			Name:  "monitoring-agent",
			Image: "monitoring:v1",
		},
	)

	// Introduce drift.
	driftedReplicas := int32(5)
	deployment.Spec.Replicas = &driftedReplicas
	deployment.Spec.Template.Spec.Containers[0].Image = "payments:v3"

	deployment.Spec.Template.Spec.Containers[0].Resources.Requests[corev1.ResourceCPU] = resource.MustParse("250m")
	deployment.Spec.Template.Spec.Containers[0].Resources.Requests[corev1.ResourceMemory] = resource.MustParse("128Mi")
	deployment.Spec.Template.Spec.Containers[0].Resources.Requests[corev1.ResourceEphemeralStorage] = resource.MustParse("1Gi")

	if err := fakeClient.Update(context.Background(), &deployment); err != nil {
		t.Fatal(err)
	}

	// 2nd Reconciliation
	_, err = reconciler.Reconcile(
		context.Background(),
		controllerruntime.Request{
			NamespacedName: types.NamespacedName{
				Namespace: "default",
				Name:      "payments",
			},
		},
	)
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	var actualDeployment appsv1.Deployment

	err = fakeClient.Get(
		context.Background(),
		types.NamespacedName{
			Namespace: "default",
			Name:      "payments",
		},
		&actualDeployment,
	)
	if err != nil {
		t.Fatal(err)
	}

	if actualDeployment.Spec.Replicas == nil {
		t.Fatal("expected 3 replicas, got no replicas")
	}

	if *actualDeployment.Spec.Replicas != int32(3) {
		t.Fatalf(
			"expected 3 replicas after reconciliation, got %v",
			*actualDeployment.Spec.Replicas,
		)
	}

	if actualDeployment.Spec.Template.Spec.Containers[0].Image != application.Spec.Image {
		t.Fatalf(
			"expected image %s, got %s",
			application.Spec.Image,
			actualDeployment.Spec.Template.Spec.Containers[0].Image,
		)
	}

	// verifying annotation
	if actualDeployment.Annotations["monitoring"] != "enabled" {
		t.Fatal("expected monitoring annotation to be preserved")
	}

	containers := actualDeployment.Spec.Template.Spec.Containers

	if len(containers) != 2 {
		t.Fatalf("expected 2 containers, got %d", len(containers))
	}

	var sidecar *corev1.Container

	for i := range containers {
		if containers[i].Name == "monitoring-agent" {
			sidecar = &containers[i]
			break
		}
	}

	if sidecar == nil {
		t.Fatal("expected monitoring-agent sidecar to be preserved")
	}

	if sidecar.Image != "monitoring:v1" {
		t.Errorf(
			"expected sidecar image monitoring:v1, got %s",
			sidecar.Image,
		)
	}

	requests := actualDeployment.Spec.Template.Spec.Containers[0].Resources.Requests

	expectedCPU := resource.MustParse("500m")
	actualCPU, cpuFound := requests[corev1.ResourceCPU]

	if !cpuFound || actualCPU.Cmp(expectedCPU) != 0 {
		t.Errorf("expected CPU request 500m, got %v", actualCPU)
	}

	expectedMemory := resource.MustParse("256Mi")
	actualMemory, memoryFound := requests[corev1.ResourceMemory]

	if !memoryFound || actualMemory.Cmp(expectedMemory) != 0 {
		t.Errorf("expected memory request 256Mi, got %v", actualMemory)
	}

	expectedStorage := resource.MustParse("1Gi")
	actualStorage, storageFound := requests[corev1.ResourceEphemeralStorage]

	if !storageFound || actualStorage.Cmp(expectedStorage) != 0 {
		t.Errorf("expected ephemeral storage request 1Gi, got %v", actualStorage)
	}
}

func TestReconcileRejectsUnownedDeployment(t *testing.T) {
	scheme := runtime.NewScheme()

	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	replicas := int32(3)

	application := &v1alpha1.Application{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "payments",
			Namespace: "default",
			UID:       types.UID("application-uid"),
		},
		Spec: v1alpha1.ApplicationSpec{
			Replicas: &replicas,
			Image:    "payments:v1",
			Resources: v1alpha1.ApplicationResources{
				CPU:    "500m",
				Memory: "256Mi",
			},
		},
	}

	// Deliberately create a Deployment without an owner reference.
	deployment, err := buildDeployment(application)
	if err != nil {
		t.Fatalf("buildDeployment() error = %v", err)
	}

	deployment.Spec.Template.Spec.Containers[0].Image = "other:v1"

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(application, deployment).
		Build()

	reconciler := &ApplicationReconciler{
		Client: fakeClient,
		Scheme: scheme,
	}

	_, err = reconciler.Reconcile(
		context.Background(),
		controllerruntime.Request{
			NamespacedName: types.NamespacedName{
				Namespace: "default",
				Name:      "payments",
			},
		},
	)

	if err == nil {
		t.Fatal("expected error for unowned Deployment")
	}

	var fetched appsv1.Deployment

	if err := fakeClient.Get(
		context.Background(),
		types.NamespacedName{
			Namespace: "default",
			Name:      "payments",
		},
		&fetched,
	); err != nil {
		t.Fatal(err)
	}

	if fetched.Spec.Template.Spec.Containers[0].Image != "other:v1" {
		t.Fatal("unowned Deployment was unexpectedly modified")
	}
}

func TestReconcileRejectsDeploymentOwnedByAnotherApplication(t *testing.T) {
	scheme := runtime.NewScheme()

	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	replicas := int32(3)

	application := &v1alpha1.Application{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "payments",
			Namespace: "default",
			UID:       types.UID("application-uid"),
		},
		Spec: v1alpha1.ApplicationSpec{
			Replicas: &replicas,
			Image:    "payments:v1",
			Resources: v1alpha1.ApplicationResources{
				CPU:    "500m",
				Memory: "256Mi",
			},
		},
	}

	otherApplication := &v1alpha1.Application{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "other-app",
			Namespace: "default",
			UID:       types.UID("other-application-uid"),
		},
	}

	deployment, err := buildDeployment(application)
	if err != nil {
		t.Fatalf("buildDeployment() error = %v", err)
	}

	if err := controllerruntime.SetControllerReference(
		otherApplication,
		deployment,
		scheme,
	); err != nil {
		t.Fatal(err)
	}

	deployment.Spec.Template.Spec.Containers[0].Image = "other:v1"

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(application, otherApplication, deployment).
		Build()

	reconciler := &ApplicationReconciler{
		Client: fakeClient,
		Scheme: scheme,
	}

	_, err = reconciler.Reconcile(
		context.Background(),
		controllerruntime.Request{
			NamespacedName: types.NamespacedName{
				Namespace: "default",
				Name:      "payments",
			},
		},
	)

	if err == nil {
		t.Fatal("expected error for Deployment owned by another Application")
	}

	var fetched appsv1.Deployment

	if err := fakeClient.Get(
		context.Background(),
		types.NamespacedName{
			Namespace: "default",
			Name:      "payments",
		},
		&fetched,
	); err != nil {
		t.Fatal(err)
	}

	if fetched.Spec.Template.Spec.Containers[0].Image != "other:v1" {
		t.Fatal("Deployment owned by another Application was unexpectedly modified")
	}
}
