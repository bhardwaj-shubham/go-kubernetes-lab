package main

import (
	"context"
	"testing"

	appv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func TestReconcileCreatesConfigMapWhenMissing(t *testing.T) {
	scheme := runtime.NewScheme()

	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatalf("register Kubernetes APIs: %v", err)
	}

	deployment := &appv1.Deployment{
		Name:      "web",
		Namespace: "controller-lab",
		UID:       types.UID("deployment-uid"),
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(deployment).
		Build()

	reconciler := &DeploymentReconciler{
		Client: fakeClient,
		Scheme: scheme,
	}

	req := reconcile.Request{
		Namespace: "controller-lab",
		Name:      "web",
	}

	_, err := reconciler.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("reconcile failed: %v", err)
	}

	var configMap corev1.ConfigMap

	err = fakeClient.Get(
		context.Background(),
		types.NamespacedName{
			Namespace: "controller-lab",
			Name:      "web-config",
		},
		&configMap,
	)
	if err != nil {
		t.Fatalf("expected ConfigMap to be created: %v", err)
	}

	if configMap.Data["APP_NAME"] != "web" {
		t.Fatalf("expected APP_NAME=web, got %q", configMap.Data["APP_NAME"])
	}

	owner := metav1.GetControllerOf(&configMap)

	if owner == nil {
		t.Fatal("expected ConfigMap to have a controller owner")
	}

	if owner.UID != deployment.UID {
		t.Fatalf("expected owner UID %q, got %q", deployment.UID, owner.UID)
	}
}

func TestReconcileDoesNotAdoptUnownedConfigMap(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	deployment := &appv1.Deployment{
		Name:      "web",
		Namespace: "controller-lab",
		UID:       types.UID("deployment-uid"),
	}

	configMap := &corev1.ConfigMap{
		Name:      "web-config",
		Namespace: "controller-lab",
		Data: map[string]string{
			"APP_NAME": "externally-managed",
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(deployment, configMap).
		Build()

	reconciler := &DeploymentReconciler{
		Client: fakeClient,
		Scheme: scheme,
	}

	req := reconcile.Request{
		Namespace: "controller-lab",
		Name:      "web",
	}

	_, err := reconciler.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("Reconcile() returned unexpected error: %v", err)
	}

	var actual corev1.ConfigMap
	err = fakeClient.Get(
		context.Background(),
		types.NamespacedName{
			Namespace: "controller-lab",
			Name:      "web-config",
		},
		&actual,
	)

	if err != nil {
		t.Fatalf("failed to get ConfigMap: %v", err)
	}

	if actual.Data["APP_NAME"] != "externally-managed" {
		t.Fatalf("unowned ConfigMap was modified: APP_NAME = %q", actual.Data["APP_NAME"])
	}

	if metav1.GetControllerOf(&actual) != nil {
		t.Fatal("controller unexpectedly adopted the unowned ConfigMap")
	}
}

func TestReconcileDoesNotTakeOverForeignOwnedConfigMap(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	deployment := &appv1.Deployment{
		Name:      "web",
		Namespace: "controller-lab",
		UID:       types.UID("deployment-uid"),
	}

	controller := true
	foreignOwner := metav1.OwnerReference{
		APIVersion: appv1.SchemeGroupVersion.String(),
		Kind:       "Deployment",
		Name:       "another-app",
		UID:        types.UID("another-deployment-uid"),
		Controller: &controller,
	}

	configMap := &corev1.ConfigMap{
		Name:            "web-config",
		Namespace:       "controller-lab",
		OwnerReferences: []metav1.OwnerReference{foreignOwner},
		Data: map[string]string{
			"APP_NAME": "another-app",
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(deployment, configMap).
		Build()

	reconciler := &DeploymentReconciler{
		Client: fakeClient,
		Scheme: scheme,
	}

	req := reconcile.Request{
		Namespace: "controller-lab",
		Name:      "web",
	}

	_, err := reconciler.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("Reconcile() returned unexpected error: %v", err)
	}

	var actual corev1.ConfigMap
	err = fakeClient.Get(
		context.Background(),
		types.NamespacedName{
			Namespace: "controller-lab",
			Name:      "web-config",
		},
		&actual,
	)

	if err != nil {
		t.Fatalf("failed to get ConfigMap: %v", err)
	}

	if actual.Data["APP_NAME"] != "another-app" {
		t.Fatalf("foreign-owned ConfigMap was modified: APP_NAME = %q", actual.Data["APP_NAME"])
	}

	owner := metav1.GetControllerOf(&actual)
	if owner == nil {
		t.Fatal("foreign controller owner reference was removed")
	}
	if owner.UID != foreignOwner.UID {
		t.Fatalf("foreign owner changed: got UID %q, want %q", owner.UID, foreignOwner.UID)
	}
}

func TestReconcileCorrectsDriftAndPreservesUnmanagedData(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	deployment := &appv1.Deployment{
		Name:      "web",
		Namespace: "controller-lab",
		UID:       types.UID("deployment-uid"),
	}

	controller := true
	owner := metav1.OwnerReference{
		APIVersion: appv1.SchemeGroupVersion.String(),
		Kind:       "Deployment",
		Name:       deployment.Name,
		UID:        deployment.UID,
		Controller: &controller,
	}

	configMap := &corev1.ConfigMap{
		Name:            "web-config",
		Namespace:       "controller-lab",
		OwnerReferences: []metav1.OwnerReference{owner},
		Data: map[string]string{
			"APP_NAME": "wrong-name",
			"APP_ENV":  "production",
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(deployment, configMap).
		Build()

	reconciler := &DeploymentReconciler{
		Client: fakeClient,
		Scheme: scheme,
	}

	req := reconcile.Request{
		Namespace: "controller-lab",
		Name:      "web",
	}

	_, err := reconciler.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("Reconcile() returned unexpected error: %v", err)
	}

	var actual corev1.ConfigMap
	err = fakeClient.Get(
		context.Background(),
		types.NamespacedName{
			Namespace: "controller-lab",
			Name:      "web-config",
		},
		&actual,
	)

	if err != nil {
		t.Fatalf("failed to get ConfigMap: %v", err)
	}

	if got := actual.Data["APP_NAME"]; got != "web" {
		t.Errorf("APP_NAME = %q, want %q", got, "web")
	}

	if got := actual.Data["APP_ENV"]; got != "production" {
		t.Errorf("APP_ENV = %q, want %q", got, "production")
	}

	actualOwner := metav1.GetControllerOf(&actual)
	if actualOwner == nil || actualOwner.UID != deployment.UID {
		t.Fatalf("controller owner was not preserved: got %#v", actualOwner)
	}
}

type countClient struct {
	client.Client
	patchCalls int
}

func (c *countClient) Patch(
	ctx context.Context,
	obj client.Object,
	patch client.Patch,
	opts ...client.PatchOption,
) error {
	c.patchCalls++
	return c.Client.Patch(ctx, obj, patch, opts...)
}

func TestReconcileDoesNotPatchWhenConfigMapIsAlreadyCorrect(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	deployment := &appv1.Deployment{
		Name:      "web",
		Namespace: "controller-lab",
		UID:       types.UID("deployment-uid"),
	}

	controller := true
	owner := metav1.OwnerReference{
		APIVersion: appv1.SchemeGroupVersion.String(),
		Kind:       "Deployment",
		Name:       deployment.Name,
		UID:        deployment.UID,
		Controller: &controller,
	}

	configMap := &corev1.ConfigMap{
		Name:            "web-config",
		Namespace:       "controller-lab",
		OwnerReferences: []metav1.OwnerReference{owner},
		Data: map[string]string{
			"APP_NAME": "web",
			"APP_ENV":  "production",
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(deployment, configMap).
		Build()

	countedClient := &countClient{
		Client: fakeClient,
	}

	reconciler := &DeploymentReconciler{
		Client: countedClient,
		Scheme: scheme,
	}

	req := reconcile.Request{
		Namespace: "controller-lab",
		Name:      "web",
	}

	_, err := reconciler.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("Reconcile() returned unexpected error: %v", err)
	}

	if countedClient.patchCalls != 0 {
		t.Fatalf("expected no patch call, but got %d", countedClient.patchCalls)
	}

	var actual corev1.ConfigMap
	err = fakeClient.Get(
		context.Background(),
		types.NamespacedName{
			Namespace: "controller-lab",
			Name:      "web-config",
		},
		&actual,
	)

	if err != nil {
		t.Fatalf("failed to get ConfigMap: %v", err)
	}

	if got := actual.Data["APP_NAME"]; got != "web" {
		t.Errorf("APP_NAME = %q, want %q", got, "web")
	}

	if got := actual.Data["APP_ENV"]; got != "production" {
		t.Errorf("APP_ENV = %q, want %q", got, "production")
	}

	actualOwner := metav1.GetControllerOf(&actual)
	if actualOwner == nil || actualOwner.UID != deployment.UID {
		t.Fatalf("controller owner was not preserved: got %#v", actualOwner)
	}
}
