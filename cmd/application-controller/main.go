package main

import (
	"context"
	"fmt"

	appv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	v1alpha1 "go-kubernetes-lab/api/v1alpha1"
)

type ApplicationReconciler struct {
	Client client.Client
	Scheme *runtime.Scheme
}

func buildDeployment(application *v1alpha1.Application) (*appv1.Deployment, error) {
	replicas := int32(1)
	if application.Spec.Replicas != nil {
		replicas = *application.Spec.Replicas
	}

	cpu, err := resource.ParseQuantity(application.Spec.Resources.CPU)
	if err != nil {
		return nil, fmt.Errorf("invalid CPU request: %w", err)
	}

	memory, err := resource.ParseQuantity(application.Spec.Resources.Memory)
	if err != nil {
		return nil, fmt.Errorf("invalid Memory request: %w", err)
	}

	return &appv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      application.Name,
			Namespace: application.Namespace,
		},
		Spec: appv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					"app": application.Name,
				},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						"app": application.Name,
					},
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:  "application",
							Image: application.Spec.Image,
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{
									corev1.ResourceCPU:    cpu,
									corev1.ResourceMemory: memory,
								},
							},
						},
					},
				},
			},
		},
	}, nil
}

func (r *ApplicationReconciler) Reconcile(
	ctx context.Context,
	req ctrl.Request,
) (ctrl.Result, error) {
	var application v1alpha1.Application

	err := r.Client.Get(ctx, types.NamespacedName{
		Namespace: req.Namespace,
		Name:      req.Name,
	}, &application)

	if err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}

		return ctrl.Result{}, err
	}

	var deployment appv1.Deployment

	err = r.Client.Get(ctx, types.NamespacedName{
		Namespace: application.Namespace,
		Name:      application.Name,
	}, &deployment)

	if apierrors.IsNotFound(err) {
		deployment, buildErr := buildDeployment(&application)
		if buildErr != nil {
			return ctrl.Result{}, fmt.Errorf("build Deployment: %w", buildErr)
		}

		if err := controllerutil.SetControllerReference(
			&application,
			deployment,
			r.Scheme,
		); err != nil {
			return ctrl.Result{}, err
		}

		if err := r.Client.Create(ctx, deployment); err != nil {
			return ctrl.Result{}, err
		}

		return ctrl.Result{}, nil
	}

	if err != nil {
		return ctrl.Result{}, err
	}

	// Verify ownership before modifying the Deployment.
	owner := metav1.GetControllerOf(&deployment)

	if owner == nil {
		return ctrl.Result{}, fmt.Errorf(
			"Deployment %s/%s is not controlled by this Application",
			deployment.Namespace,
			deployment.Name,
		)
	}

	if owner.UID != application.UID {
		return ctrl.Result{}, fmt.Errorf(
			"Deployment %s/%s is controlled by another owner: %s",
			deployment.Namespace,
			deployment.Name,
			owner.Name,
		)
	}

	// checking drift
	expectedReplicasCount := int32(1)
	expectedImage := application.Spec.Image
	expectedContainerName := "application"

	base := deployment.DeepCopy()
	changed := false

	if application.Spec.Replicas != nil {
		expectedReplicasCount = *application.Spec.Replicas
	}

	actualReplicasCount := int32(1)

	if deployment.Spec.Replicas != nil {
		actualReplicasCount = *deployment.Spec.Replicas
	}

	if expectedReplicasCount != actualReplicasCount {
		deployment.Spec.Replicas = &expectedReplicasCount
		changed = true
	}

	expectedCPU, err := resource.ParseQuantity(application.Spec.Resources.CPU)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("invalid CPU request: %w", err)
	}

	expectedMemory, err := resource.ParseQuantity(application.Spec.Resources.Memory)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("invalid Memory request: %w", err)
	}

	// checking container for drift
	containerFound := false

	for i := range deployment.Spec.Template.Spec.Containers {
		container := &deployment.Spec.Template.Spec.Containers[i]

		if container.Name == expectedContainerName {
			containerFound = true

			// image
			if container.Image != expectedImage {
				container.Image = expectedImage
				changed = true
			}

			if container.Resources.Requests == nil {
				container.Resources.Requests = corev1.ResourceList{}
			}

			// cpu resource
			requests := container.Resources.Requests
			actualCPU, cpuFound := requests[corev1.ResourceCPU]

			if !cpuFound || actualCPU.Cmp(expectedCPU) != 0 {
				container.Resources.Requests[corev1.ResourceCPU] = expectedCPU
				changed = true
			}

			// memory resource
			actualMemory, memoryFound := requests[corev1.ResourceMemory]

			if !memoryFound || actualMemory.Cmp(expectedMemory) != 0 {
				container.Resources.Requests[corev1.ResourceMemory] = expectedMemory
				changed = true
			}

			break
		}
	}

	if !containerFound {
		return ctrl.Result{}, fmt.Errorf(
			"application container not found in Deployment %s/%s",
			deployment.Namespace,
			deployment.Name,
		)
	}

	if !changed {
		return ctrl.Result{}, nil
	}

	// correcting any drift
	patch := client.StrategicMergeFrom(base)

	if err := r.Client.Patch(
		ctx,
		&deployment,
		patch,
	); err != nil {
		return ctrl.Result{}, err
	}

	return ctrl.Result{}, nil
}
