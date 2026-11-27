package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	log "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1alpha1 "go-kubernetes-lab/api/v1alpha1"
)

type DeploymentReconciler struct {
	Client client.Client
	Scheme *runtime.Scheme
}

func (r *DeploymentReconciler) Reconcile(
	ctx context.Context,
	req reconcile.Request,
) (reconcile.Result, error) {
	var deployment appsv1.Deployment

	err := r.Client.Get(ctx, types.NamespacedName{
		Namespace: req.Namespace,
		Name:      req.Name,
	}, &deployment)

	if err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(err)
	}

	if deployment.Namespace != "controller-lab" {
		return reconcile.Result{}, nil
	}

	var configMap corev1.ConfigMap

	err = r.Client.Get(ctx, types.NamespacedName{
		Namespace: deployment.Namespace,
		Name:      deployment.Name + "-config",
	}, &configMap)

	if apierrors.IsNotFound(err) {
		configMap = corev1.ConfigMap{
			Name:      deployment.Name + "-config",
			Namespace: deployment.Namespace,
			Data: map[string]string{
				"APP_NAME": deployment.Name,
			},
		}

		if err := controllerutil.SetControllerReference(
			&deployment,
			&configMap,
			r.Scheme,
		); err != nil {
			return reconcile.Result{}, fmt.Errorf("set controller reference: %w", err)
		}

		if err := r.Client.Create(ctx, &configMap); err != nil {
			return reconcile.Result{}, fmt.Errorf("create ConfigMap: %w", err)
		}

		fmt.Printf(
			"Created ConfigMap: %s/%s\n",
			deployment.Namespace,
			deployment.Name,
		)

		return reconcile.Result{}, nil
	}

	if err != nil {
		return reconcile.Result{}, fmt.Errorf("get ConfigMap: %w", err)
	}

	owner := metav1.GetControllerOf(&configMap)

	if owner == nil {
		log.FromContext(ctx).Info(
			"Ownership conflict; refusing to adopt ConfigMap",
			"configMap",
			types.NamespacedName{
				Namespace: configMap.Namespace,
				Name:      configMap.Name,
			},
		)

		return reconcile.Result{}, nil
	}

	if owner.UID != deployment.UID {
		log.FromContext(ctx).Info(
			"Ownership conflict; refusing to take over configMap",
			"configMap",
			types.NamespacedName{
				Namespace: configMap.Namespace,
				Name:      configMap.Name,
			},
		)

		return reconcile.Result{}, nil
	}

	// drift checking and correction
	if configMap.Data["APP_NAME"] != deployment.Name {
		before := configMap.DeepCopy()

		if configMap.Data == nil {
			configMap.Data = make(map[string]string)
		}

		configMap.Data["APP_NAME"] = deployment.Name

		if err := r.Client.Patch(
			ctx,
			&configMap,
			client.MergeFromWithOptions(
				before,
				client.MergeFromWithOptimisticLock{},
			),
		); err != nil {
			return reconcile.Result{}, fmt.Errorf("update ConfigMap: %w", err)
		}

		fmt.Printf(
			"Corrected ConfigMap: %s/%s\n",
			configMap.Namespace,
			configMap.Name,
		)
	}

	return reconcile.Result{}, nil
}

func main() {
	scheme := runtime.NewScheme()

	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(v1alpha1.AddToScheme(scheme))

	ctrl.SetLogger(zap.New(zap.UseDevMode(true)))

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme: scheme,
	})
	if err != nil {
		panic(fmt.Errorf("create manager: %w", err))
	}

	reconciler := &DeploymentReconciler{
		Client: mgr.GetClient(),
		Scheme: mgr.GetScheme(),
	}

	err = builder.ControllerManagedBy(mgr).
		For(&appsv1.Deployment{}).
		Owns(&corev1.ConfigMap{}).
		Watches(
			&corev1.ConfigMap{},
			handler.EnqueueRequestsFromMapFunc(
				func(_ context.Context, obj client.Object) []reconcile.Request {
					const suffix = "-config"

					if obj.GetNamespace() != "controller-lab" {
						return nil
					}

					if !strings.HasSuffix(obj.GetName(), suffix) {
						return nil
					}

					deploymentName := strings.TrimSuffix(obj.GetName(), suffix)
					if deploymentName == "" {
						return nil
					}

					request := reconcile.Request{
						Namespace: obj.GetNamespace(),
						Name:      deploymentName,
					}

					return []reconcile.Request{
						request,
					}
				},
			),
		).
		Complete(reconciler)

	if err != nil {
		panic(fmt.Errorf("create controller: %w", err))
	}

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	fmt.Println("Starting Deployment controller...")

	if err := mgr.Start(ctx); err != nil {
		panic(fmt.Errorf("start manager: %w", err))
	}
}
