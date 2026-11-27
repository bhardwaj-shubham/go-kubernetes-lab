package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
)

const (
	labNamespace    = "controller-lab"
	managedLabel    = "managed-by"
	managedValue    = "configmap-controller"
	managedSelector = "controller-lab/enabled"
)

type ConfigMapReconciler struct {
	Client client.Client
}

func (r *ConfigMapReconciler) Reconcile(
	ctx context.Context,
	req reconcile.Request,
) (reconcile.Result, error) {
	var configMap corev1.ConfigMap

	err := r.Client.Get(ctx, types.NamespacedName{
		Namespace: req.Namespace,
		Name:      req.Name,
	}, &configMap)

	if apierrors.IsNotFound(err) {
		fmt.Printf("ConfigMap %s/%s no longer exists; nothing to reconcile\n", req.Namespace, req.Name)
		return reconcile.Result{}, nil
	}

	if err != nil {
		return reconcile.Result{}, fmt.Errorf("get ConfigMap: %w", err)
	}

	if configMap.Labels[managedSelector] != "true" {
		return reconcile.Result{}, nil
	}

	if configMap.Namespace != labNamespace {
		return reconcile.Result{}, nil
	}

	if configMap.Labels[managedLabel] == managedValue {
		return reconcile.Result{}, nil
	}

	before := configMap.DeepCopy()

	if configMap.Labels == nil {
		configMap.Labels = make(map[string]string)
	}

	configMap.Labels[managedLabel] = managedValue

	if err := r.Client.Patch(ctx, &configMap, client.MergeFrom(before)); err != nil {
		return reconcile.Result{}, fmt.Errorf("patch configMap: %w", err)
	}

	fmt.Printf("Added management label to ConfigMap %s/%s\n", configMap.Namespace, configMap.Name)

	return reconcile.Result{}, nil
}

func configMapPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return e.Object.GetLabels()[managedSelector] == "true"
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldSelected := e.ObjectOld.GetLabels()[managedSelector] == "true"
			newSelected := e.ObjectNew.GetLabels()[managedSelector] == "true"

			return oldSelected || newSelected
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			return e.Object.GetLabels()[managedLabel] == managedValue
		},
	}
}

func main() {
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))

	ctrl.SetLogger(zap.New(zap.UseDevMode(true)))

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme: scheme,
	})
	if err != nil {
		panic(fmt.Errorf("create manager: %w", err))
	}

	reconciler := &ConfigMapReconciler{
		Client: mgr.GetClient(),
	}

	err = builder.ControllerManagedBy(mgr).
		For(&corev1.ConfigMap{}).
		WithEventFilter(configMapPredicate()).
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

	fmt.Println("Starting ConfigMap controller...")

	if err := mgr.Start(ctx); err != nil {
		panic(fmt.Errorf("start manager: %w", err))
	}

}
