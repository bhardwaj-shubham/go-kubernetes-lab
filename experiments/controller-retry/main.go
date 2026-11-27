package main

import (
	"context"
	"fmt"
	"sync"

	// "os"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
)

type ConfigMapReconciler struct {
	Client   client.Client
	Attempts map[string]int
	mu       sync.Mutex
}

func (r *ConfigMapReconciler) Reconcile(
	ctx context.Context,
	req ctrl.Request,
) (ctrl.Result, error) {
	if req.Namespace != "retry-lab" {
		return ctrl.Result{}, nil
	}

	var configMap corev1.ConfigMap

	if err := r.Client.Get(ctx, req.NamespacedName, &configMap); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}

		return ctrl.Result{}, fmt.Errorf("get ConfigMap: %w", err)
	}

	key := req.NamespacedName.String()

	r.mu.Lock()
	r.Attempts[key]++
	attempt := r.Attempts[key]
	r.mu.Unlock()

	fmt.Printf(
		"Reconcile attempt %d for %s at %s\n",
		attempt,
		key,
		time.Now().Format("15:04:05.000"),
	)

	// TODO: temporary context-aware delay
	if req.Name == "retry-demo" || req.Name == "retry-demo-2" {
		timer := time.NewTimer(5 * time.Second)
		defer timer.Stop()

		select {
		case <-timer.C:
			fmt.Println("reconciliation delay finished")
		case <-ctx.Done():
			fmt.Println("reconciliation cancelled:", ctx.Err())
			return ctrl.Result{}, ctx.Err()
		}
	}

	// retry-demo
	if req.Name == "retry-demo" && (attempt <= 4 || attempt == 6) {
		return ctrl.Result{}, fmt.Errorf(
			"simulated transient failure on attempt %d",
			attempt,
		)
	}

	// retry-demo-2
	if req.Name == "retry-demo-2" && attempt <= 1 {
		return ctrl.Result{}, fmt.Errorf(
			"simulated transient failure on attempt %d",
			attempt,
		)
	}

	fmt.Printf(
		"Reconciled ConfigMap %s/%s at %s\n",
		configMap.Namespace,
		configMap.Name,
		time.Now().Format(time.RFC3339),
	)

	return ctrl.Result{}, nil
}

func main() {
	scheme := runtime.NewScheme()
	ctrl.SetLogger(zap.New(zap.UseDevMode(true)))

	if err := corev1.AddToScheme(scheme); err != nil {
		panic(err)
	}

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme: scheme,
	})
	if err != nil {
		panic(err)
	}

	if err := ctrl.NewControllerManagedBy(mgr).
		WithOptions(controller.Options{
			MaxConcurrentReconciles: 2,
		}).
		For(&corev1.ConfigMap{}).
		Complete(&ConfigMapReconciler{
			Client:   mgr.GetClient(),
			Attempts: make(map[string]int),
			mu:       sync.Mutex{},
		}); err != nil {
		panic(err)
	}

	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		panic(err)
	}
}
