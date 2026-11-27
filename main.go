package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	// "os"
	// "os/signal"
	// "syscall"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	// "k8s.io/client-go/tools/clientcmd"
)

var errWatchWindowComplete = errors.New("watch window completed")

const (
	maxRetries     = 5
	initialBackoff = time.Second
	maxBackoff     = 8 * time.Second
)

type Queue struct {
	mu         sync.Mutex
	cond       *sync.Cond
	items      []string
	dirty      map[string]bool
	processing map[string]bool
	shutdown   bool
	retries    map[string]int
}

func NewQueue() *Queue {
	q := &Queue{
		items:      []string{},
		dirty:      make(map[string]bool),
		processing: make(map[string]bool),
		retries:    make(map[string]int),
	}

	q.cond = sync.NewCond(&q.mu)
	return q
}

func (q *Queue) Add(key string) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.shutdown {
		return
	}

	if q.dirty[key] {
		return
	}

	q.dirty[key] = true

	if q.processing[key] {
		return
	}

	q.items = append(q.items, key)
	q.cond.Signal()
}

func (q *Queue) Get() (string, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	for len(q.items) == 0 && !q.shutdown {
		q.cond.Wait()
	}

	if len(q.items) == 0 && q.shutdown {
		return "", false
	}

	key := q.items[0]
	q.items = q.items[1:]

	delete(q.dirty, key)
	q.processing[key] = true

	return key, true
}

func (q *Queue) Done(key string) {
	q.mu.Lock()
	defer q.mu.Unlock()

	// if key is not processing, return else delete from processing
	if !q.processing[key] {
		return
	}

	delete(q.processing, key)

	if q.dirty[key] {
		q.items = append(q.items, key)
		q.cond.Signal()
	}
}

func (q *Queue) ShutDown() {
	q.mu.Lock()
	defer q.mu.Unlock()

	q.shutdown = true
	q.cond.Broadcast()
}

func (q *Queue) Retry(key string) (time.Duration, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if !q.processing[key] {
		return 0, false
	}

	q.retries[key]++

	if q.retries[key] > maxRetries {
		delete(q.retries, key)
		return 0, false
	}

	return calculateBackoff(q.retries[key] - 1), true
}

func (q *Queue) Forget(key string) {
	q.mu.Lock()
	defer q.mu.Unlock()

	delete(q.retries, key)
}

func calculateBackoff(retries int) time.Duration {
	delay := initialBackoff

	for range retries {
		delay *= 2

		if delay >= maxBackoff {
			return maxBackoff
		}
	}
	return delay
}

func worker(id int, q *Queue, reconcile func(string) error) {
	for {
		key, ok := q.Get()
		if !ok {
			return
		}

		fmt.Printf("worker-%d: reconciling %s\n", id, key)

		err := reconcile(key)

		if err == nil {
			q.Forget(key)
			fmt.Printf("worker-%d: successfully reconciled %s\n", id, key)
		} else {
			fmt.Printf("worker-%d: failed to reconcile %s: %v\n", id, key, err)

			delay, retryAllowed := q.Retry(key)

			if retryAllowed {
				fmt.Printf("worker-%d: retrying %s after %v\n", id, key, delay)

				time.AfterFunc(delay, func() {
					q.Add(key)
				})
			} else {
				fmt.Printf("worker-%d: retry limit exhausted for %s\n", id, key)
			}
		}

		q.Done(key)
	}
}

func main() {
	// rootCtx, stop := signal.NotifyContext(
	// 	context.Background(),
	// 	os.Interrupt,
	// 	syscall.SIGTERM,
	// )
	// defer stop()
	//
	// loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	//
	// clientConfig := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
	// 	loadingRules,
	// 	&clientcmd.ConfigOverrides{},
	// )
	//
	// config, err := clientConfig.ClientConfig()
	// if err != nil {
	// 	fmt.Fprintf(os.Stderr, "build Kubernetes config: %v\n", err)
	// 	os.Exit(1)
	// }
	//
	// clientset, err := kubernetes.NewForConfig(config)
	// if err != nil {
	// 	fmt.Fprintf(os.Stderr, "create kubernetes client: %v\n", err)
	// 	os.Exit(1)
	// }
	//
	// const (
	// 	initialDelay = 2
	// 	maxDelay     = 30
	// )
	//
	// attempt := initialDelay
	//
	// for {
	// 	fmt.Printf("entering backoff at %s\n", time.Now().Format(time.RFC3339Nano))
	// 	timer := time.NewTimer(time.Duration(attempt) * time.Second)
	//
	// 	select {
	// 	case <-rootCtx.Done():
	// 		timer.Stop()
	// 		fmt.Printf("shutdown observed at %s\n", time.Now().Format(time.RFC3339Nano))
	// 		// fmt.Println("shutting down")
	// 		return
	//
	// 	case <-timer.C:
	// 		err := watchPods(rootCtx, clientset)
	//
	// 		if rootCtx.Err() != nil {
	// 			fmt.Println("shutting down")
	// 			return
	// 		}
	//
	// 		switch {
	// 		case errors.Is(err, errWatchWindowComplete):
	// 			fmt.Println("watch window completed; resetting backoff")
	// 			attempt = initialDelay
	//
	// 		case err != nil:
	// 			fmt.Fprintf(os.Stderr, "watch session: %v\n", err)
	// 		}
	//
	// 		fmt.Printf("retry with back-off with delay %ds\n", attempt)
	// 		time.Sleep(time.Duration(attempt) * time.Second)
	//
	// 		attempt *= 2
	// 		if attempt > maxDelay {
	// 			attempt = maxDelay
	// 		}
	// 	}
	// }

	q := NewQueue()

	var attempts atomic.Int32
	done := make(chan struct{})

	reconcile := func(key string) error {
		attempt := attempts.Add(1)

		fmt.Printf("reconcile %s, attempt %d\n", key, attempt)

		if attempt <= 2 {
			return fmt.Errorf("simulated failure")
		}
		return nil
	}

	var wg sync.WaitGroup

	wg.Go(func() {
		worker(1, q, reconcile)
	})

	q.Add("default/pod-a")

	// wait until 3rd attempt succeeds.
	go func() {
		for attempts.Load() < 3 {
			time.Sleep(100 * time.Millisecond)
		}

		close(done)
	}()

	<-done

	q.ShutDown()
	wg.Wait()

	fmt.Println("all workers stopped")
}

func watchPods(parentCtx context.Context, clientset *kubernetes.Clientset) error {
	ctx, cancel := context.WithTimeout(
		parentCtx,
		30*time.Second,
	)
	defer cancel()

	pods, err := clientset.CoreV1().Pods("").List(
		ctx,
		metav1.ListOptions{
			LabelSelector: "k8s-app=kube-dns",
		},
	)
	if err != nil {
		return fmt.Errorf("list pods: %v\n", err)
	}

	fmt.Printf("List resource version: %s\n", pods.ResourceVersion)

	for _, pod := range pods.Items {
		fmt.Printf("%s\t%s\n", pod.Namespace, pod.Name)
	}

	watcher, err := clientset.CoreV1().Pods("").Watch(
		ctx,
		metav1.ListOptions{
			LabelSelector:   "k8s-app=kube-dns",
			ResourceVersion: pods.ResourceVersion,
		},
	)
	if err != nil {
		return fmt.Errorf("watch pods: %v\n", err)
	}
	defer watcher.Stop()

	for {
		select {
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return errWatchWindowComplete
			}
			return ctx.Err()

		case event, ok := <-watcher.ResultChan():
			if !ok {
				return fmt.Errorf("watch result channel closed")
			}

			if event.Type == watch.Error {
				err := apierrors.FromObject(event.Object)

				switch {
				case apierrors.IsResourceExpired(err), apierrors.IsGone(err):
					return fmt.Errorf("watch history expired: %w", err)
				case apierrors.IsForbidden(err):
					return fmt.Errorf("permission denied: %w", err)
				default:
					return fmt.Errorf("watch API error: %w", err)
				}
			}

			pod, ok := event.Object.(*corev1.Pod)
			if !ok {
				fmt.Printf("unexpected object type: %T\n", event.Object)
				continue
			}

			fmt.Printf("%s\t%s\t%s\n",
				event.Type,
				pod.Namespace,
				pod.Name,
			)
		}
	}
}
