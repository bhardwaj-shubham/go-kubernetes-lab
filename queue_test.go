package main

import (
	"sync"
	"testing"
	"time"
)

func TestConcurrentAddDeduplicatesKey(t *testing.T) {
	q := NewQueue()

	const goroutines = 100

	var wg sync.WaitGroup
	wg.Add(goroutines)

	for range goroutines {
		go func() {
			defer wg.Done()

			q.Add("default/pod-a")
		}()
	}

	wg.Wait()

	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.items) != 1 {
		t.Fatalf("expected 1 queued key, got %d: %v", len(q.items), q.items)
	}
}

func TestAddDuringProcessingRequeuesOnce(t *testing.T) {
	q := NewQueue()

	q.Add("default/pod-a")

	key, ok := q.Get()
	if !ok || key != "default/pod-a" {
		t.Fatalf("Get() = (%q, %v), want (default/pod-a, true)", key, ok)
	}

	// Simulate a new watch event while the key is processing.
	q.Add(key)
	q.Add(key)

	q.Done(key)

	// The key should be queued exactly once.
	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.items) != 1 || q.items[0] != key {
		t.Fatalf("queue after Done() = %v, want [%s]", q.items, key)
	}

	if q.processing[key] {
		t.Fatalf("key %q should no longer be processing", key)
	}

	if !q.dirty[key] {
		t.Fatalf("key %q should remain dirty while queued", key)
	}
}

func TestDoneDoesNotAffectAnotherQueuedKey(t *testing.T) {
	q := NewQueue()

	q.Add("pod-a")
	q.Add("pod-b")

	key, ok := q.Get()
	if !ok || key != "pod-a" {
		t.Fatalf("Get() = (%q, %v), want (pod-a, true)", key, ok)
	}

	// pod-b is queued; pod-a is processing.
	q.Done("pod-b") // Invalid completion: pod-b is not processing.

	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.items) != 1 || q.items[0] != "pod-b" {
		t.Fatalf("queue = %v, want [pod-b]", q.items)
	}

	if !q.dirty["pod-b"] {
		t.Fatal("pod-b should remain dirty")
	}

	if !q.processing["pod-a"] {
		t.Fatal("pod-a should remain processing")
	}
}

func TestGetWaitsUntilItemIsAdded(t *testing.T) {
	q := NewQueue()
	result := make(chan string, 1)

	go func() {
		key, _ := q.Get()
		result <- key
	}()

	// Get should remain blocked while the queue is empty.
	select {
	case key := <-result:
		t.Fatalf("Get() returned early with key %q", key)
	default:
	}

	q.Add("default/pod-a")

	// Adding work should wake the blocked Get.
	select {
	case key := <-result:
		if key != "default/pod-a" {
			t.Fatalf("Get() returned %q, want %q", key, "default/pod-a")
		}
	case <-time.After(time.Second):
		t.Fatal("Get() did not wake after Add()")
	}
}

func TestWorkerExitWhenQueueShutDown(t *testing.T) {
	q := NewQueue()
	done := make(chan struct{})

	go func() {
		defer close(done)

		worker(1, q, func(key string) error {
			t.Errorf("reconcile called unexpectedly for %q", key)
			return nil
		})
	}()

	q.ShutDown()

	select {
	case <-done:
		// Worker exited successfully
	case <-time.After(time.Second):
		t.Fatal("worker did not exit after queue shutdown")
	}
}

func TestWorkerFinishesInFlightReconciliationBeforeExit(t *testing.T) {
	q := NewQueue()
	q.Add("default/pod-a")

	started := make(chan struct{})
	release := make(chan struct{})
	reconciled := make(chan struct{})
	workerDone := make(chan struct{})

	go func() {
		defer close(workerDone)

		worker(1, q, func(key string) error {
			close(started)
			<-release
			close(reconciled)
			return nil
		})
	}()

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("reconciliation did not exist")
	}

	q.ShutDown()

	select {
	case <-workerDone:
		t.Fatal("worker exited before reconciliation finished")
	default:
	}

	close(release)

	select {
	case <-reconciled:
	case <-time.After(time.Second):
		t.Fatal("reconciliation did not finished")
	}

	select {
	case <-workerDone:
	case <-time.After(time.Second):
		t.Fatal("worker did not exit after reconciliation finished")
	}
}

func TestWorkersDrainQueueBeforeExiting(t *testing.T) {
	q := NewQueue()

	keys := []string{
		"default/pod-a",
		"default/pod-b",
		"default/pod-c",
	}

	for _, key := range keys {
		q.Add(key)
	}

	var wg sync.WaitGroup
	var mu sync.Mutex
	processed := make(map[string]int)

	reconcile := func(key string) error {
		mu.Lock()
		processed[key]++
		mu.Unlock()
		return nil
	}

	const workers = 2

	for id := 1; id <= workers; id++ {
		wg.Add(1)

		go func(id int) {
			defer wg.Done()
			worker(id, q, reconcile)
		}(id)
	}

	q.ShutDown()

	done := make(chan struct{})

	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("workers did not exit after draining the queue")
	}

	mu.Lock()
	defer mu.Unlock()

	if len(processed) != len(keys) {
		t.Fatalf("processed %d distinct keys, want %d: %v", len(processed), len(keys), processed)
	}

	for _, key := range keys {
		if processed[key] != 1 {
			t.Errorf("key %q processed %d time, want 1", key, processed[key])
		}
	}
}

func TestRetryLogicWithBackoff(t *testing.T) {
	q := NewQueue()
	q.Add("default/pod-a")

	_, retrySucceeded := q.Retry("default/pod-a")
	if retrySucceeded {
		t.Fatal("Retry succeeded, expected failure for a key not being processed")
	}

	key, exists := q.Get()
	if !exists {
		t.Fatal("Get failed, expected key to enter processing")
	}

	tests := []struct {
		retry int
		want  time.Duration
	}{
		{1, time.Second},
		{2, 2 * time.Second},
		{3, 4 * time.Second},
		{4, 8 * time.Second},
		{5, 8 * time.Second},
	}

	for _, tt := range tests {
		got, retrySucceeded := q.Retry(key)

		if !retrySucceeded {
			t.Fatalf("Retry-%d failed, expected success", tt.retry)
		}

		if got != tt.want {
			t.Errorf("Retry-%d backoff = %v, want %v", tt.retry, got, tt.want)
		}
	}

	// Exhaust retry attempts.
	_, retrySucceeded = q.Retry(key)
	if retrySucceeded {
		t.Fatal("Retry succeeded after exhausting retry limit")
	}

	// Verify retry history was cleared.
	if _, exists := q.retries[key]; exists {
		t.Fatal("retry history was not cleared after exhaustion")
	}
}

func TestCalculateBackoff(t *testing.T) {
	tests := []struct {
		retries int
		want    time.Duration
	}{
		{0, time.Second},
		{1, 2 * time.Second},
		{2, 4 * time.Second},
		{3, 8 * time.Second},
		{4, 8 * time.Second},
		{5, 8 * time.Second},
	}

	for _, tt := range tests {
		got := calculateBackoff(tt.retries)
		if got != tt.want {
			t.Errorf("calculateBackoff(%d) = %v, want %v", tt.retries, got, tt.want)
		}
	}
}
