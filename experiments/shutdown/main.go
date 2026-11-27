package main

import (
	"context"
	"fmt"
	"sync"
	"time"
)

func worker(ctx context.Context, id int) {
	fmt.Printf("worker %d: started\n", id)

	if id == 3 {
		fmt.Println("worker 3: starting context-aware work")

		timer := time.NewTimer(8 * time.Second)
		defer timer.Stop()

		select {
		case <-timer.C:
			fmt.Println("worker 3: completed work")
		case <-ctx.Done():
			fmt.Printf("worker 3: cancelled %v\n", ctx.Err())
		}

		return
	}

	select {
	case <-time.After(5 * time.Second):
		fmt.Printf("worker %d: completed work\n", id)
	case <-ctx.Done():
		fmt.Printf("worker %d: cancelled: %v\n", id, ctx.Err())
	}
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var wg sync.WaitGroup

	for i := 1; i <= 3; i++ {
		wg.Add(1)

		go func(id int) {
			defer wg.Done()
			worker(ctx, id)
		}(i)
	}
	time.Sleep(2 * time.Second)

	fmt.Println("main: initiating shutdown")
	cancel()

	done := make(chan struct{})

	go func() {
		wg.Wait()
		close(done)
	}()

	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()

	select {
	case <-done:
		fmt.Println("main: all workers stopped")
	case <-timer.C:
		fmt.Println("main: shutdown deadline exceeded")
	}

	fmt.Println("main: exit")
}
