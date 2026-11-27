package main

import (
	"context"
	"errors"
	// "errors"
	"fmt"
	"time"
)

type Config struct {
	Replicas int
	Image    string
	Owner    string
}

func needsReconciliation(desired, actual Config) bool {
	return desired.Replicas != actual.Replicas ||
		desired.Image != actual.Image
}

func reconcile(
	ctx context.Context,
	desired Config,
	actual *Config,
	attempts *int,
) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	if desired.Replicas != actual.Replicas {
		actual.Replicas = desired.Replicas
		fmt.Println("replicas updated")
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	if desired.Image != actual.Image {
		if err := updateImage(ctx, actual, attempts); err != nil {
			return fmt.Errorf("update image: %w", err)
		}

		fmt.Println("image updated")
	}

	return nil
}

func updateImage(
	ctx context.Context,
	actual *Config,
	attempts *int,
) error {
	// opCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	// defer cancel()

	timer := time.NewTimer(3 * time.Second)
	defer timer.Stop()

	select {
	case <-timer.C:
		fmt.Println("image update: operation finished")
	case <-ctx.Done():
		return ctx.Err()
	}

	(*attempts)++

	// if *attempts == 1 {
	// 	return errors.New("simulated temporary image update failure")
	// }

	actual.Image = "app:v2"
	fmt.Println("image update: committed successfully")

	// TODO: Simulate losing the response after the commit.
	return context.DeadlineExceeded

	// return nil
}

func main() {
	desired := Config{
		Replicas: 3,
		Image:    "app:v2",
	}

	actual := Config{
		Replicas: 2,
		Image:    "app:v1",
		Owner:    "team-a",
	}

	fmt.Printf("Desired: %+v\n", desired)
	fmt.Printf("Actaul: %+v\n", actual)

	if needsReconciliation(desired, actual) {
		fmt.Println("Drift detected: reconciliation required")
	} else {
		fmt.Println("Resource is in desired state")
	}

	var attempts int
	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	for attempt := 1; attempt <= 3; attempt++ {
		fmt.Printf("\nReconciliation attempt %d\n", attempt)

		err := reconcile(ctx, desired, &actual, &attempts)
		if err != nil {
			fmt.Printf("reconcile error: %v\n", err)

			if errors.Is(err, context.Canceled) && ctx.Err() != nil {
				fmt.Println("reconciliation canceled")
				break
			}

			if errors.Is(err, context.DeadlineExceeded) && ctx.Err() != nil {
				fmt.Println("reconciliation deadline exceeded")
				break
			}

			// backoff
			delay := time.Duration(attempt) * 500 * time.Millisecond
			timer := time.NewTimer(delay)

			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				fmt.Println("reconciliation deadline exceeded")
				return
			}

			continue
		}

		if !needsReconciliation(desired, actual) {
			fmt.Println("Resource converged")
			break
		}
	}
}
