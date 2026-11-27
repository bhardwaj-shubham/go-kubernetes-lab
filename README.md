# Go Kubernetes Controller Lab

A hands-on Go project for learning Kubernetes API interactions, controller-runtime, reconciliation, custom resources, event handling, and concurrency patterns behind Kubernetes controllers.

The lab contains small, focused implementations and experiments built with **Go, client-go, controller-runtime, and Kind**. The goal is to understand how Kubernetes controllers observe resources, reconcile desired state, handle events, and deal with common failure scenarios.

> **Project status:** Learning lab. The implementations demonstrate selected Kubernetes controller concepts and are not intended to be production-ready operators.

## Tech Stack

- **Language:** Go
- **Kubernetes API client:** client-go
- **Controller framework:** controller-runtime
- **Kubernetes API types:** k8s.io/api, k8s.io/apimachinery
- **Local Kubernetes environment:** Kind
- **Testing:** Go testing package

## Project Structure

```text
.
├── api/
│   └── v1alpha1/                 # Application API types and Scheme registration
├── cmd/
│   ├── application-controller/   # Application → Deployment controller
│   ├── configmap-controller/     # ConfigMap label-management controller
│   ├── deployment-config-controller/ # Deployment → ConfigMap controller
│   └── ...
├── config/
│   ├── crd/
│   │   └── bases/                # Application CRD
│   └── samples/                  # Valid and invalid Application examples
├── experiments/
│   ├── application-client/       # Custom resource client experiment
│   ├── controller-retry/         # Controller-runtime client experiment
│   ├── reconcile/                # Reconciliation and retry experiments
│   └── shutdown/                 # Graceful worker shutdown experiment
├── main.go                       # In-memory workqueue demonstration
├── queue_test.go
├── go.mod
└── go.sum
```

## Implemented Concepts

### 1. Kubernetes API Interaction with client-go

Implemented a Pod List/Watch exercise using client-go.

Topics explored:

- Loading Kubernetes configuration using deferred client configuration.
- Creating a Kubernetes clientset.
- Listing Pods using a label selector.
- Reading the `resourceVersion` returned by a List operation.
- Starting a Watch from a resource version.
- Processing watch events and Pod objects.
- Handling expired watch history and `Gone` errors.
- Handling forbidden errors, closed watch channels, and context deadlines.
- Using bounded contexts for API operations.

The exercise demonstrates the difference between retrieving a snapshot of resources and observing subsequent changes through a watch stream.

**Note:** The client-go List/Watch implementation exists in the root program, but its invocation is currently commented out. The root executable runs the workqueue demonstration instead.

### 2. ConfigMap Label-Management Controller

A focused controller-runtime exercise for learning event filtering and reconciliation.

Implemented:

- Scheme creation and registration of built-in Kubernetes API types.
- Controller-runtime Manager setup.
- A ConfigMap Reconciler.
- Primary resource watching using `For()`.
- Create, update, and delete event predicates.
- Namespace and label-based filtering.
- Patching a controller-managed label.

Create and update events use an opt-in selector label. Delete events are filtered using the label managed by the controller.

### 3. Deployment → ConfigMap Controller

A controller that manages a ConfigMap associated with a Deployment.

Implemented:

- Primary Deployment watching using `For()`.
- Dependent ConfigMap watching using `Owns()`.
- Custom ConfigMap event mapping using `Watches()`.
- Mapping dependent-resource events back to the corresponding Deployment reconciliation request.
- Creating a missing ConfigMap.
- Setting a controller owner reference.
- Validating controller ownership using owner UIDs.
- Refusing to adopt unowned ConfigMaps.
- Refusing to take over ConfigMaps owned by another resource.
- Correcting drift in the managed `APP_NAME` value.
- Using optimistic-lock patches.
- Preserving unrelated ConfigMap fields while updating managed data.

This exercise explores how controllers maintain relationships between resources and respond to changes in both primary and dependent objects.

### 4. Application → Deployment Controller

A controller-runtime implementation that translates a custom `Application` resource into a Kubernetes Deployment.

Implemented:

- Registering the custom API type with a Scheme.
- Building a Deployment from an Application specification.
- Creating a Deployment when it does not exist.
- Setting a controller owner reference.
- Comparing desired and actual replicas, container image, CPU requests, and memory requests.
- Patching Deployment drift.
- Avoiding unnecessary updates when the Deployment is already in the desired state.
- Validating ownership before modifying an existing Deployment.
- Rejecting unowned Deployments and Deployments owned by another Application.
- Preserving unrelated Deployment metadata and container configuration during reconciliation.
- Parsing CPU and memory quantities with error handling instead of panic-prone parsing.

The reconciliation logic focuses on maintaining selected fields while avoiding unintended changes to fields outside the controller's responsibility.

## Custom Resource Definition

The lab introduces an `Application` custom resource.

**API group and version:**

```text
platform.example.com/v1alpha1
```

The API includes:

- `Application`
- `ApplicationList`
- `ApplicationSpec`
- `ApplicationStatus` type declaration
- Replica count
- Container image
- CPU and memory resource requests

The project also includes:

- Scheme registration.
- Generated deep-copy methods.
- An OpenAPI-based CRD manifest.
- Sample manifests for valid and invalid resource specifications.

The `ApplicationStatus` type is declared, but status reconciliation and status-subresource updates have not been implemented.

## Custom In-Memory Workqueue

The root package contains a small in-memory workqueue implementation to explore queue behavior and concurrency patterns.

Implemented concepts:

- Mutex and condition-variable synchronization.
- Queueing resource keys.
- Duplicate-key suppression.
- Tracking dirty and currently processing keys.
- Requeueing a key when a new event arrives while it is being processed.
- Shutdown signaling.
- Retry tracking.
- Bounded retries with exponential backoff.

The queue demonstrates some of the mechanics behind Kubernetes controller workqueues. It is a learning implementation, not a replacement for the queue used by controller-runtime.

The root executable demonstrates processing with one worker.

## Experiments

The `experiments/` directory contains smaller programs for exploring individual concepts.

| Experiment | Focus |
|---|---|
| `application-client` | Scheme registration and retrieving an Application using a controller-runtime client |
| `controller-retry` | A controller-runtime client retrieval exercise; it does not currently implement a retry mechanism |
| `reconcile` | Desired versus actual state, reconciliation, context cancellation, deadlines, and retry delays |
| `shutdown` | Worker cancellation, graceful shutdown, waiting for goroutines, and shutdown deadlines |

These experiments are intentionally separate from the controller implementations.

## Local Kubernetes Environment

The project was developed and exercised using **Kind (Kubernetes in Docker)** to run a local Kubernetes cluster.

Kind makes it possible to create a local Kubernetes environment using containers, without requiring a managed Kubernetes cluster.

### Prerequisites

- Go
- Docker or Podman configured as a container runtime for Kind
- Kind
- kubectl

### Create a local cluster

```bash
kind create cluster --name controller-lab
```

Verify the cluster:

```bash
kubectl cluster-info --context kind-controller-lab
kubectl get nodes
```

### Install the Application CRD

```bash
kubectl apply -f config/crd/bases/platform.example.com_applications.yaml
```

Verify that the CRD is registered:

```bash
kubectl get crds
```

### Apply an Application sample

```bash
kubectl apply -f config/samples/platform_v1alpha1_application.yaml
```

Inspect the resource:

```bash
kubectl get applications
kubectl get application -o yaml
```

### Run the controllers

Each controller is a separate program. Run the controller you want to experiment with in its own terminal.

For example:

```bash
go run ./cmd/application-controller
```

Other controller entry points:

```bash
go run ./cmd/configmap-controller
go run ./cmd/deployment-config-controller
```

The controllers are independent exercises. Use the corresponding resource setup and labels expected by each controller when testing it.

### Delete the local cluster

```bash
kind delete cluster --name controller-lab
```

If a cluster already exists, reuse it rather than creating another cluster with the same name.

## Running Tests

Run the complete test suite:

```bash
go test ./...
```

Run tests with the race detector:

```bash
go test -race ./...
```

Run static analysis:

```bash
go vet ./...
```

Format the Go source:

```bash
go fmt ./...
```

The tests cover areas including:

- Custom API Scheme registration.
- Application-to-Deployment construction.
- Invalid resource quantity handling.
- Deployment creation and reconciliation.
- No-op reconciliation when desired state already matches.
- Resource drift correction.
- Rejection of unowned or foreign-owned Deployments.
- Workqueue duplicate suppression and event handling during processing.

Some controller and experiment packages do not have dedicated test files.

## Concepts Explored

The project provided practical exposure to:

- Kubernetes API objects, resource versions, List and Watch.
- client-go and controller-runtime.
- Scheme registration and custom API types.
- Managers, Reconcilers, and reconciliation requests.
- Desired state versus actual state.
- Event predicates and filtering.
- `For()`, `Owns()`, and `Watches()`.
- Owner references and UID-based ownership validation.
- Dependent-resource event mapping.
- Drift detection and correction.
- Optimistic concurrency and patching.
- Context cancellation and deadlines.
- Retry behavior and exponential backoff.
- Workqueue deduplication and synchronization.
- Graceful shutdown and goroutine lifecycle management.

## Current Scope and Limitations

This repository focuses on learning selected controller and Kubernetes API mechanisms. It does not implement every feature expected from a production operator.

Not implemented:

- Finalizer-based deletion handling and custom cleanup workflows.
- Application status reconciliation and status-subresource updates.
- A complete production-grade retry and recovery strategy across all controllers.
- A complete CRD validation and schema-evolution strategy.
- Production deployment packaging, monitoring, and operational hardening.

The custom queue and experiments are educational implementations. They should not be treated as production alternatives to Kubernetes or controller-runtime infrastructure.

## Purpose

The purpose of this lab is to understand Kubernetes controller behavior by implementing and testing individual mechanisms in Go.

Rather than treating controllers as black boxes, the project explores how they interact with the Kubernetes API, observe resource changes, map events to reconciliation requests, validate ownership, correct drift, and handle concurrency and cancellation.