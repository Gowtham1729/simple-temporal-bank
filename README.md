# Simple Temporal Bank

This project demonstrates a reliable money transfer workflow implemented in Go using the **Temporal Saga Pattern**. It simulates transferring money from one account to another, ensuring eventual consistency in the event of step failures.

<img width="1710" height="949" alt="image" src="https://github.com/user-attachments/assets/9e74c51f-79af-42ea-ba9d-eb895b65deea" />

## Features

- **Saga Pattern**: If the debit activity succeeds but the credit activity fails, a compensation action (`RefundDebitActivity`) is executed to refund the sender.
- **Idempotency Support**: Uses a thread-safe idempotency tracker on the ledger to ensure that retried activities (e.g. from network drops or worker crashes) do not execute duplicate debits or credits.
- **Robust Error Handling**: Employs named return parameters, disconnected contexts for cleanup, and custom retry policies tailored for compensation activities.

## Prerequisites

- [Go](https://go.dev/doc/install) (1.20+ recommended)
- [Temporal CLI](https://docs.temporal.io/cli)

## How to Run

Follow these steps in separate terminal windows:

### 1. Start the Temporal Development Server

Start a local development instance of the Temporal Server:

```bash
temporal server start-dev
```

This starts the server and provides a Web UI at [http://localhost:8233](http://localhost:8233).

### 2. Tidy Go Dependencies

Ensure all Go modules and dependencies are correctly set up:

```bash
go mod tidy
```

### 3. Start the Go Worker

Start the worker to listen for and execute tasks:

```bash
go run . worker
```

### 4. Trigger the Workflow

Run the CLI command to trigger the money transfer workflow execution:

```bash
go run . trigger
```

This triggers a money transfer from `alice` ($100.00) to `bob`, showing the execution progress in the console and inside the Temporal Web UI.
