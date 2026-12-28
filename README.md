# Netivot Go SDK (`sdk-go`)

Official Go client SDK for the [Netivot Saga Execution Coordinator](https://github.com/netivot-io/netivot).

## Features

- Zero external dependencies (standard library `net/http` + `encoding/json`)
- Automatic `Idempotency-Key` and `X-Correlation-Id` generation (and exact key reuse across retries)
- Configurable `RetryPolicy` with exponential backoff & jitter on `429`/`502`/`503`/`504` and `OPTIMISTIC_LOCK_CONFLICT`
- Multi-tenant (`WithTenant`) and Bearer JWT (`WithBearerToken`) support
- W3C `traceparent` / `X-Trace-Id` propagation and `10 MiB` response guard

## Installation

```bash
go get github.com/netivot-io/sdk-go@latest
```

## Quick Start

```go
package main

import (
	"context"
	"fmt"
	"log"

	netivot "github.com/netivot-io/sdk-go"
)

func main() {
	client := netivot.NewClient(
		"http://localhost:8080",
		netivot.WithTenant("default"),
		netivot.WithBearerToken("your-jwt-token"),
		netivot.WithRetryPolicy(netivot.RetryPolicy{MaxAttempts: 3}),
	)

	ctx := context.Background()

	// 1. Start a saga execution
	started, err := client.StartExecution(ctx, "pix-cashout", map[string]any{
		"amount":  250.0,
		"pix_key": "user@example.com",
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Started: id=%s status=%s corr=%s\n", started.ExecutionID, started.Status, started.CorrelationID)

	// 2. Resume an async step (e.g., webhook callback)
	resumed, err := client.ResumeExecution(ctx, started.CorrelationID, "SPI_CONFIRMED", map[string]any{
		"end_to_end_id": "E2E-001",
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Resumed: status=%s state=%s\n", resumed.Status, resumed.CurrentState)
}
```

## Running Tests

```bash
go test -v ./...
```
