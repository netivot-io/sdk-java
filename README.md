# Netivot Java 21 SDK (`sdk-java`)

Official Java 21 client SDK for the [Netivot Saga Execution Coordinator](https://github.com/netivot-io/netivot).

## Features

- Built on standard `java.net.http.HttpClient` + Jackson (`AutoCloseable`)
- Synchronous and `CompletableFuture` async APIs
- Automatic `Idempotency-Key` & `X-Correlation-Id` generation (preserved across retries)
- Configurable `RetryPolicy` with exponential backoff on transient failures & optimistic lock conflicts
- Multi-tenant (`X-Tenant-Id`), Bearer JWT, and W3C `traceparent` propagation

## Quick Start

```java
import com.sec.sdk.java.NetivotJavaClient;
import com.sec.sdk.java.NetivotModels.ExecutionSnapshot;
import com.sec.sdk.java.NetivotModels.RetryPolicy;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.Map;

public class Example {
    public static void main(String[] args) {
        try (var client = new NetivotJavaClient(
            "http://localhost:8080",
            "default",
            System.getenv("NETIVOT_JWT"),
            Duration.ofSeconds(15),
            HttpClient.newHttpClient(),
            new RetryPolicy(3, 100, 2000)
        )) {
            // 1. Start a saga execution
            ExecutionSnapshot started = client.startExecution(
                "pix-cashout",
                Map.of("amount", 250.0, "pix_key", "user@example.com")
            );
            System.out.println("Started: " + started.executionId() + " (" + started.status() + ")");

            // 2. Resume async callback
            ExecutionSnapshot completed = client.resumeExecution(
                started.correlationId(),
                "SPI_CONFIRMED",
                Map.of("end_to_end_id", "E2E-001")
            );
            System.out.println("Completed: " + completed.status() + " at " + completed.currentState());
        }
    }
}
```

## Running Tests

```bash
gradle test
```
