---
title: Clients and APIs
---

# Clients and APIs

## KurrentDB gRPC

The current interface supports a subset of the KurrentDB/EventStore Streams gRPC API. The project tests against the official Node.js client, `@kurrent/kurrentdb-client`.

```ts
import { KurrentDBClient } from '@kurrent/kurrentdb-client';

const client =
  KurrentDBClient.connectionString`kurrentdb://127.0.0.1:2113?tls=false`;
```

This example uses plaintext for a trusted local environment. See [Security](security.md) before exposing the listener, and [gRPC compatibility and retention](compatibility.md) for supported behavior and limitations.

## Event IDs and retries

**Your client is responsible for assigning a new ID to each new event.** Generate the ID once, before the first append, and save it with the event. Reuse it only to retry that same event.

:::warning
A successful retry does not prove that the server compared the event contents. For example, if you wrote `PaymentReceived` with `amount: 100` and retry with the same ID but `amount: 1000`, the server may acknowledge the original write. The stored amount remains `100`. To correct it, append a separate correction event with a new ID.
:::

If you lose the acknowledgement, check the original expected revision:

- `ANY` (including the default): Do not retry blindly. First read the stream and compare it with the saved request to determine whether the append succeeded. Retrying could append duplicates.
- Numeric revision or `NO_STREAM`: Retry with the original stream, expected revision, event IDs, event types, data and metadata. For a batch, preserve the order. Do not switch to `ANY` to bypass a revision conflict: you could append duplicates.

If the outcome is still uncertain, read the affected stream range and compare it with the saved request before writing again. See [retry recognition by backend](compatibility.md#retry-recognition).

## HTTP API

A separate HTTP-based client interface is planned alongside gRPC. It is not implemented, and its endpoints and semantics have not been defined. The existing HTTP health and compatibility endpoints do not provide this planned event API.
