# Typewriter patches on wasmCloud 2.14.0

Base: upstream `v2.14.0`, commit `d1ffd08c4`.

One version change on top: Wasmtime 48.0.12 instead of 48.0.11, for RUSTSEC-2026-0691, 0692 and 0693. Drop it once upstream has it.
Previous published fork: tag `typewriter-v2.12.2-1` (base `v2.12.2`, commit `a8da8ac34`).

The fork provides native `wasmcloud:nats@0.1.4`, upstream's interface without additions, and accepts compatible `0.1.0` imports through upstream interface matching. Typewriter components import Core NATS and JetStream and export `core-handler`.

The carry is a merge of `v2.14.0` into the previous fork followed by focused commits, the same method as the earlier carries.

## Disposition of the 2.12.2 patches

Dropped, because nothing forces it any more:

- Per entry NATS configuration (`BindingSchema::and_entry_owned_keys`). It existed only so that one workload could hold several NATS components, each with its own subscriptions. Deployed workloads hold one component each. Run a composed scenario as one workload per component on the same host, which is also how it is deployed. `PluginBindingSet::apply_resolved` has upstream's signature again.
- Component log sinks (`TracingLogger::with_sink`, `LogSink`, `LogRecord`). No Typewriter component imports `wasi:logging`, so the sink never received anything. Upstream's logger emits each guest event through `tracing` with the workload's name, namespace and component id, which a subscriber layer can read.

Dropped, because upstream or the OpenTelemetry SDK already does it:

- The fork's own attribute, timestamp and id decoding for spans. Upstream's `wasi_otel/convert.rs` and `value.rs` decode them. An attribute the host cannot represent, or an end before the start, no longer costs the whole span. Only a span without a valid trace or span id is dropped.
- One thread and submission queue per component for spans. The SDK's `BatchSpanProcessor` owns a thread and a bounded queue of its own.
- The separate P3 HTTP exchange in `http_p3.rs`. Service and component requests share one exchange in `trigger_service/http.rs`.
- The fixed Rust version in `fork-release`. It is read from `rust-toolchain.toml`.

Rewritten on upstream's design:

- Exact guest spans, now one small conversion from upstream's decoded parts to the SDK's `SpanData`. Upstream still rebuilds each span through a host tracer with a substituted id generator (`wasi_otel/ids.rs`), which loses event timestamps, dropped counts, the guest scope, trace state and unsampled spans. The fork deletes that tracer and generator. See [Guest telemetry](#guest-telemetry).
- Per component resource identity and injectable span processors, now one processor per component in upstream's `WorkloadTracker`. See [Guest telemetry](#guest-telemetry).
- Guest task bound trace context for HTTP, now registered inside upstream's shared exchange, including its lent replies and its trap answers.
- `Host::stop` after an HTTP stop error. It releases the workload credentials as well as stopping every plugin. See [Ingress shutdown](#ingress-shutdown).

Kept on the new base, because upstream has no equivalent:

- W3C trace context over NATS headers and outbound HTTP.
- Guest task bound trace context for native NATS deliveries.
- Broker synchronization, `WasmcloudNats::wait_core_idle` and activity generations. The wait now takes every workload of a scenario.
- System subjects through normal host grants, with one time reply grants limited to the server's own `$SYS._INBOX.` inboxes.
- Deterministic HTTP ingress shutdown.
- `HostCommand::handle_with_plugins` and `ClusterHostBuilder::with_plugin(Arc<dyn HostPlugin>)`.
- The `fork-release` workflow and repository guards on upstream publishing workflows. `k6bench` and `gpubench` are new to the guarded set, because they need upstream's runners. `scorecard` is new too, because it publishes its result to the public OpenSSF service.

## Guest telemetry

Guest spans reach the component's span processor as the guest reported them: trace, span and parent ids, trace state, event timestamps, dropped counts, instrumentation scope and typed attribute values. An empty, invalid or all zero parent id makes a root span. Logs and metrics are upstream's. The fork differs from upstream in four more ways:

- **Resource.** A component's spans carry the environment's resource attributes under the component's own identity: `service.name`, `service.namespace`, `service.instance.id`, `wasmcloud.workload.name`, `wasmcloud.component.name` and `wasmcloud.component.id`. `service.name` is the component's name unless `WasiOtelConfig::service_name` is set. `OTEL_SERVICE_NAME` names the host and does not rename a component's spans. Logs and metrics use upstream's resource, so there it does apply.
- **Processor.** `WasiOtelConfig::span_processor_factory` replaces the OTLP exporter. Each component has its own processor, which is flushed and shut down when its workload unbinds, within the plugin stop budget. Processors of a workload share that budget and do not wait for each other. A span that ends after unbind is dropped.
- **Unsampled spans.** A span whose sampled flag is clear is handed to the processor, and the default batch processor exports it. An injected processor that filters on the flag, such as `SimpleSpanProcessor`, still drops it.
- **Remote parents.** A parent counts as remote only when it is the host span that called the guest, so a trace view keeps the guest's own spans local.

`outer-span-context` returns the host span that called the current guest task. Concurrent tasks in one store each see their own.

## Ingress shutdown

`HostHandler::stop` on `Ingress` ends the accept loop, tells every established connection to finish the request it is serving and close, waits for `ConnectionLimit::drained`, then releases the routing tables, and only then returns. A caller that awaited it knows the listener is closed and every routed workload is let go. A drain still open at the end of `WASH_INGRESS_DRAIN_TIMEOUT_SECS` releases the routes anyway and returns an error. `Host::stop` revokes the workload credentials before the HTTP stop. After an HTTP stop error it still releases those credentials, stops every plugin, and then returns that error.

Upstream instead releases the routes from a detached task after the drain and keeps serving new requests on established connections while it drains, so a fronting proxy does not see a withdrawn route. The fork closes established connections gracefully instead, as it did on 2.10.3, because embedded hosts in Typewriter's component tests must stop within a bounded time while clients keep idle connections open.

## Host policy

System subjects follow normal host subject grants. There is no reserved `$SYS` prefix and no auth callout exception to the grant check. Production grants `$SYS.REQ.USER.AUTH` explicitly alongside application subjects. Other system subjects remain unavailable without a matching host grant. Workloads cannot widen those grants when `workloadConfig = deny`.

A one time reply grant covers a system subject only under `$SYS._INBOX.`, where nats-server puts the reply inbox of a request it sends itself, such as an auth callout. The requester picks the `reply-to`, so without this limit a requester could aim a responder at `$SYS.REQ.SERVER.PING` or any other system request. The server's other reply subject, `$SYS._INBOX_.<server id>`, answers account connection counts between servers and stays reachable only through a host grant.

## Concurrent trace ownership

The Wasmtime scheduler executes guest code outside the future awaiting its result. Instrumenting that future alone loses the context at host imports. Each native NATS delivery and P3 HTTP request registers its ingress span against the guest task ID; the OpenTelemetry boundary resolves the nearest registered caller through the async call stack. An owned registration removes the context on completion, failure, or cancellation. Concurrent calls share a store without sharing trace identity.

Core NATS publish and request, and JetStream publish, open a producer span and inject its context into the message headers. The JetStream and KV administration operations of `0.1.3` and `0.1.4` send no guest message and carry no headers, so they get no producer span.

## Completion contract

`wasmcloud_nats::synchronize` waits for a broker round trip on the client's own inbox. `Client::flush` alone only flushes the client buffer.

`WasmcloudNats::wait_core_idle` covers queued and executing Core NATS handlers of all the workloads it is given. Workloads that message each other must be given together, because a delivery to one can cause a delivery to another that already looked idle. Callers stop injecting input and synchronize their input connection first. Two rounds synchronize producer and consumer connections, reader fences drain already received messages, and activity generations detect work completed or started during observation. The caller owns the overall timeout. This does not claim completion of JetStream consumers, KV watches, timers, or unrelated background tasks.

## Custom host

`HostCommand::handle_with_plugins` runs the upstream host lifecycle with additional native plugins registered before workloads bind, so binding validation sees them like built in plugins. The Typewriter host uses this for SurrealDB. Host NATS authentication, probe handling, quotas, startup retries, component plugins and scheduler lifecycle remain upstream owned.

## Rollout constraint

Typewriter still imports native NATS `0.1.0`. Rebuild and exercise those actual components against the new host to verify compatible interface linking. Async guests must be rebuilt for Wasmtime 48.

Publish host and component images before changing their GitOps references. Local infrastructure uses its own Git mirror; publishing the Infrastructure default branch can deploy to production and is a separate operation.

## Fork binaries

Run the `fork-release` GitHub Actions workflow on `main` with a new tag such as `typewriter-v2.14.0-1`. The upstream version must match the workspace version, and the final integer identifies the fork revision. The workflow takes its Rust version from `rust-toolchain.toml`. Existing tags and releases cannot be replaced by this workflow.

The workflow builds macOS arm64 and Linux arm64 and amd64 binaries with the default Cargo features. Linux targets glibc 2.17, and each Linux binary is run in a stock Debian Bookworm container as a glibc compatibility check. CLI and runtime tests, ingress lifetime tests, and NATS routing tests must pass before publication.

Each release records its source commit, SHA256 checksums, and build provenance. Nix locks the explicit release metadata and verifies the digests of the macOS arm64 and Linux amd64 assets it installs. Advance all consumers together after their checks pass; `wash update` does not manage the Nix installation.
