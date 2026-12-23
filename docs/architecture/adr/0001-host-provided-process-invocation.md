# ADR 0001: Host-provided process invocation

- Status: Accepted
- Date: 2026-12-23

## Context

`orbit-streams` provides an optional Protobuf adapter for calling a separately hosted stream
processor. The package declared `orbit-core[process-plugins]` and documented Core's `ProcessPlugin`
as the host, but that extra and importable API are not present in the supported Core package. The
adapter itself only requires Protobuf messages and an async operation that routes a method into a
mutable response message.

## Decision

Define and export the structural `ProcessInvoker` protocol in `orbit-streams`. The optional
`process` extra installs Protobuf only. A compatible host implements the protocol and owns process
configuration, startup, authentication, health, and shutdown. `ProcessStreamProcessor` owns request
translation, response validation, and its per-call deadline; closing the adapter does not stop the
host process.

## Alternatives considered

- Keep the Core dependency and optional integration test: rejected because installation requests an
  unavailable extra and the test is skipped when the missing API cannot be imported.
- Add a process host implementation to this package: rejected because process supervision belongs
  to a host runtime, not a stream transformation capability.
- Keep the host dependency implicit: rejected because it leaves application setup and lifecycle
  ownership unclear.

## Consequences

Applications can install and type-check the stream adapter without depending on a nonexistent Core
extra. Existing callers that pass an object with the documented `invoke` signature remain
compatible. Callers that relied on `orbit-streams[process]` to install a Core process host must
install a host implementation separately; Core host support is not implied by this protocol.

## Evidence

Unit and contract tests exercise request routing, response validation, concurrency, and adapter
closure through a deterministic local host fake. They do not establish compatibility with a concrete
process host or validate a live Rust process.
