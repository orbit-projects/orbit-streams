# ADR 0001: Host-provided process invocation

- Status: Accepted
- Date: 2026-12-23

## Context

`orbit-streams` provides an optional Protobuf adapter for calling a separately hosted stream
processor. Earlier setup instructions treated the optional extra as if it also supplied process
supervision. The adapter itself requires Protobuf messages and an async operation that routes a
method into a mutable response message; process startup and supervision belong to its caller.

## Decision

Define and export the structural `ProcessInvoker` protocol in `orbit-streams`. The optional
`process` extra installs Protobuf only. A compatible host implements the protocol and owns process
configuration, startup, authentication, health, and shutdown. `ProcessStreamProcessor` owns request
translation, response validation, and its per-call deadline; closing the adapter does not stop the
host process.

## Alternatives considered

- Make process supervision a dependency of this package: rejected because supervision is outside
  the stream transformation contract and would add an unrelated runtime dependency.
- Add a process host implementation to this package: rejected because process supervision belongs
  to a host runtime, not a stream transformation capability.
- Keep the host dependency implicit: rejected because it leaves application setup and lifecycle
  ownership unclear.

## Consequences

Applications can install and type-check the stream adapter without coupling it to a process
supervisor. Existing callers that pass an object with the documented `invoke` signature remain
compatible. Applications supply a host implementation and verify its protocol compatibility.

## Evidence

Unit and contract tests exercise request routing, response validation, concurrency, and adapter
closure through a deterministic local host fake. They do not establish compatibility with a concrete
process host or validate a live Rust process.
