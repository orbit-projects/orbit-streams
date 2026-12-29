# Changelog

## Unreleased

- Reject header text containing lone Unicode surrogates with the documented validation error.
- Replace the unavailable Core process-host dependency with the public `ProcessInvoker` protocol.
- Clarify process-host lifecycle ownership and add deterministic invocation contract coverage.
- Add strict dependency auditing to CI.
