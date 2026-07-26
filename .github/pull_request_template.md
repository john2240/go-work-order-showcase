## Problem

<!-- What concrete problem does this change solve? -->

## Approach

<!-- Explain the design and important tradeoffs. -->

## Consistency And Failure Modes

<!-- Cover transactions, versions, idempotency, retries, delivery, and shutdown when relevant. -->

## Verification

<!-- List exact commands and results. Include before/after data for performance changes. -->

## Checklist

- [ ] The change is focused and backward compatibility is documented.
- [ ] Domain rules remain independent of infrastructure adapters.
- [ ] Unit tests cover deterministic behavior.
- [ ] Integration tests cover database or broker semantics when relevant.
- [ ] `make fmt` and `make check` pass locally.
- [ ] Documentation, OpenAPI, configuration, and changelog are updated when needed.
- [ ] Logs and fixtures contain no credentials or sensitive data.
