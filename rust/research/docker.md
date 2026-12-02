# Docker Engine dependency decision

## Original contract

Guerite uses the Python `docker` package for:

- version negotiation and connection retry;
- container listing/filtering and inspection;
- image pull and removal;
- container stop/start/rename/create/remove;
- network endpoint creation/attachment;
- exec creation/start/inspection for lifecycle hooks;
- image prune and event streaming.

## Candidate

Use `bollard` as the primary Rust Docker Engine client. It is the established Rust client that targets the same daemon API over Unix sockets or TCP/HTTP and exposes asynchronous container, image, exec, network, and event APIs.

Before production code depends on it, verify on the exact pinned version that it supports:

- the repository's minimum supported Docker daemon/API;
- image pulls with complete error propagation;
- container configuration preservation and rollback naming;
- network endpoint priority fallback behavior;
- filtered event streaming and reconnect semantics;
- structured timeout/cancellation without a task surviving shutdown.

## Boundary

Do not translate the Python SDK model into Rust as a global client object. Define a narrow internal trait containing only Guerite operations, adapt Bollard behind it, and keep the test fixture deterministic. This boundary lets parity tests run without a Docker socket and lets the migration port read-only operations before mutating ones.

## Current decision

Dependency remains **candidate, not pinned** until the implementation begins. The private fixture intentionally validates Guerite's observable behavior without using a real Docker daemon. No real socket or container state is touched by the migration baseline.
