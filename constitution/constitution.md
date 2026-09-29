<!--
  GENERATED FILE -- projection of the ADR log in constitution/adr/.
  Do not hand-edit; changes will be overwritten by the next "constitution
  regen". Only the rules (## Rules entries) of active ADRs project here; to
  change a rule, add, supersede, or deprecate an ADR instead.
-->

# Constitution

The source of truth for this project's standing technical decisions — how
recurring problems are solved (architecture, mapping, testing, process) — so
that requirements can stay functional and need not re-explain implementation
choices.

## purpose

### open-source

kafka-dq is distributed as open source. Reject dependencies or design choices that would
prevent free redistribution of the library or the application.

ADR-0001 · 2026-08-20 · source bootstrap

## architecture

### standalone-engine-library

The rule-evaluation engine is a separate module with no dependency on Kafka, on any
deployment mode, or on any JVM framework. Every deployment mode consumes it as a library.

ADR-0001 · 2026-08-20 · source bootstrap

### hexagonal-ports-and-adapters

Each application is built as a hexagonal (ports and adapters) service. Dependencies point
inward: adapters depend on the domain, the domain depends on nothing. The domain holds
models, business logic, and port interfaces, and stays pure Java — no framework
annotations, no I/O. Adapters implement port interfaces and never depend on each other. A
single composition root wires the object graph with plain constructors; any framework in
use stays confined to that root.

ADR-0001 · 2026-08-20 · source bootstrap

### archunit-enforces-layers

Layer boundaries are enforced by ArchUnit tests rather than by convention. Third-party
libraries are permitted in the domain only via an explicit whitelist in those tests; adding
a dependency means extending the whitelist, never introducing an undocumented exception.

ADR-0001 · 2026-08-20 · source bootstrap

### apps-communicate-only-via-kafka

The engine and the UI are independent applications that communicate only via Kafka topics —
never through shared state, direct calls, or a shared database. The consumer-mode
deployment ships them as a single standalone container.

ADR-0001 · 2026-08-20 · source bootstrap

## testing

### three-tier-tests

Tests are organised in three tiers: per-class unit tests mirroring the main source tree;
domain tests driven against in-memory fakes that implement the port interfaces, with no DI
container and no mocks; and integration tests that exercise real dependencies via
Testcontainers.

ADR-0001 · 2026-08-20 · source bootstrap

## process

### plan-via-spec-lifecycle

Every change to kafka-dq is planned as a `spec-lifecycle` change in the OpenSpec format and
clears its gates before implementation begins. Do not begin implementation from an
unplanned or ungated request.

ADR-0001 · 2026-08-20 · source bootstrap

## tooling

### track-latest-spec-lifecycle

kafka-dq always uses the latest `spec-lifecycle` release. Do not pin a version floor or
ceiling, in tooling config or in this constitution.

ADR-0001 · 2026-08-20 · source bootstrap
