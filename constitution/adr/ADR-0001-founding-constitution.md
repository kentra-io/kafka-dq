---
id: ADR-0001
title: Founding constitution
date: 2026-08-20
status: accepted
source: bootstrap
---

## Context and Problem Statement
kafka-dq is a greenfield, open-source tool for live semantic data-quality validation of
Kafka topics. It implements existing, published data-quality rule standards — Confluent's
Data Quality Rules first — rather than defining a proprietary one, evaluating them against
streams whose schemas are registered in a schema registry. Assertions are made at field
level and at record level.

The product is planned in two evaluation modes: a detective consumer mode (a dockerized
Java application that consumes monitored topics and publishes violations) and a later
preventive mode that evaluates inline at a Kafka proxy. Only consumer mode is in scope for
the first iteration. Both modes are intended to share one rule-evaluation engine, which is
also the unit a third party could reuse.

Before planning starts, this repository needs a founding constitution so that recurring
decisions — how work is gated, what the project is allowed to become, and what is already
architecturally settled — are not re-litigated or re-explained on every change.

## Considered Options
Record only what is genuinely settled today, and keep unvalidated technology choices out of
the rules until they have been checked. The alternative — welding current intentions into
standing rules — was rejected: several of the choices below (the JVM framework, the
proxy-mode vehicle, whether the core module is ever published) are explicitly awaiting
research, and encoding them as rules would force superseding a founding record almost
immediately.

## Decision Outcome
Bootstrap with the standing rules below, covering the project's open-source commitment, its
planning process, its tooling version policy, its architectural shape, and its test
strategy. Everything still open is recorded as a deferred bet and deliberately carries no
normative force.

Point-in-time context, establishing no ongoing constraint:

- Live, streaming evaluation is the primary model. A batch mode is anticipated later to
  keep costs low in low-volume scenarios, so the live model is recorded as the current
  shape rather than as a constraint.
- Conformance to existing published rule standards (Confluent Data Quality Rules first,
  others intended to follow) is the current interoperability commitment — recorded rather
  than ruled, so a future standard's demands can be met without superseding a founding rule.
- Assertions are evaluated at field level and at record level.
- The first iteration builds the consumer mode only, packaged as one container carrying
  both the engine and the UI application.

## Rules

### purpose
#### open-source
kafka-dq is distributed as open source. Reject dependencies or design choices that would
prevent free redistribution of the library or the application.

### process
#### plan-via-spec-lifecycle
Every change to kafka-dq is planned as a `spec-lifecycle` change in the OpenSpec format and
clears its gates before implementation begins. Do not begin implementation from an
unplanned or ungated request.

### tooling
#### track-latest-spec-lifecycle
kafka-dq always uses the latest `spec-lifecycle` release. Do not pin a version floor or
ceiling, in tooling config or in this constitution.

### architecture
#### standalone-engine-library
The rule-evaluation engine is a separate module with no dependency on Kafka, on any
deployment mode, or on any JVM framework. Every deployment mode consumes it as a library.

#### hexagonal-ports-and-adapters
Each application is built as a hexagonal (ports and adapters) service. Dependencies point
inward: adapters depend on the domain, the domain depends on nothing. The domain holds
models, business logic, and port interfaces, and stays pure Java — no framework
annotations, no I/O. Adapters implement port interfaces and never depend on each other. A
single composition root wires the object graph with plain constructors; any framework in
use stays confined to that root.

#### archunit-enforces-layers
Layer boundaries are enforced by ArchUnit tests rather than by convention. Third-party
libraries are permitted in the domain only via an explicit whitelist in those tests; adding
a dependency means extending the whitelist, never introducing an undocumented exception.

#### apps-communicate-only-via-kafka
The engine and the UI are independent applications that communicate only via Kafka topics —
never through shared state, direct calls, or a shared database. The consumer-mode
deployment ships them as a single standalone container.

### testing
#### three-tier-tests
Tests are organised in three tiers: per-class unit tests mirroring the main source tree;
domain tests driven against in-memory fakes that implement the port interfaces, with no DI
container and no mocks; and integration tests that exercise real dependencies via
Testcontainers.

## Deferred bets
Each of the following is an unvalidated assumption, recorded so whoever validates it can
find it. None is a rule, and none should be treated as one until it has been checked and
promoted deliberately.

- **JVM framework — resolved, retained for history.** Originally deferred as a choice
  between Micronaut and Quarkus. Research retracted native-image compilation (ADR-0002),
  which reframed the question; Spring Boot with spring-kafka was then chosen (ADR-0003).
  No longer open.
- **Kroxylicious as the preventive-mode vehicle.** Preventive proxy-mode evaluation is part
  of the intended product shape, but Kroxylicious as the specific proxy is unvalidated, and
  is not to be built until the consumer-mode proof of concept is done.
- **Publication of the core module.** The engine is a separate internal module today.
  Whether it is ever published as an external artefact for third-party consumption is open.
- **Build variants.** Building engine-only images alongside engine+UI images is anticipated
  but deferred; the first iteration builds engine+UI only.
