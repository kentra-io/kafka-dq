---
id: ADR-0003
title: Use Spring Boot with spring-kafka for the application layer
date: 2026-08-20
status: accepted
source: "#1"
---

## Context and Problem Statement
ADR-0001 recorded the JVM framework as an unvalidated bet between Micronaut and
Quarkus, deferred to research. ADR-0002 retracted native-image compilation, which
removed the main reason that bet was framed around those two frameworks in the
first place. With the JVM as the runtime target, the question reopens on
different criteria: which framework best serves a Kafka-consuming, hexagonal
application whose domain must remain framework-neutral.

## Decision Drivers
- Kafka access should stay close to the native Apache client rather than being
  mediated by a messaging abstraction. kafka-dq needs direct control over
  deserialization, offsets, and failure handling.
- kafka-dq must be able to process records that fail to deserialize, because a
  deserialization failure is itself a data-quality finding rather than an error
  to be retried or skipped.
- The framework is confined to the application layer by
  ADR-0001/architecture/hexagonal-ports-and-adapters; the domain stays
  framework-neutral. This bounds both the cost of the choice and the cost of
  reversing it.
- kafka-dq is open source (ADR-0001/purpose/open-source), so framework
  familiarity across the wider Java community affects who can contribute.
- Existing fluency is with Spring Boot. This project's novelty should sit in the
  CEL and data-contract domain, not in the framework.
- Container footprint matters, because the consumer-mode deployment packages two
  applications into one container.

## Considered Options
- Spring Boot with spring-kafka.
- Micronaut with micronaut-kafka.
- Quarkus with SmallRye Reactive Messaging.
- No framework: plain Java on kafka-clients.

## Decision Outcome
Use Spring Boot, with spring-kafka for the Kafka adapters.

spring-kafka wraps the native Apache client rather than replacing it: listeners
receive a ConsumerRecord, byte[] payloads are available, and offset and
acknowledgement handling stay under application control. Its
ErrorHandlingDeserializer suits kafka-dq's central requirement directly — on a
deserialization failure it yields a null value plus a header carrying both the
cause and the raw bytes, so a malformed record arrives as data to be reported
rather than as an exception that stops the container.

Quarkus was rejected because SmallRye Reactive Messaging is a messaging
programming model rather than a thin client, which conflicts with the preference
for the native client and would mean confining more framework machinery, not
less. Its distinguishing Confluent Schema Registry extension mattered chiefly in
native mode, which ADR-0002 retracted.

Micronaut was the closer runner-up, with a thinner Kafka integration and roughly
half the JVM memory footprint. It was not chosen because Spring Boot's
deserialization-failure handling fits the problem better, because Spring Boot's
ubiquity lowers the barrier to outside contribution on an open-source project,
and because existing fluency reduces delivery risk on a greenfield codebase whose
difficulty lies in the domain rather than the plumbing.

Running without a framework was rejected as the more complex option rather than
the simpler one: it would mean owning configuration binding, lifecycle, and
dependency wiring by hand for no offsetting benefit now that native compilation
is not a goal.

The accepted cost is memory. Spring Boot runs roughly 200-350MB in JVM mode
against Micronaut's 80-150MB, and the consumer-mode container carries two
applications. If footprint later becomes a binding constraint, the packaging
decision should be re-examined before the framework decision, and the hexagonal
boundary keeps the framework replaceable.

This is a point-in-time decision and establishes no standing rule.
