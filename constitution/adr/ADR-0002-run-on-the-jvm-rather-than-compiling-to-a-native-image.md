---
id: ADR-0002
title: Run on the JVM rather than compiling to a native image
date: 2026-08-20
status: accepted
source: "#1"
---

## Context and Problem Statement
kafka-dq's engine is a long-running Kafka consumer that evaluates CEL rules per
record. Compilation to a GraalVM native image was an implicit assumption at
founding, carried inside the JVM-framework bet recorded in ADR-0001, on the
reasoning that a data-quality monitoring component should be lightweight and
high-performance. Research into that assumption found the two goals pull in
opposite directions for this particular workload, and that native compilation
carries costs specific to what kafka-dq does.

## Decision Drivers
- Sustained throughput matters; startup latency does not. The engine starts once
  and runs indefinitely, so the cold-start advantage of a native image is never
  collected, while the loss of JIT profile-guided re-optimisation is paid
  continuously.
- kafka-dq consumes topics it does not own. Kafka's `CompressionType.SNAPPY`
  uses `MethodHandle.invoke`, which GraalVM does not support, so native builds
  fail on Snappy-compressed records. Producer compression is chosen by the
  users being monitored, not by kafka-dq, so a native build would be unable to
  monitor a common class of real deployments.
- Confluent Data Quality Rules require `kafka-schema-rules` 7.4.0 or later,
  version-matched to the serializer. Quarkus documents native-mode support for
  the Confluent Avro serializer only through 7.3.x; the versions kafka-dq
  requires sit outside the tested matrix.
- Native builds require reachability metadata for reflective code, which the
  Confluent serializers and schema handling use heavily. That metadata would
  become a maintenance burden owned by this project.

## Considered Options
- Compile to a GraalVM native image.
- Run on the JVM with JIT compilation.
- Defer, and keep both paths open.

## Decision Outcome
Run on the JVM. Native image is retracted as a compilation target.

The deciding factor is workload shape rather than framework capability. For a
long-running consumer, JIT compilation reaches higher sustained throughput than
an AOT-compiled binary, and the startup and footprint advantages that justify
native compilation belong to short-lived workloads that kafka-dq is not. The
compression and Confluent-version problems above are further costs that would be
paid for a benefit this workload does not collect.

Deferring was rejected because keeping the native path open constrains dependency
and framework choices continuously, and retracting it unblocks the framework
choice recorded separately.

This is a point-in-time decision and establishes no standing rule. Reopening it
is legitimate, particularly if container footprint becomes a binding constraint,
since the consumer-mode deployment packages two applications in one container.
Anyone reopening it should measure throughput at a representative record rate
before assuming native compilation is an improvement.
