---
issue: "kentra-io/kafka-dq#2"
designSkip: false
type: feature
---

# Rule-evaluation engine library with a Confluent Data Quality Rules adapter

## Why

kafka-dq has no code yet, and everything the product will do — consumer-mode
monitoring now, preventive proxy-mode evaluation later — runs through one
shared rule-evaluation engine. Building that engine first establishes the
deployment-independent core every mode needs (a separate module with no
dependency on Kafka, on any deployment mode or on any JVM framework) and, with it, the project's
build and module layout.

## What Changes

- **New capability `rule-evaluation`** — an engine that evaluates a set of
  compiled rules against a single structured record and returns every finding
  it produced. Covers record-level and field-level CEL conditions, guard-based
  and tag-based field selection, evaluate-all (no short-circuit) semantics,
  compile-time rejection of malformed expressions, and per-rule containment of
  evaluation errors so one bad rule cannot silence the rest.
- **New capability `confluent-rule-import`** — an adapter that reads a
  Confluent Data Quality Rules `ruleSet` (as carried in Schema Registry schema
  metadata) and produces engine rules, preserving each rule's identity and
  disposition metadata (`name`, `doc`, `tags`, `params`, `onFailure`) so
  findings stay attributable. Domain rules only; migration rules, transforms,
  and rule types the adapter cannot represent are reported as explicit
  diagnostics rather than silently dropped or fatal to the whole import.
- The engine stays free of any single rule syntax: Confluent's `ruleSet` is one
  input dialect behind an adapter, not the engine's native model, so a second
  dialect can be added later without touching the engine.
- Initial project scaffolding this requires: Gradle build, module layout, JUnit
  5, and the ArchUnit tests that enforce layer boundaries and the engine's
  dependency whitelist, and the three-tier test layout. These carry no spec
  requirements of their own — they follow the project's standing architecture
  and testing rules (see the design's Context).

- **Rules are compiled against a record type.** kafka-dq is a schema-driven
  tool, so the engine compiles a rule set once per record type with static
  CEL types, and evaluates record values of that type. The record type is a
  neutral domain concept — field names, full names, type names, tags and
  nesting — not a Confluent or Avro one.

**Compatibility policy.** kafka-dq follows Confluent on rule *interpretation*
— how an `expr` is parsed, which fields a rule is offered, what each
expression binds, which defaults apply — and implements its own rule
*disposition*: Confluent enforces by failing serialization on the first
failure, kafka-dq reports every finding and never aborts a record. Confluent
is the default answer to any syntax or behaviour question in this scope, but
that knowledge is confined to the adapter; the engine stays free of any one
rule dialect so further dialects can be added. Where compatibility is
expensive it may be deferred, and deferred items are tracked together in one
issue. Confluent's observed behaviour is documented in
`docs/confluent-data-quality-rules-behaviour.md`.

Out of scope: any Kafka consumer, producer, or Schema Registry client (schemas
themselves are in scope, as the neutral record type above); projecting an
Avro, Protobuf or JSON Schema schema into that record type, together with the
Confluent field-selection rules that projection must implement; the
violations topic; the UI app; deserialization-failure reporting; rule
`TRANSFORM` execution. This change delivers a library and its adapter, nothing
that runs against a broker.

## Impact

- **New code.** Greenfield: the engine module, the Confluent adapter, and the
  Gradle/module scaffolding that hosts them. No existing code is modified —
  the repository currently contains only a README.
- **Dependencies.** CEL for the JVM (`dev.cel`) enters the engine's domain
  dependency whitelist; a YAML/JSON parser enters the adapter. Both must be
  open-source licensed, since kafka-dq is distributed as open source. The engine takes no dependency on
  `kafka-clients`, on Confluent's serializers, or on Spring
  (Spring is confined to the application layer, which this change does not
  build).
- **Architecture.** This change fixes the module layout every later change
  builds on, and is the first exercise of the hexagonal boundary and the
  three-tier test strategy. Two design-stage questions it forces open: how a
  record is represented to a framework-neutral engine, and whether the library
  is an internal build module or a separately published artifact (the latter
  was deliberately left undecided at founding).
- **Systems.** None — nothing is deployed by this change.
