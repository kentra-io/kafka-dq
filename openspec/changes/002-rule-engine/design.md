# Rule-evaluation engine library with a Confluent Data Quality Rules adapter — Design

## Context

kafka-dq has no code yet. This change builds the shared rule-evaluation engine
every deployment mode will consume as a library,
a Confluent Data Quality Rules adapter that turns a schema's data contract into
engine rules, and the Gradle scaffolding that hosts both.

Inputs this design is bound by:

- **Specs** — `rule-evaluation` (the engine) and `confluent-rule-import` (the
  adapter), both approved at gate 1.
- **Compatibility policy** (proposal): follow Confluent on rule
  *interpretation*, own the rule *disposition*; Confluent knowledge stays in
  the adapter; the engine is dialect-neutral. Confluent's behaviour is
  documented in `docs/confluent-data-quality-rules-behaviour.md`; deferred
  compatibility items are grouped in kentra-io/kafka-dq#3.
- **Schema-driven, statically typed.** Rules are compiled once per record type
  with static CEL types, not evaluated as dynamically typed expressions.
- **Standing rules**: open-source dependencies only, since kafka-dq is
  distributed as open source; the engine is a separate module free of Kafka,
  deployment modes and JVM frameworks; hexagonal layers enforced by ArchUnit
  tests with an explicit dependency whitelist; three-tier tests (per-class
  unit, domain tests against in-memory fakes, integration via Testcontainers);
  runs on the JVM, not as a native image; applications use Spring Boot with
  Spring Kafka, confined to the application layer (not exercised here).
- **Architecture skill**: `java-hexagonal`, single-use-case variant
  (authoritative for kafka-dq).

## Goals / Non-Goals

**Goals:**

- A framework-free engine module that compiles a rule set against a neutral
  record type and evaluates record values of that type, reporting every
  finding and error outcome.
- A Confluent adapter that imports `domainRules` from a registry schema
  payload, with a diagnostic for everything it does not import.
- Gradle build, module layout and ArchUnit tests that every later change
  builds on.

**Non-Goals:**

- Projecting Avro / Protobuf / JSON Schema into the record type (and the
  Confluent field-selection rules that projection owns) — deferred, see #3.
- Schema Registry client, Kafka consumer/producer, violations topic, UI.
- `TRANSFORM` rules, migration and encoding rules, `enableAt` environments.
- Publishing the library as a separate artifact — the modules are internal
  and unpublished; the publication question stays open.
- Caching compiled rule sets per schema id — that is the caller's job.

## Decisions

### D1. Two Gradle modules: `:engine` and `:confluent-rules`

`:engine` depends only on CEL (`dev.cel`); `:confluent-rules` depends on
`:engine` and Jackson. Neither is published.

*Alternatives:* one module with the adapter as a package (rejected — the
engine's dependency whitelist would have to admit Jackson, and "engine is a
separate module" is a standing rule); an adapter module per
serialisation format (premature — projection is out of scope).

### D2. Compile-then-evaluate API

```java
RuleSet ruleSet = RuleSet.compile(recordType, rules);   // throws RuleCompilationException
EvaluationResult result = ruleSet.evaluate(recordValue);
```

`RuleSet.compile` rejects the set if any rule fails and the exception lists
**every** failing rule, not only the first. A second, per-rule seam lets a
caller decide rule by rule:

```java
RuleCompilation c = RuleCompiler.compile(recordType, rule);  // Compiled | Rejected(reason)
RuleSet ruleSet = RuleSet.of(recordType, compiledRules);
```

The adapter uses the per-rule seam so a rule that does not compile is
omitted with a diagnostic instead of failing the import. A compiled `RuleSet`
is immutable and thread-safe; the engine does not cache — a caller keeps one
per schema id.

*Alternatives:* evaluate-with-rules (`engine.evaluate(rules, record)`, compiling
lazily as Confluent does — rejected: pushes compile failures to evaluation
time, contrary to the spec); a mutable builder (rejected — two static
factories are enough).

### D3. Neutral record type, separate from record values

`RecordType` describes shape only: its fields, and per field a name, full
name, type name, tags, value type, nullability and an `evaluable` flag. Value
types are a small sealed hierarchy — primitive (`BOOL`, `INT`, `DOUBLE`,
`STRING`, `BYTES`), nested record, list of, map of (string keys).

`fullName` and `typeName` are **opaque strings** supplied by whoever builds
the record type; the engine never derives or validates them. No Confluent
or Avro concept enters the domain — the earlier idea of a `typeName` enum was
withdrawn under the adapter-containment policy.

`RecordValue` is an interface — `Object get(String fieldName)` returning a
Java primitive wrapper / `String` / `byte[]`, a nested `RecordValue`, a
`List` or a `Map`. A future Avro adapter can wrap `GenericRecord` without
copying.

*Alternatives:* a single combined type+value tree (rejected — the type is
needed at compile time, before any value exists); `Map<String, Object>` as
the value model (rejected — forces a copy per record); codegen + marker
interface on generated classes (rejected at refine — projection is a later
adapter).

### D4. Traversal

The engine walks a record value following its record type, in declaration
order:

- a nested record is recursed into and is never itself offered;
- a list or map of records is recursed into, element by element;
- an evaluable field is offered to field-level rules; a list or map of
  primitives is bound whole as `value`.

Offering collection elements individually, as Confluent does, is a
projection question and is deferred in #3. Outcomes are ordered by rule
order, then traversal order, so results are deterministic.

### D5. Static CEL typing via cel-java struct types

Each `RecordType` becomes a CEL struct type (cel-java `StructType` with a
field resolver); record values are exposed to CEL through a
`CelValueProvider` over `RecordValue`. Struct types get synthetic internal
names, so opaque record names never have to be valid CEL identifiers.

Bindings:

- record-level: `message` (the root record type);
- field-level: `name`, `fullName`, `typeName` (`string`), `tags`
  (`list(string)`), `value` (the field's value type), `message` (the
  containing record's struct type).

CEL is isolated in one package, `…engine.domain.logic.cel`; nothing else in
the domain imports `dev.cel`.

*Alternatives:* `dyn` for `value` and `message` (rejected — the user chose
static types: the system is schema-driven); converting records to protobuf
messages (rejected — needs a descriptor pipeline and copies every record).

### D6. Field rules compile per (value type, containing record) pair

The chosen option A. A guard is decided only at evaluation time, so a
field-level rule is type-checked once for each distinct (value type,
containing record type) pair among the fields it can be offered after its
tag filter. Per pair the result is a program or a held-back type error.

- Rejected at compile: parse failure; no guard and the condition fails for
  any pair; guard or condition fails for every pair.
- Compiled with a held-back error: a guarded condition fitting some pairs —
  e.g. `typeName == 'STRING' ; value.size() > 3`. If the guard admits a
  field of a non-fitting pair, that field yields an error outcome.
- A guard failing for a pair skips fields of that pair.
- A rule offered no field at all compiles and never fires.

Cost: one class plus a map lookup per field; pairs per rule are typically
well under 20.

*Alternatives:* `dyn` for `value` (B — loses static checking); strict
type-check against every offered field (C — rejects Confluent's canonical
guarded rules).

### D7. Outcomes

`EvaluationResult` holds two lists of distinct types: `Finding`s (condition
false) and `ErrorOutcome`s (runtime error, null / non-boolean, held-back type
error). Each carries the rule name, its `RuleMetadata` unchanged, and the
field's full name for field rules (absent for record rules). A guard that
errors or returns anything but `true` produces nothing.

### D8. Rule model and metadata

`Rule` is sealed: `RecordRule` and `FieldRule` (the latter adds selector
tags). Both carry a name, an optional guard, a condition, a `disabled` flag
and `RuleMetadata` — `doc`, `mode`, `tags`, `params`, `onFailure`,
`onSuccess`, `failureMessage`, all opaque to the engine (it never
interprets `mode`; it carries it so outcomes stay attributable). The adapter computes
`failureMessage` (`doc`, else `Expr failed: '<expr>'`) and splits the guard;
the engine never sees Confluent's `;` syntax.

### D9. Adapter input and parsing

The adapter takes the registry schema payload as JSON (`ruleSet` and
`metadata`; `schema` is ignored) plus a `RecordType`, and returns
`ImportResult(RuleSet, List<Diagnostic>)`. A document that is not
well-formed JSON fails the whole import with an unchecked
`ConfluentImportException` wrapping the parse failure, so Jackson's
exception types never reach callers; every other problem is a diagnostic.
Jackson databind parses into
kafka-dq's own DTOs — no Confluent artifacts (the Confluent Community Licence
conflicts with the open-source rule). All Confluent defaults, guard splitting,
the `cel.ignore.guard.separator` lookup, name validation, mode/kind
filtering and `enableAt` handling live in the adapter.

*Alternatives:* depend on Confluent's `schema-registry-client` model classes
(rejected — licence); YAML input (dropped — the registry payload is JSON).

### D10. Package layout and ArchUnit

Package root `io.kentra.kafkadq`. The engine is a library with no I/O and no
ports, so it has only the domain half of the `java-hexagonal` single-use-case
layout (`domain.model`, `domain.logic`); `application.*` appears when the
first kafka-dq application is built. The adapter module translates an
external contract into domain objects and has no port to implement.

ArchUnit:

- `:engine` — `domain.model` depends on `java..` only; `domain.logic` on
  `java..` and `domain.model`; `domain.logic.cel` may additionally use
  `dev.cel..` and the Guava / protobuf types CEL exposes in its API
  (per-package whitelist, as the skill allows); no class depends on
  `org.apache.kafka..`, `org.springframework..` or `com.fasterxml..`.
- `:confluent-rules` — may use `:engine`'s public model and logic but not
  `…engine.domain.logic.cel..`, and does not import `dev.cel..`.

### D11. Build and tests

Java 21 toolchain, Gradle Kotlin DSL with wrapper, `gradle/libs.versions.toml`;
JUnit 5 + AssertJ + ArchUnit; dependency versions are the latest at
implementation (cel-java ≥ 0.14.0). All dependencies are Apache-2.0 (Guava,
protobuf-java: Apache-2.0 / BSD-3).

Tests (the three tiers of the standing testing rule):

- tier 1 — per-class unit tests for classes with branching (traversal, pair
  compilation, guard splitting, rule mapping, name validation);
- tier 2 — every spec scenario driven against the real engine / real
  adapter, with record types and a map-backed `RecordValue` fake under
  `engine/src/testFixtures/java/**/domain/fake/` (Gradle `java-test-fixtures`,
  so the adapter's tests reuse them);
- tier 3 — none: nothing here performs I/O, so there is nothing to put in a
  container.

## Components & Interfaces

Paths are relative to the repository root; `E` = `engine/src/main/java/io/kentra/kafkadq/engine`,
`C` = `confluent-rules/src/main/java/io/kentra/kafkadq/confluent`.

| Component | File | Responsibility |
|---|---|---|
| Gradle build | `settings.gradle.kts`, `build.gradle.kts`, `gradle/libs.versions.toml`, `gradle/wrapper/*`, `engine/build.gradle.kts`, `confluent-rules/build.gradle.kts` | Two modules, Java 21 toolchain (auto-provisioned by the foojay toolchain resolver in settings), version catalog, test dependencies, `java-test-fixtures` on `:engine`. |
| `RecordType` | `E/domain/model/RecordType.java` | Record shape: name + ordered `FieldType`s. |
| `FieldType` | `E/domain/model/FieldType.java` | name, fullName, typeName, tags, `ValueType`, nullable, evaluable. |
| `ValueType` | `E/domain/model/ValueType.java` | Sealed: `Primitive(PrimitiveKind)`, `Record(RecordType)`, `ListOf`, `MapOf`. |
| `PrimitiveKind` | `E/domain/model/PrimitiveKind.java` | `BOOL`, `INT`, `DOUBLE`, `STRING`, `BYTES`. |
| `RecordValue` | `E/domain/model/RecordValue.java` | Interface: `Object get(String fieldName)`. |
| `Rule` | `E/domain/model/Rule.java` | Sealed `RecordRule` / `FieldRule`: name, optional guard, condition, disabled, metadata (+ selector tags). |
| `RuleMetadata` | `E/domain/model/RuleMetadata.java` | Opaque doc, mode, tags, params, onFailure, onSuccess, failureMessage. |
| `Finding` | `E/domain/model/Finding.java` | Rule name, metadata, optional field full name. |
| `ErrorOutcome` | `E/domain/model/ErrorOutcome.java` | As `Finding` plus a reason. |
| `EvaluationResult` | `E/domain/model/EvaluationResult.java` | `List<Finding>`, `List<ErrorOutcome>`. |
| `RuleSet` | `E/domain/logic/RuleSet.java` | `compile(RecordType, List<Rule>)`, `of(RecordType, List<CompiledRule>)`, `evaluate(RecordValue) → EvaluationResult`. |
| `RuleCompiler` | `E/domain/logic/RuleCompiler.java` | `compile(RecordType, Rule) → RuleCompilation`; applies the tag filter and the rejection rules of D6. |
| `RuleCompilation` | `E/domain/logic/RuleCompilation.java` | Sealed `Compiled(CompiledRule)` / `Rejected(Rule, String reason)`. |
| `CompiledRule` | `E/domain/logic/CompiledRule.java` | A rule plus its compiled programs (per pair for field rules); evaluates one record or field. |
| `RuleCompilationException` | `E/domain/logic/RuleCompilationException.java` | Unchecked; lists every rejected rule and reason. |
| `FieldWalker` | `E/domain/logic/FieldWalker.java` | D4 traversal: yields each evaluable field with its value and containing record. |
| `CelTypes` | `E/domain/logic/cel/CelTypes.java` | `RecordType`/`ValueType` → CEL types; synthetic struct names. |
| `RecordValueProvider` | `E/domain/logic/cel/RecordValueProvider.java` | `CelValueProvider` exposing `RecordValue` as CEL struct values. |
| `CelExpressionCompiler` | `E/domain/logic/cel/CelExpressionCompiler.java` | Builds a CEL environment per binding set; compiles guard/condition; returns program or type-check error. |
| `ConfluentRuleImporter` | `C/ConfluentRuleImporter.java` | `importRules(String payloadJson, RecordType) → ImportResult`. |
| `ConfluentImportException` | `C/ConfluentImportException.java` | Unchecked; the payload is not well-formed JSON — wraps the parse failure. |
| `ImportResult` | `C/ImportResult.java` | `RuleSet`, `List<Diagnostic>`. |
| `Diagnostic` | `C/Diagnostic.java` | Optional rule name, source list, reason. |
| DTOs | `C/dto/SchemaPayloadDto.java`, `RuleSetDto.java`, `RuleDto.java`, `MetadataDto.java` | Jackson view of the payload. |
| `RuleMapper` | `C/RuleMapper.java` | `RuleDto` → engine `Rule`: defaults, kind/mode/type filtering, failure message, action pairs. |
| `GuardSplitter` | `C/GuardSplitter.java` | First `;`, blank guard, `cel.ignore.guard.separator` (params, then metadata properties). |
| `RuleNameValidator` | `C/RuleNameValidator.java` | Confluent name rule (letter/`_` start; letters, digits, `_`, `-`; ≤ 256). |
| Engine ArchUnit test | `engine/src/test/java/io/kentra/kafkadq/engine/ArchitectureTest.java` | D10 whitelist rules for the engine. |
| Adapter ArchUnit test | `confluent-rules/src/test/java/io/kentra/kafkadq/confluent/ArchitectureTest.java` | Adapter may not reach into `…logic.cel` or `dev.cel`. |
| Test fakes | `engine/src/testFixtures/java/io/kentra/kafkadq/engine/domain/fake/MapRecordValue.java`, `RecordTypes.java` | Map-backed values and record-type fixtures for scenario tests. |

## NFR Discharge

- (none declared)

Standing rules this change exercises for the first time are
discharged by D1 and D10 (standalone engine module, ArchUnit whitelist) and
D11 (three-tier tests; tier 3 intentionally empty because nothing performs
I/O).

## Risks / Trade-offs

- **cel-java struct-type API is thinly documented** (`StructType` field
  resolver + `CelValueProvider`). → The first milestone proves it with a
  record-level and a nested field-level rule before anything else is built;
  fallback is converting `RecordValue` to CEL maps with declared map types,
  at a per-record copy cost.
- **Nullable fields.** A static `string` bound to a null value can make a
  condition error at runtime. → It becomes an error outcome, as in Confluent;
  covered by a scenario test.
- **`typeName` vocabulary is decided by projection, not by the engine.**
  Confluent guards such as `typeName == 'STRING'` only work once the Avro
  projection emits Confluent's names. → Tracked in #3; the engine treats the
  string as opaque.
- **Per-pair compilation** makes compile cost proportional to rules × pairs.
  → Bounded by distinct field types per schema; done once per schema.
- **A compiled rule can still error at runtime** for a guarded field whose
  type the condition doesn't fit. → Reported as an error outcome, matching
  Confluent; the spec states it.
- **CEL pulls Guava and protobuf-java** onto the engine's classpath. → Both
  are permissive; their use is confined to `…logic.cel` by ArchUnit.
