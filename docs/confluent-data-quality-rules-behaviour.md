# Confluent Data Quality Rules — observed behaviour

Reference for kafka-dq's Confluent compatibility work. It records what
Confluent's implementation of Data Quality Rules actually does, read from
source, so that kafka-dq's adapters can follow it and so that every place we
diverge is a decision rather than an accident.

**Compatibility policy** (from change `002-rule-engine`): kafka-dq follows
Confluent on rule *interpretation* — parsing, field selection, bindings,
defaults — and implements its own rule *disposition*: Confluent enforces by
failing serialization, kafka-dq reports every finding and never aborts a
record. Confluent-specific knowledge lives in adapters; the engine stays
dialect-neutral.

**Source.** `confluentinc/schema-registry`, read at `master` on 2026-09-25;
pinned for citations at
[`556d11f`](https://github.com/confluentinc/schema-registry/tree/556d11fcae2fc125620f3458a56ad9ecb814dc4e).
Paths below are relative to that tree. Line numbers are from the audit and may
drift by a few lines against the pin — search for the quoted code. Also
consulted: the [data contracts documentation](https://docs.confluent.io/platform/current/schema-registry/fundamentals/data-contracts.html)
and Robert Yokota's
[*Understanding CEL in Data Contract Rules*](https://yokota.blog/2023/10/01/understanding-cel-in-data-contract-rules/).

Each behaviour is tagged with kafka-dq's position:
**[follow]** implemented as Confluent does · **[diverge]** deliberate
difference · **[deferred]** not yet implemented, tracked in the deferred
compatibility issue.

---

## 1. Where rules and tags live

A registered schema is a JSON payload; the rules are a **sibling** of the
schema text, not part of it:

```json
{
  "schemaType": "AVRO",
  "schema": "...",
  "references": [...],
  "metadata": { "tags": {...}, "properties": {...} },
  "ruleSet":  { "migrationRules": [...], "domainRules": [...], "encodingRules": [...] }
}
```

Consequence: code generated from the schema text never sees the rules. Rules
must be read from the registry's schema object at runtime.

Field tags come from two places, merged (§6.4):

- **Inline** in the schema text — Avro `"confluent:tags": ["PII"]` on a field.
- **External** in `metadata.tags`, keyed by a `fullName` pattern:
  `{"MyRecord.ssn": ["PII"]}`, with wildcards.

## 2. The rule model

`client/.../rules/Rule.java`, `RuleSet.java`, `RuleKind.java`, `RuleMode.java`.

| Field | Required | Default when absent |
|---|---|---|
| `name` | **yes** | — |
| `type` | **yes** | — |
| `kind` | no | **`TRANSFORM`** (`Rule.java:72`) |
| `mode` | no | **`WRITEREAD`** (`Rule.java:73`) |
| `expr` | no | — |
| `doc`, `tags`, `params` | no | empty |
| `onSuccess` | no | no action runs (equivalent to `NONE`) |
| `onFailure` | no | `ERROR` |
| `disabled` | no | `false` |

`Rule.validate()` (`Rule.java:251-258`) requires only `name` and `type`, and
validates `onSuccess`/`onFailure` against the mode. Names must start with a
letter or `_`, continue with letters, digits, `_` or `-`, and be at most 256
characters (`Rule.java:260-281`). **[follow]**

Note the `kind` default: a rule with no `kind` is a **transform**, not a
condition. **[follow]**

- **Kinds:** `CONDITION`, `TRANSFORM`. **[follow — CONDITION only; TRANSFORM
  execution is out of scope]**
- **Modes:** domain `WRITE`, `READ`, `WRITEREAD`; migration `UPGRADE`,
  `DOWNGRADE`, `UPDOWN`. For `WRITEREAD` and `UPDOWN`, an action may be a
  comma-separated pair, e.g. `"NONE,ERROR"`, split per direction
  (`AbstractKafkaSchemaSerDe.java:1144-1162`). **[follow — carried through
  unchanged]**
- **Buckets:** `migrationRules`, `domainRules`, and `encodingRules`
  (`RuleSet.java:45-47`, `107-118`). The *list* decides the phase; `encodingRules`
  run at the encoding phase against the serialized payload. **[follow —
  domainRules only are conditions over records; others reported and skipped]**

## 3. Where and when rules run

Rules execute **client-side, inside Confluent's serializers and
deserializers** — module `schema-rules` (Maven `io.confluent:kafka-schema-rules`).
The registry itself executes nothing.

### 3.1 Selection by mode

`mode` is a **selector** matched against the invocation's direction
(`AbstractKafkaSchemaSerDe.java:847-869`): `WRITEREAD` runs on write or read,
`UPDOWN` on upgrade or downgrade, otherwise exact equality. A `domainRules`
entry with `mode: UPGRADE` is simply never selected — it is skipped, not an
error. **[follow — not imported, reported]**

READ-direction rules run in **reverse order**, as do DOWNGRADE migrations
(`AbstractKafkaSchemaSerDe.java:814-816`, `824-828`). **[diverge — order is
irrelevant when every rule is evaluated and none aborts]**

### 3.2 Disabling — three layers

`isDisabled` (`AbstractKafkaSchemaSerDe.java:1063-1075`) checks, in order:

1. Client configuration overrides — by rule name, then `_<type>_`, then
   `_default_`.
2. The ruleSet-level `enableAt` execution environment: `NONE` disables every
   rule; any value other than `ALL` disables unless it equals the client's
   environment.
3. The rule's own `disabled` flag.

A DLQ replay header also suppresses the named rule (`:1088-1098`).

kafka-dq: rule `disabled` **[follow]**; `enableAt: NONE` **[follow]**;
`enableAt` naming a specific environment **[deferred]** — imported as if
`ALL`, with a diagnostic; client-config overrides and DLQ replay suppression
not applicable (kafka-dq is not a Confluent client).

### 3.3 Disposition

On the result of each rule (`AbstractKafkaSchemaSerDe.java:874-899`):

- **CONDITION** fails only when the output is exactly `Boolean.FALSE`
  (`:874-879`).
- Failure runs the `onFailure` action — `ERROR` (throws
  `SerializationException`), `DLQ` (Java clients only), `NONE`, or a custom
  action. Success runs `onSuccess`.
- `ERROR` throws an unchecked exception that escapes the loop over rules
  (`:891-894`, `:1136-1140`): **the first failing rule aborts the record and
  no further rules are evaluated.**
- No executor registered for a rule's `type` → a `RuleException("Could not
  find rule executor of type …")` routed to `onFailure` (`:895-899`) — i.e.
  with the default, **the record fails.**
- A non-throwing reporting path exists: `RuleResult` collection
  (`appendRuleResult`, `:905-`), the nearest Confluent analogue of kafka-dq's
  findings.
- `onSuccess`/`onFailure` are client-config-overridable by rule name,
  `_<type>_`, `_default_` (`:1028-1044`).

kafka-dq **[diverge]** on all of this: every rule is evaluated, every failure
is reported, nothing aborts; an unsupported type is reported and skipped;
`onSuccess`/`onFailure` are carried as metadata for the caller to act on.

Failure message: `RuleConditionException` uses the rule's `doc` when present,
else `Expr failed: '<expr>'` (`RuleConditionException.java:30-38`).
**[follow]**

## 4. The guard

`CelExecutor.evaluateWithGuard` (`schema-rules/.../cel/CelExecutor.java:415-438`)
— applies to **both `CEL` and `CEL_FIELD`** rules:

```java
String expr = ctx.rule().getExpr();
boolean ignoreGuard = Boolean.parseBoolean(ctx.getParameter(CEL_IGNORE_GUARD_SEPARATOR));
if (!ignoreGuard) {
  int index = expr.indexOf(';');
  if (index >= 0) {
    String guard = expr.substring(0, index);
    if (!guard.trim().isEmpty()) {
      Object guardResult = Boolean.FALSE;
      try { guardResult = evaluate(ctx, guard, b); }
      catch (RuleException e) { /* exception in guard is treated as false */ }
      if (!Boolean.TRUE.equals(guardResult)) {
        return ctx.rule().getKind() == RuleKind.CONDITION ? Boolean.TRUE : b.obj();
      }
    }
    expr = expr.substring(index + 1);
  }
}
return evaluate(ctx, expr, b);
```

- The guard is **optional**. No `;` → the whole `expr` is the body. A blank
  guard before `;` → unguarded. **[follow]**
- Split is at the **first** `;`, naively — a `;` inside a string literal
  splits too. **[follow]**
- `cel.ignore.guard.separator = true` disables splitting. It resolves via
  `ctx.getParameter`: the rule's `params` first, then the schema's
  `metadata.properties` (`RuleContext.java:240-257`). **[follow]**
- A guard that **throws** is treated as false. A guard returning anything
  other than exactly `Boolean.TRUE` skips the body. **[follow]**
- A skipped CONDITION returns `Boolean.TRUE` — i.e. **counts as a pass.**
  **[follow]**
- Splitting happens at **runtime**, on every evaluation. **[diverge —
  kafka-dq splits at import, which is equivalent because `expr` and the
  parameter sources are fixed per schema version]**

## 5. `CEL` — record-level rules

`CelExecutor.java:237`: the record is bound as `message` and nothing else.
**[follow]**

## 6. `CEL_FIELD` — field-level rules

`schema-rules/.../cel/CelFieldExecutor.java`, driven by each format's walker:
`AvroSchema.java`, `ProtobufSchema.java`, `JsonSchema.java`.

### 6.1 Which fields a rule is offered

**Only primitive-typed fields reach the rule** (`CelFieldExecutor.java:61-65`):

```java
if (!fieldCtx.getType().isPrimitive()) {
  // CEL field transforms only apply to primitive types
  return fieldValue;
}
```

Primitive = `STRING, BYTES, INT, LONG, FLOAT, DOUBLE, BOOLEAN, NULL`
(`RuleContext.java:395-410`).

- **Records** are recursed into, never offered themselves.
- **Arrays and maps** push **no new field context**. Each element is recursed
  under the *parent field's* context, whose type is overwritten with the
  element's type (`AvroSchema.java:638-640`, `648-665`). So for
  `emails: array<string>` the rule fires **once per element**, each with
  `name == "emails"`, the parent's `fullName` (**no index**) and
  `typeName == "STRING"`.
- **Map keys are never visited**; values are (`AvroSchema.java:648-665`;
  Protobuf skips map keys explicitly, `ProtobufSchema.java:2964-2970`).
- **Unions** resolve to the branch in use; the rule sees the branch's type.
- **Avro `enum` and `fixed`** are not primitive — **invisible** to
  `CEL_FIELD` rules. `bytes` is visible.

A rule with no `tags` is offered every primitive field. A guard testing
`typeName == 'RECORD'` or `'ARRAY'` can never match.

kafka-dq: **[deferred]** — this is a record-projection concern. The engine
offers whatever fields the record type marks evaluable; the Avro projection
must mark exactly these.

### 6.2 Bindings

`CelFieldExecutor.java:108-117`:

| Variable | Value |
|---|---|
| `value` | the field value; `null` binds as protobuf `NULL_VALUE`, not CEL `null` |
| `name` | the field's simple name |
| `fullName` | see §6.3 |
| `typeName` | see §6.4 — the **resolved** type |
| `tags` | a **list** of the field's merged tags |
| `message` | the **immediately containing** record (`fieldCtx.getContainingMessage()`, `:66`) — not the root |

Real rules use `message` inside field rules, e.g.
`name == "fullName" ; value == "" ? message.name + " " + message.lastName : value`
(`CelExecutorTest.java:1849`). **[follow]**

### 6.3 `fullName` — not a root path

- **Avro:** `recordSchema.getFullName() + "." + f.name()` (`AvroSchema.java:682`)
  — the *declaring* record's namespace-qualified name plus the field. For
  root `com.acme.User` with field `address` of type `com.acme.Address`, the
  nested `zip` is **`com.acme.Address.zip`** — not `address.zip`, not
  `com.acme.User.address.zip`.
- **Protobuf:** the field descriptor's full name — same shape, proto FQN
  (`ProtobufSchema.java:2979-2980`).
- **JSON Schema:** a **root path** — `$` (`JsonSchema.java:1113`), then
  `path.property` (`:1182`), with array indices `path[i]` (`:1170`), e.g.
  `$.orders[0].total`.

The vocabulary differs by format, so a rule keyed on `fullName` does not port
between Avro/Protobuf and JSON Schema. Rules in the wild are written against
these exact strings (`fullName == 'com.acme.Address.zip'`).

kafka-dq: **[deferred]** — produced by the record projection; the engine
treats `fullName` as opaque and reports it unchanged.

### 6.4 `typeName` vocabulary

`put("typeName", fieldCtx.getType().name())` (`CelFieldExecutor.java:113`) over
the closed enum `RuleContext.Type` (`RuleContext.java:395-410`):
`RECORD, ENUM, ARRAY, MAP, COMBINED, NULLABLE, FIXED, STRING, BYTES, INT, LONG,
FLOAT, DOUBLE, BOOLEAN, NULL`.

Mappings: Avro `AvroSchema.java:961-999`, Protobuf
`ProtobufSchema.java:3470-3511`, JSON `JsonSchema.java:1478-1504`. Same enum,
different coverage:

- Protobuf never emits `ARRAY`, `NULLABLE`, `COMBINED` or `FIXED`; repeated
  fields report the element type. `google.protobuf.Timestamp` reports `LONG`;
  Decimal reports `BYTES` (`ProtobufSchema.java:3478-3481`).
- Avro emits `NULLABLE` only for a two-branch union containing `null`, else
  `COMBINED`.
- JSON emits `MAP` for an object schema that is a map.

Because the walker overwrites the context type (§6.1), a guard only ever sees
a primitive name in practice.

kafka-dq: **[deferred]** — the vocabulary belongs to the projection; the
engine treats `typeName` as an opaque string.

### 6.5 Tags — merge, filter, wildcards

`RuleContext.java:271-282`:

```java
Set<String> metadataTags = getTags(fullName);
if (!metadataTags.isEmpty()) { tags = new HashSet<>(tags); tags.addAll(metadataTags); }
Set<String> ruleTags = rule().getTags();
if (!type.isPrimitive() || ruleTags.isEmpty() || !disjoint(tags, ruleTags)) {
  return new FieldContext(...);
} else { return null; }
```

- **Merge:** inline tags ∪ `metadata.tags` matches. **[deferred — projection]**
- **Filter:** a rule's `tags` select fields carrying **at least one** of them
  (OR); a rule with no tags selects all. Applied **before** the guard, and
  re-applied at the leaf by each walker (`AvroSchema.java:704-711`,
  `ProtobufSchema.java:3013-3019`, `JsonSchema.java:1214-1223`) — the second
  check is what filters array elements and union branches. **[follow — engine]**
- **Wildcards** in `metadata.tags` keys are matched against `fullName`
  (`RuleContext.java:226-238`, `WildcardMatcher`): `?` one character, `*`
  one-or-more within a `.`-bounded segment, `**` across segments. So
  `alice.bob*` does not match `alice.bob.eve`; `alice.bob**` does.
  **[deferred — projection]**

### 6.6 Pass, fail, and early exit

- Only `Boolean.FALSE` fails. **Non-boolean, `null` and `NullValue` results
  pass** (`AvroSchema.java:692`; `CelExecutor.java:252-258`). **[diverge —
  kafka-dq requires a boolean at compile time and reports a runtime
  non-boolean or null as an error outcome]**
- The first failing field **throws out of the walk** (`AvroSchema.java:691-694`;
  same in `ProtobufSchema.java:3000-3003`, `JsonSchema.java:1192-1195`). At most
  one field violation per rule per record is ever observed, and the exception
  carries **no field path** (`RuleConditionException.java:26-38`).
  **[diverge — kafka-dq reports every violating field, with its full name]**
- **Bug:** the `Boolean.FALSE.equals` check sits in the record branch and
  receives the array branch's `List` return value, never a `Boolean`
  (`AvroSchema.java:653-655` → `690-694`). **A condition violated by an array
  element never fails.** **[diverge — kafka-dq reports it]**

## 7. Compilation

- Compilation is **lazy**, inside evaluation, through a Guava cache
  (`CelExecutor.java:445-452`).
- The cache key is the expression **plus declared types derived from the
  current record's actual values** (`CelUtils.java:492-498`). The same rule
  can compile for one record and fail for the next (e.g. `value` null vs
  string).
- Avro records fall back from a struct type to a dynamic map
  (`CelUtils.java:204-207`) — in practice Confluent is dynamically typed.
- A compile failure surfaces at evaluation as a `RuleException`
  (`CelExecutor.java:455-466`), routed to `onFailure`.

kafka-dq **[diverge]**: compiles once per record type with static types
derived from the schema. A rule that references an undeclared field, or whose
condition is not boolean, is rejected at compile time rather than failing per
record. The adapter omits such a rule with a diagnostic and imports the rest.

Because a guard can only be decided at evaluation time, a `CEL_FIELD` rule is
type-checked once per distinct (value type, containing record type) among the
fields it may be offered. A guarded rule whose condition fits only some of
those types — Confluent's `typeName == 'STRING' ; value.size() > 3` pattern —
still compiles; if its guard admits a field whose type the condition does not
fit, that field yields an error outcome, matching what Confluent does at
runtime. Only an unguarded rule, or one whose condition fits none of the
types, is rejected at compile time.

---

## Summary of positions

| Area | Position |
|---|---|
| Guard parsing (optional, blank, first `;`, opt-out param with metadata fallback) | follow |
| Guard failure semantics (throw / non-TRUE → skip, counts as pass) | follow |
| Guard on record-level `CEL` rules | follow |
| `message` = containing record; `tags` as list | follow |
| Tag filter (OR, before guard) | follow |
| Rule defaults (`kind`→TRANSFORM, `mode`→WRITEREAD, `onFailure`→ERROR) | follow |
| Required fields and name rule | follow |
| Rule buckets and mode selection | follow |
| `disabled`, `enableAt: NONE` | follow |
| Failure message (`doc` / `Expr failed: …`) | follow |
| Primitive-leaves-only traversal, collection element identity | deferred (projection) |
| `fullName` format per schema format | deferred (projection) |
| `typeName` vocabulary per schema format | deferred (projection) |
| Tag merge and `metadata.tags` wildcards | deferred (projection) |
| `enableAt` naming a specific environment | deferred |
| Abort on first failing rule / field; READ reverse order | diverge |
| Unknown rule type fails the record | diverge |
| Non-boolean / null condition passes | diverge |
| Array-element failures swallowed (upstream bug) | diverge |
| Lazy, value-typed compilation | diverge |
