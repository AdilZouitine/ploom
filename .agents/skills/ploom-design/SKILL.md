---
name: ploom-design
description: Design, implement, review, and refactor ploom Python code with explicit lifecycle models, narrow types, dependency injection, and real behavior tests. Use for Python changes in this repository.
---

# Design code whose guarantees are visible

Start with invariants, lifecycle, ownership, and observable behavior. Choose the
smallest design that enforces them. Apply these rules to new and changed code;
do not expand a task into unrelated cleanup.

## Model states and validate boundaries

- Make impossible states unrepresentable. Use separate types for lifecycle phases
  and discriminated unions for alternatives, rather than optional fields and flags
  that permit invalid combinations. Handle closed alternatives exhaustively with
  `assert_never` where appropriate.
- Validate external data once at its trust boundary and construct a valid domain
  value. Internal operations consume that value instead of repeatedly parsing it.
  Revalidate new external input or explicit mutations that change an invariant.
- Keep types as narrow as their semantics permit: domain-specific types, enums,
  literals, precise return types, and read-only collection interfaces. Avoid `Any`,
  unchecked casts, and suppressions hiding missing models. Annotations do not
  perform runtime validation.
- Give each fact one owner. Derive redundant values instead of synchronizing copies.
  Justify caches and define their invalidation.

## Compose behavior and expose effects

- Prefer a functional core and an imperative boundary. Choose a design or functional
  pattern because it simplifies the actual problem; avoid speculative frameworks,
  class hierarchies, and patterns.
- Inject dependencies through parameters or constructors. Use narrow `Protocol`
  interfaces or typed callables when substitution is needed. Keep wiring at the
  composition boundary; avoid service locators and hidden global dependencies.
- Make mutation explicit in names, signatures, and ownership. Favor immutable values
  where appropriate and give mutable resources a clear owner. Do not bypass
  invariants with `object.__setattr__` or similar mechanisms.
- Use generics to remove real duplication while preserving input/output type
  relationships. A generic class must not branch on `isinstance` to recover behavior
  erased by its abstraction. Use a protocol, injected operation, or domain union.
- Use descriptive domain names such as `ScheduleExplorer` or `ExecutionTraceWriter`,
  rather than `Client`, `Manager`, `data`, or `obj`. Prefer clarity over arbitrary
  length; conventional local indices are fine.
- Docstrings explain why an abstraction exists and how callers use it. Describe
  lifecycle, mutation, ownership, or failure guarantees when relevant; do not merely
  narrate the signature or implementation.

## Preserve evidence and complete cleanup

- Model lifecycle phases explicitly, including cancellation and failure. Define legal
  operations and the owner of each transition.
- Preserve timestamps, event order, and provenance through transformation and replay.
  Keep original evidence distinct from derived summaries. Distinguish wall time,
  monotonic duration, and logical order: a timestamp alone does not prove causality.
  Inject clocks or scheduling choices when behavior depends on them.
- Support standard and free-threaded CPython. Deterministic exploration controls
  instrumented scheduling points and must not require parallel execution. Keep any
  future real-thread stress backend separate from systematic exploration. Do not rely
  on the GIL or presumed atomicity of compound built-in operations for correctness.
  Specify synchronization, shared-state ownership, happens-before relationships, and
  supported semantics before implementation; begin with sequentially consistent
  modeled operations without claiming coverage of native weak-memory behavior.
- Complete cleanup after partial acquisition or failure. Use context managers,
  `ExitStack`, and `try/finally` as appropriate; register cleanup immediately after
  acquisition. Join owned workers, release resources, and preserve the original
  failure alongside meaningful cleanup failures. Bound waits so failed tests finish.

## Test behavior and simplify the result

- Test contracts, invariants, transitions, and failure paths with real implementations.
  No mocks, `unittest.mock`, monkeypatching, or runtime replacement of globals. Inject
  small executable implementations where a boundary needs controlled behavior;
  verify their contract instead of just asserting calls.
- Use Hypothesis when generated inputs or stateful sequences can expose invariant
  violations. Coordinate concurrency tests with barriers, events, or controlled
  schedules instead of sleeps or timing assumptions. Preserve failing seeds, traces,
  and replay inputs when relevant.
- Treat `getattr`, reflective dispatch, type-driven branching inside generics, many
  private helpers, and deeply nested conditionals as design smells. Prefer direct
  typed access, cohesive operations, guard clauses, and named domain conditions.
  Avoid one-use helpers that merely hide control flow.
- Delete redundant wrappers, forwarding helpers, and duplicated state. Before adding
  an abstraction, identify the invariant or repeated behavior it owns. Keep helpers
  that explain a domain operation or centralize a real rule.

Before finishing, review the changed paths for invalid constructible states, repeated
validation, hidden mutation, ambiguous ownership, lost evidence, and incomplete
cleanup. Run the checks described in `AGENTS.md` and add behavioral tests proportionate
to the change.
