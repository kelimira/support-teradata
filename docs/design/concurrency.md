# Concurrency

What may run in parallel, and what may not.

Sections keep their original numbers. See [`../MVP-DESIGN.md`](../MVP-DESIGN.md) for the spine.

---

### 6.7 Concurrency

Stated as a constraint, because getting it wrong is the one unrecoverable mistake
in this design:

> **Single writer per source. Parallelism across sources, never within one.**

Commit order is what makes the boundary meaningful and replay deterministic.
Parallelizing event processing inside a source destroys both and cannot be
retrofitted without a rewrite.

Where shared state exists it is behind an interface with an in-memory
implementation for replay. Compound state operations are atomic — a Lua script or
a transaction, never a pipeline, which batches but does not isolate.
