# ADR 0001 — Record architecture decisions

**Status:** Accepted

## Context

The expensive parts of this system are not the lines of code — they are the
decisions behind them. Six months later the code still says *what* it does, but
nothing says *why* that option was chosen over the two that were rejected. So
the next person either preserves a constraint that no longer exists, or removes
one that still matters.

## Decision

Every decision that is costly to reverse gets a short ADR in `docs/adr/`,
numbered sequentially and never edited after acceptance. Superseding an ADR
means writing a new one that says so.

Each records: the forces in play, the options considered, what was chosen, and
**what that choice costs** — an ADR without a consequences section is marketing.

## Consequences

- The reasoning survives staff turnover.
- Reviewers can challenge the decision instead of guessing at intent.
- Some ADRs will read as wrong later. That is the point: they capture what was
  known at the time, not what turned out to be true.
