# 0005: Decide each opportunity's outcome when it's created

**Status:** accepted · **Date:** 20/12/2026

## Context

The generator has to produce opportunities and quotes that obey the business rules every time: won opportunities have exactly one accepted quote, discounts above 20% are approved before a quote is accepted, and quote lines price correctly. It also has to give a believable win rate (about 30–40%) and sales cycle (about 20–90 days).

## Options

1. **Random walk.** Each day, roll dice for every open opportunity: advance, stall, win or lose. Simple, but the rules are hard to guarantee. For example, an opportunity can "win" on a day its quote is still waiting for approval. Win rate and cycle length are also hard to tune.
2. **Hidden plan.** When an opportunity is created, draw its outcome (won, lost, or lost early before Propose) and its planned stage dates. The daily step then carries out the plan, and a small quote state machine (Draft → Submitted → Approved → Accepted) moves at most one step per day.

## Decision

Option 2. The plan sets the targets, and the state machine enforces the rules. An opportunity planned to win only closes once its current quote is Approved, so it always ends with exactly one Accepted quote. A loss waits for any pending approval to be decided. Quotes at or under the 20% discount threshold are approved automatically with no approval row. Over the threshold, a Sales Manager other than the owner approves or rejects them, and a rejection leads to a revised version with lower discounts.

## Consequences

- Clean-mode data satisfies every business rule, so in later milestones any dbt test failure on clean data points to a modelling bug, not a generator quirk.
- Win rate and cycle length are direct settings in `config.py` rather than emergent behaviour.
- The plan is never written to bronze, just as a real CRM doesn't know an opportunity's outcome in advance. Downstream models only see the events.
- Planned dates can slip, because a win waits for approval, so actual cycle times vary around the plan. That's realistic, and it gives the quote cycle time metric some spread.
