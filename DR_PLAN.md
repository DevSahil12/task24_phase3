# Recovery Plan — Warehouse & Analytics Stack (RTO/RPO)
### PlaceMux · Data Analyst · Task 24 · Sprint E (Hardening, Compliance & Go-Live)

## 1. What this measures, its source, and the decision it changes

**Metric/deliverable:** Warehouse recovery time (RTO) and data loss window (RPO)
for the analytics stack.

**Source it depends on:**
- `data/events.jsonl` — the immutable raw event stream (stand-in for the
  production event pipeline / Kafka topic from Phase 2). This never gets
  mutated, only appended to, and is assumed to be replicated independently
  of the warehouse.
- `data/warehouse.db` — the derived SQLite analytics warehouse, built by
  aggregating the event stream into `daily_metrics`. This is the layer a
  disaster destroys.

**Decision it changes:** Whether leadership can trust the numbers on the
exec dashboard *during and immediately after* a platform incident, and how
much historical data (if any) is permanently unrecoverable. If RTO/RPO
targets are missed, the business either delays decisions or makes them on
stale/wrong numbers — both have a real cost, quantified in the Continuity
tab.

## 2. Targets

| Objective | Target | Rationale |
|---|---|---|
| **RTO** (Recovery Time Objective) — time from disaster detected to warehouse serving live queries again | **30 minutes** | Matches the business's tolerance for "leadership can't see fresh numbers" before it materially affects same-day decisions (pricing, ops staffing). |
| **RPO** (Recovery Point Objective) — how much committed data could be permanently lost | **≤ 5 minutes**, effectively **0** for anything already in the event source | Because the event source is immutable and independently durable, almost no analytics history should ever be truly lost — only the *derived* warehouse tables need rebuilding. |

## 3. Alternative approaches considered

### a) Full warehouse backup restore **vs.** rebuild from the immutable event source
- **Snapshot-only restore:** fast, simple, but RPO is capped at the backup
  interval (e.g. nightly = up to 24h of lost history if the event source
  were also lost, and stale data even when it isn't).
- **Rebuild from event source (chosen, as primary mechanism):** RPO → ~0,
  because every event is replayable. Cost: slightly higher RTO on very
  large gaps, since backfill must reprocess more raw events.
- **Decision:** use periodic snapshot backups as a fast warm-start, then
  always backfill the gap between the snapshot's watermark and "now" by
  replaying events. This gets the RTO benefit of a snapshot **and** the RPO
  benefit of event replay. This is the hybrid implemented in this dashboard
  (Take Backup → Restore → Backfill).

### b) Real-time reporting continuity **vs.** an accepted reporting gap
- **Always-live dashboards:** technically ideal, but requires the warehouse
  itself to be highly available (multi-region, expensive, over-engineered
  for current scale).
- **Accepted, clearly-labelled staleness (chosen):** the critical dashboard
  serves the last known-good cached snapshot the moment the warehouse
  becomes unreadable, with an explicit "STALE — outage in progress, as of
  &lt;timestamp&gt;" banner, rather than showing an error or (worse) silently
  wrong numbers.
- **Decision:** accepted-gap-with-honesty was chosen. It is far cheaper to
  build and operate, and it satisfies the actual bar: *"leadership can
  still see what is happening and what was lost."* It does not promise
  numbers leadership shouldn't trust.

## 4. Validation approach

Every recovery run in this dashboard is reconciled against the immutable
event source directly (Stage C tab → **Reconcile & Verify**): the warehouse
is recomputed independently from raw events and diffed cell-by-cell against
what's actually in `daily_metrics`. A pass requires **zero** discrepancy
across every date and every metric — not an approximate match.

## 5. What "critical" reporting means here

The dashboard that must survive a disaster is the **exec KPI view**:
revenue, bookings, active users, and trailing-7-day revenue. These are the
numbers leadership checks daily to catch guardrail regressions (see Phase 2
foundations: north-star vs. guardrails). Everything else (deep-dive cohort
/ funnel analysis) is allowed to be unavailable during an outage — that
trade-off is intentional and stated up front, not discovered under
pressure.

## 6. Pitfalls this plan explicitly guards against

- **No analytics recovery plan** → this document + the working Restore &
  Backfill flow.
- **History that cannot be rebuilt after loss** → guarded by keeping the
  raw event source immutable and independent of the warehouse; backfill is
  proven live in the Chaos Lab tab, not just claimed.
- **Metrics that disagree between the exec deck and the dashboard** →
  guarded by the mandatory reconciliation step, which fails loudly on any
  mismatch.
- **Silently serving wrong numbers during an outage** → guarded by the
  cached-snapshot mode being explicitly labelled stale, never silently
  blended with live data.

## 7. Hand-off

This plan hands off to the **DevOps game day**: DevOps owns triggering and
timing the actual infrastructure-level chaos test (e.g. killing the real
warehouse instance); Analytics owns proving that, once infrastructure is
back, the *data* recovers correctly and reporting continuity behaved as
designed. The audit log (Evidence tab) is the artifact that should be
attached to the game-day retro.
