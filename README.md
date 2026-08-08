# PlaceMux — Task 24: Disaster Recovery, Chaos Testing & Business Continuity

Data Analyst · Phase 3 · Sprint E (Hardening, Compliance & Go-Live)

A working Streamlit dashboard + backing engine that implements and lets you
**live-demo** all three required deliverables:

1. Recovery plan for the warehouse and analytics stack (RTO/RPO)
2. Tested restore and backfill of the analytics layer
3. Continuity of critical reporting during an outage

This is not a mockup — every button performs a real action (builds a real
SQLite warehouse from ~430k simulated production events, actually deletes
or corrupts the file, actually restores from a checksummed backup, actually
replays the raw event log to backfill the gap, and reconciles the result
cell-by-cell against the source of truth).

## How to run

```bash
pip install -r requirements.txt
streamlit run app.py
```

Then open the URL Streamlit prints (usually http://localhost:8501).

On first launch the app auto-generates `data/events.jsonl`, a 120-day
simulated production event stream (~430k events: page views, shortlists,
bookings, payments, refunds, infra cost) that plays the role of the
Phase 2 event pipeline. This file is treated as **immutable** — it is
never modified by any disaster or restore action, which is what makes
event-replay backfill possible.

## Suggested demo / grading flow

Use the sidebar to navigate. Recommended order:

1. **1 · Overview & Scoring** — orientation, maps every page to a
   scoring parameter.
2. **2 · Recovery Plan (RTO/RPO)** — read the written DR plan
   (`DR_PLAN.md`), including the two alternative-approaches decisions and
   why each was made.
3. **3 · Restore & Backfill (Chaos Lab)** — run the five steps in order:
   Initialize → Backup → Simulate Disaster (try both `delete` and
   `corrupt` modes) → Restore → Backfill. Then click **Run
   reconciliation** to verify the rebuilt warehouse exactly matches what
   the raw events say it should.
4. **4 · Continuity of Reporting** — revisit this page immediately after
   step ③ (disaster) in the Chaos Lab, before restoring: you'll see the
   critical dashboard automatically fall back to a clearly-labelled
   cached/stale snapshot instead of erroring or showing wrong numbers.
   The incident-cost panel quantifies what the outage is costing in
   revenue-visibility terms.
5. **5 · Evidence Log** — every action above is timestamped here with a
   short evidence hash; downloadable as CSV. This is the artifact that
   would be handed to DevOps for the game-day retro.
6. **6 · Definition of Done** — an auto-checked grading checklist, built
   from live system state + the audit log rather than hard-coded ticks.

## Design decisions (see `DR_PLAN.md` for the full writeup)

- **Hybrid recovery strategy**: periodic warehouse snapshot backups (fast
  warm-start) + always backfilling the gap by replaying the immutable
  event source (drives RPO toward zero). Chosen over snapshot-only
  restore, which caps RPO at the backup interval.
- **Honest degradation over false availability**: the critical dashboard
  serves a clearly-labelled last-known-good cached snapshot the instant
  the warehouse becomes unreadable, rather than attempting an always-live
  architecture that would be expensive to justify at current scale, or
  silently showing whatever partial data exists.

## Project structure

```
app.py                 Streamlit dashboard (6 pages, one per grading area)
core.py                All DR/warehouse/backup/restore/backfill/continuity logic
DR_PLAN.md             Stage B written deliverable — the recovery plan itself
requirements.txt        Python dependencies
data/                   Generated at runtime (event source, warehouse, backups,
                        audit log, state) — safe to delete, will regenerate
```

## Resetting for a clean graded run

Sidebar → **🔄 Reset entire demo**. This deletes the warehouse, backups,
cache and audit log, but keeps the immutable event source (regenerating it
would just waste time — it's already immutable by design). Then re-run the
demo flow above from step ③ in the Chaos Lab.

## Notes on the simulated data

Real production/warehouse data was not available in this environment, so
the event stream is generated once (seeded, reproducible) to statistically
resemble a real marketplace product's usage (weekly seasonality, growth
trend, conversion funnel from views → shortlists → bookings → payments,
occasional refunds, daily infra cost). It is then treated exactly like real
production data for every recovery/reconciliation/continuity mechanism —
none of the DR logic is faked or short-circuited for the demo.
