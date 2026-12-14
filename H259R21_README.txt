H259-R21 | Dated quote scope audit and bounded legacy recheck
Prerequisite: H259-R20 (including cumulative earlier fixes).
Production files: godpick_h212_data_recovery.py, godpick_h213_quality_gate.py.
Back up both current files; overwrite matching paths only. Do not overwrite data, credentials or workflows. Commit together. Run H190 once when no overlapping archival writer is active.

R21 adds exact missing-code daily report classification, dated monthly scope/precision hints, current-gap summaries, and a one-time 24h historical recheck for pre-R21 no-new-row attempts with at least one near-complete 60-session stock and explicit target codes. Once attempted, ordinary 168h historical no-new-row cooldown resumes. Existing H206 6h, source-error cooldowns, per-run budgets and immutable H190 validation are preserved. Monthly historical gaps not previously requested can be rechecked under the existing request cap.

Read data/h212/repair.json: r21_gap_evidence, r21_legacy_audit_candidates, tried[].daily_gap_audit, new_valid_rows, history_window_before/after. Read data/h213/monthly_health.json: tried[].detail[] monthly precision and activity hints. Scope hints do not establish suspension, delisting, actual whole-market zero trades or exact lots-to-shares equivalence. Daily audit records a raw-report digest and extracted fields, not a complete separately archived raw report. No scope hint can create a quote, remove a stock from the denominator, or change trade authority.

Validation: 189 targeted and regression pytest cases passed in local simulation using the original ZIP plus cumulative R9-R20 overlays. Initial fixture assembly was missing earlier calendar updates; corrected by loading cumulative overlays before final test run. Production files parse successfully. No live exchange requests, GitHub deployment or coverage improvement verified. Existing UI version is unchanged.
