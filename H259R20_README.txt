H259-R20 | Institutional evidence synchronization and dependency repair
Prerequisite: R19 (and previous cumulative patches).
Only four production files. No history, secrets, weights, or runtime data.
H190 and H195: add HTML parsers consistent with working H213 workflow.
H221: same-repository main successful H190 completion triggers existing collector; existing schedule/manual/push retained. Shared concurrency with H124 retained. Verify remote health and scoped archive tree.
H221: report existing unqualified evidence and missing historical TPEx days; no overwrite, fabricated historical report, or relaxed thresholds.
H206 direct H190 trigger remains unchanged; H221 and H206 may overlap, so run H206 after H221 if evidence becomes ready.
R19 H190 #101: 0 requests / 0 additions, 118 history cooldown skips; this patch does not shorten historical cooldown.
Tests: 80 passed (H221, H220, H195, H190 and R20 tests). No real exchange request or cloud deployment.
Install: back up, overlay four production files at matching paths, commit main, run H190 then inspect H221 and H195. Do not rerun old workflow attempts.
