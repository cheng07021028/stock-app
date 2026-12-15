H259-R26 | TWSE large roster recovery
Prerequisite: deployed R25. Replace only the two production .py files at repository root.
Remote pre-change fingerprints (UTF-8 text; FNV-1a over characters):
  godpick_h214_universe.py: 13918 chars, 3120947268
  godpick_h259r25_roster_governance.py: 9579 chars, 3843981441
TWSE source is unchanged. Bounded response: 64,000,000 bytes (TWSE); 8,000,000 (TPEX). Streaming table rows retain common-stock filters. Scoped TWSE roster snapshot bounds: 32,000,000 compressed / 160,000,000 expanded bytes; checksum, readback, and no-replace snapshot publication. Shared H190 archive reader unchanged.
Legacy same-day R25 TWSE size rejection gets one extra attempt, recorded independently in data/h214/roster/_r26_size_retries; original receipt retained. Other errors and new R26 failures retain ordinary daily cap. Independent GitHub workflows do not have a shared cross-workflow lock; avoid overlapping manual runs.
R25 diagnostic envelope retained. Look for r25_roster_governance.r26_version, latest_attempts.TWSE, markets.TWSE.official_roster_count, markets.TPEX.r26_name_review_counts. Name prefix/marker/divergence classifications are review hints only, not identity proof. No master/quote/threshold/weight changes.
Install: backup two files, commit both together on main; H190 existing push paths cover both. Do not force simultaneous runs. Review published repair.json and roster receipt after completion. If source still exceeds bounded limit, keep PENDING; do not remove checks.
Validation: 86 related pytest tests passed (R23-R26, H214); synthetic >16MB TWSE end-to-end, old actual TPEX 900-row replay exact match. Broader regression command did not finish in the available time. Live TWSE response, production GitHub Actions and new coverage not verified. TPEX delisting automatic source remains pending.
