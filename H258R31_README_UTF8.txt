V191-H258-R31 | Page10 local manual tracking and credential consistency
Base: stock-app-main (1)(2).zip + H258-R30 overlay.
Cumulative R30/R31 necessary changes only. No runtime data, secrets, JSON records, or settings.

1. Extract and overlay preserving all paths including .github; commit together to main.
2. Reboot APP. Page10 shows H258-R31; central Page17 remains H258-R30 intentionally (central workflow unchanged from R30).
3. Page10: use the three sidebar tracking buttons (main-area N-day buttons also local). Each synchronous click runs R30 evidence engine directly in Streamlit; no central dispatch, no Actions run, no central scheduler settings.
4. GitHub runtime-data is still mandatory. Missing/invalid credentials are blocked before the engine; restore original valid APP Secrets and run Page17 H162 read-only probe if needed. Never import old records.
5. The H241 exact-ID CAS and remote readback are retained. Conflict = no stale overwrite; refresh and manually retry. Source or evidence gaps remain WARNING.
6. Manual source checks have cooldown and bounded per-round budgets; stage percentages are phases, not completed row counts. Manual public archive evidence is local; it is not automatically published to main by this patch. Existing scheduled archive publication unchanged.
7. Local tests used mock remote responses and archived evidence. No live Streamlit deployment, GitHub writes, or official source network verification was performed in this turn.
