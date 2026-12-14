H259-R18 | Gap retry and workflow dependencies
Prerequisite: H259-R17 and R17.1 installed.
Only four production files need replacement, preserving paths. Tests and this README are optional.
H194/H220: install lxml, beautifulsoup4, html5lib unconditionally.
H212: 6h retry for latest H206 pair with NO_NEW_VALID_ROWS; historical 7d and other outcomes 24h unchanged. Existing corroboration bypass, budget, error limits and additive quote validation unchanged. Receipt includes h206_cooldown_skips.
H213: record requested dates; new target dates or prior pre-close observation can bypass successful monthly cooldown; latest pair source errors retry after 2h, historical error cooldown stays 24h. Evidence remains quarantined, no promotion or denominator changes.
Tested: 191 focused and regression pytest cases passed, Python syntax and YAML parse passed. Not deployed. No live exchange or GitHub Actions run. Actual quote improvement not guaranteed. html5lib, PyArrow and Streamlit unavailable locally; tested workflow configuration not actual dependency installation.
Install: back up then replace four production files, commit main, avoid overlapping updates, reboot Streamlit to load Python changes, run H190 after eligible cooldown or next automatic run, then H206 and 08 audit. Run H194/H220 once after their prerequisites are ready.
