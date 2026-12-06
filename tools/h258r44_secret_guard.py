"""Read-only guard. Does not inspect secret contents or alter the index."""
from pathlib import Path
import subprocess

def check(root):
    result = subprocess.run(['git', 'ls-files', '-z', '--', '.streamlit/secrets.toml'],
                            cwd=root, capture_output=True, check=True)
    return not bool(result.stdout)

if __name__ == '__main__':
    try:
        ok = check(Path(__file__).resolve().parents[1])
    except (OSError, subprocess.CalledProcessError):
        raise SystemExit('BLOCKED: unable to verify Git index')
    if not ok:
        raise SystemExit('BLOCKED: .streamlit/secrets.toml is tracked; migrate configuration to Cloud Secrets, then git rm --cached .streamlit/secrets.toml')
    print('PASS: project Secrets path is not tracked')
