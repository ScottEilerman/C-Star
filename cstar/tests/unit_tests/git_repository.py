"""Build small git repositories in tests."""

import subprocess
from pathlib import Path


def git(repo: Path, *args: str) -> str:
    """Run git in `repo` as a test user, and return what it prints."""
    identity = ("user.name=test", "user.email=test@example.com", "commit.gpgsign=false")
    options = [arg for item in identity for arg in ("-c", item)]
    return subprocess.run(
        ["git", "-C", str(repo), *options, *args],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
