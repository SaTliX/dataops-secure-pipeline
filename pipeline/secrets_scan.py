"""Look for secret *values* committed in the project.

    python -m pipeline.secrets_scan [path]

Matching keywords such as "password" flags every line that merely talks about
a password (including the scanner itself), so every run fails and the result
is ignored. This scanner matches values instead: storage account keys, SAS
signatures, private keys, cloud access keys and literal values assigned to
secret-looking names. Values read from the environment or templated are not
secrets. Findings never print the value itself.

Exit code 1 if anything is found, so the pipeline stops before touching data.
"""

from __future__ import annotations

import argparse
import logging
import math
import re
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

from pipeline.config import PROJECT_ROOT

log = logging.getLogger("pipeline.secrets_scan")

# Microsoft's published, well-known key of the local Azurite emulator. It only
# opens the emulator on the developer's machine; documented in Microsoft's docs.
AZURITE_DEV_KEY = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="

IGNORED_DIRS = {".git", ".venv", "venv", "__pycache__", "logs", "target", "dbt_packages",
                "database", "reports", "node_modules", ".pytest_cache", ".ruff_cache"}
IGNORED_SUFFIXES = {".db", ".sqlite", ".png", ".jpg", ".gif", ".ico", ".pdf", ".zip", ".gz", ".msgpack", ".gpickle"}
PRAGMA = "secrets-scan: allow"

PATTERNS = {
    "azure-storage-account-key": re.compile(r"AccountKey=([A-Za-z0-9+/]{40,}={0,2})"),
    "azure-sas-signature": re.compile(r"[?&]sig=([A-Za-z0-9%+/]{30,}={0,2})"),
    "private-key": re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH |DSA )?PRIVATE KEY-----()"),
    "aws-access-key-id": re.compile(r"\b((?:AKIA|ASIA)[A-Z0-9]{16})\b"),
    "github-token": re.compile(r"\b(gh[pousr]_[A-Za-z0-9]{36,})\b"),
    "assigned-secret": re.compile(
        r"""(?ix)\b[\w.-]*(?:password|passwd|secret|token|api[_-]?key|access[_-]?key|fernet[_-]?key)[\w.-]*
            \s*[:=]\s*["']?([^\s"'#,]{8,})"""),
}

# A value that is a reference, not a secret: ${VAR}, {{ env_var() }}, <placeholder>, os.getenv(...).
_REFERENCE = re.compile(r"^(\$\{|\$\(|\{\{|<|%\(|os\.|env\[|getenv|environ|secrets\.)", re.IGNORECASE)


@dataclass(frozen=True)
class Finding:
    path: str
    line: int
    rule: str

    def __str__(self) -> str:
        return f"{self.path}:{self.line}: {self.rule}"


def entropy(value: str) -> float:
    counts = Counter(value)
    return -sum(c / len(value) * math.log2(c / len(value)) for c in counts.values())


def is_secret_value(rule: str, value: str) -> bool:
    if rule == "private-key":
        return True
    if value == AZURITE_DEV_KEY:
        return False
    if rule == "assigned-secret":
        if _REFERENCE.match(value):
            return False
        # Identifiers and words are not secrets; random-looking strings are.
        return entropy(value) >= 3.0 and any(ch.isdigit() for ch in value)
    return True


def scan_text(text: str, path: str) -> list[Finding]:
    findings = []
    for number, line in enumerate(text.splitlines(), start=1):
        if PRAGMA in line:
            continue
        for rule, pattern in PATTERNS.items():
            for match in pattern.finditer(line):
                if is_secret_value(rule, match.group(1)):
                    findings.append(Finding(path, number, rule))
    return findings


def iter_files(root: Path):
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root)
        if any(part in IGNORED_DIRS for part in relative.parts[:-1]):
            continue
        if path.is_file() and path.suffix.lower() not in IGNORED_SUFFIXES:
            yield path


def scan(root: Path) -> list[Finding]:
    findings = []
    for path in iter_files(root):
        try:
            text = path.read_text(encoding="utf-8")
        except (UnicodeDecodeError, OSError):
            continue
        findings.extend(scan_text(text, path.relative_to(root).as_posix()))
    return findings


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", nargs="?", type=Path, default=PROJECT_ROOT)
    args = parser.parse_args(argv)
    findings = scan(args.path.resolve())
    for finding in findings:
        log.error("possible secret: %s", finding)
    if findings:
        log.error("%d possible secret(s): remove them, rotate them, and use environment variables", len(findings))
        return 1
    log.info("no secret value found")
    return 0


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    raise SystemExit(main())
