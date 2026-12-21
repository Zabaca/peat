"""CI: list the Postgres assertion failures (`TRAP: failed Assert(...)`) in a test run's logs
that nothing allows, whatever the tests said.

A failed Assert() aborts the process that hit it, and the process's parent usually starts
another (the pageserver restarts the walredo process, a postmaster its backends), so a test
can pass over one. Usage: find_traps.py <allowed.txt> <directory>...
Prints one line per (test, assertion), and exits 1 if there is one; 0 when every one found is
allowed, and when there are none. The allowed file (assertion-allowed.txt) says which are: the condition's text, exactly, in a test whose directory
name matches.
"""
import re
import sys
from collections import defaultdict
from pathlib import Path

# What Postgres's ExceptionalCondition writes: TRAP: failed Assert("cond"), File: "f", Line: 1, PID: 2
TRAP = re.compile(r'TRAP: (?:failed )?\w+\("(?P<cond>.+?)"\), File: "(?P<file>[^"]+)", Line: (?P<line>\d+)')


def allowed_entries(path):
    entries = []
    for raw in Path(path).read_text().splitlines():
        line = raw.strip()
        if not line or line.startswith('#'):
            continue
        parts = [part.strip() for part in line.split(' :: ', 2)]
        if len(parts) != 3 or not all(parts):
            raise SystemExit(f'{path}: an entry is <test regex> :: <condition> :: <reason>, each non-empty: {raw!r}')
        entries.append((re.compile(parts[0]), parts[1]))
    return entries


def test_name(root, log):
    """The test's own output directory: its name, without the `-<n>` of the run's repeats."""
    rel = log.relative_to(root)
    return re.sub(r'-\d+$', '', rel.parts[0])


def find(allowed, roots):
    found = defaultdict(set)  # (test, condition, file:line) -> log files
    for root in map(Path, roots):
        if not root.is_dir():
            continue
        for log in root.rglob('*.log'):
            try:
                text = log.read_text(errors='replace')
            except OSError:
                continue
            if 'TRAP: ' not in text:
                continue
            matches = list(TRAP.finditer(text))
            for m in matches:
                where = f"{m['file'].split('vendor/')[-1]}:{m['line']}"
                found[(test_name(root, log), m['cond'], where)].add(str(log))
            # a TRAP line of another shape (ExceptionalCondition's "bad arguments") is never allowed
            if text.count('TRAP: ') > len(matches):
                found[(test_name(root, log), '<a TRAP line this script cannot read>', str(log))].add(str(log))
    unexpected = {
        key: logs for key, logs in found.items()
        if not any(t.search(key[0]) and cond == key[1] for t, cond in allowed)
    }
    return found, unexpected


def main(argv):
    allowed = allowed_entries(argv[1])
    found, unexpected = find(allowed, argv[2:])
    for (test, cond, where), logs in sorted(unexpected.items()):
        print(f'{test}: Assert("{cond}") at {where}, {len(logs)} log(s), e.g. {sorted(logs)[0]}')
    allowed_n = len(found) - len(unexpected)
    if allowed_n:
        print(f'({allowed_n} assertion(s) found that assertion-allowed.txt allows)', file=sys.stderr)
    return 1 if unexpected else 0


if __name__ == '__main__':
    sys.exit(main(sys.argv))
