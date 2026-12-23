"""Filter `cargo test` output down to what a public CI log may show.

Used by .github/workflows/ibkr-paper.yml. The IBKR live tests print paper account figures and
IBKR market data, and cargo prints a failing test's output and panic message, so the log would
publish them on any failure. This keeps only:

- cargo's `Running <target>` lines, libtest's `running N tests` lines and `test result:` summaries;
- each test's name and result (`test <name> ... ok`, `FAILED`, `ignored`);
- the `failures:` list of test names (a name no result line gave is dropped);
- where each panic happened (`thread '<test>' (<id>) panicked at <file>:<line>:<column>`), without
  its message;
- cargo's own `error: test failed` lines.

Everything else is dropped, and a last line says how many lines were. A failure is diagnosed by
running that test locally.

Usage: cargo test ... 2>&1 | python3 -I cargo_test_public_log.py
Run the pipeline with `set -o pipefail`: this script always exits 0, so the step's status is
cargo's.
"""

import re
import sys

RESULT = re.compile(r"^test ([A-Za-z0-9_:]+) \.\.\. (ok|FAILED|ignored(, .*)?)$")

KEEP = [
    re.compile(r"^\s*Running \S+( \(.*\))?$"),
    re.compile(r"^running \d+ tests?$"),
    RESULT,
    re.compile(r"^test result: "),
    re.compile(r"^failures:$"),
    re.compile(r"^error: test failed, to rerun pass .*$"),
    re.compile(r"^error: \d+ targets? failed:$"),
]

# A name in the `failures:` list, kept only when a result line named that test.
LISTED = re.compile(r"^    ([A-Za-z0-9_:]+)$")

# The panic's site, cut before the message (which follows the last colon, or the next line). The
# thread is the test's own, or a spawned one (`<unnamed>`, `tokio-runtime-worker`). Newer Rust
# prints the thread's ID after its name.
PANIC = re.compile(r"^(thread '[A-Za-z0-9_:<>-]+'(?: \(\d+\))? panicked at [^\s:]+:\d+:\d+)")


def public_lines(lines):
    """Yield the lines a public log may show, then a count of the ones withheld."""
    withheld = 0
    tests = set()
    for raw in lines:
        line = raw.rstrip("\n")
        panic = PANIC.match(line)
        result = RESULT.match(line)
        listed = LISTED.match(line)
        if result:
            tests.add(result.group(1))
        if panic:
            yield panic.group(1)
        elif any(pattern.match(line) for pattern in KEEP) or (listed and listed.group(1) in tests):
            yield line
        else:
            withheld += 1
    if withheld:
        yield f"({withheld} line(s) of test output withheld from this public log)"


def main():
    for line in public_lines(sys.stdin):
        print(line, flush=True)


if __name__ == "__main__":
    main()
