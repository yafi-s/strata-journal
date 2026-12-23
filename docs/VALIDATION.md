# Verified implementation snapshot

Version 0.1 passed [GitHub Actions run 33940374841](https://github.com/yafi-s/strata-journal/actions/runs/33940374841) on 2026-09-04 (America/Chicago).

Formatting, recovery tests, process-kill tests, and Clippy on Linux and macOS, with Rust 1.85.0 and stable.

The README badge tracks the current default branch. This pinned run records the
source validation at publication; future changes should be assessed against their
own checks. Local benchmark results and their limitations are documented in
[BENCHMARKS.md](BENCHMARKS.md).

Version 0.2 was validated on the Linux VM described in
[environment.txt](benchmarks/2026-12-23-linux-vm/environment.txt): all tests and
Clippy with Rust 1.85.0 and 1.97.0, and the
[300-seed simulator run](benchmarks/2026-12-23-linux-vm/sim-0.2.0.txt). It had not
been run on macOS or in GitHub Actions when this was written.

The [version 1 regression run](benchmarks/2026-12-23-linux-vm/regressions-on-v1-algorithm.txt)
shows which of the new tests fail against the version 0.1 algorithm.
