# Review the durability boundary

Explain the difference between "the syscall returned", "the frame is complete",
"the file was synchronized", and "the client observed acknowledgement". Identify
which of these facts the store can reconstruct after a process dies.

Read `replay` and `settle` in [`src/journal.rs`](../src/journal.rs). For each of the
four recovery rules in [DESIGN.md](DESIGN.md#recovery), find the test that fails
without it. Then explain why recovery writes to a journal that looks intact.

Read the bit-flip and zeroed-sector tests in [`src/tests.rs`](../src/tests.rs). The
same zeroed sector is discarded in the last append and refused anywhere earlier.
Explain what makes the difference, and which single case cannot be decided.

Read the real writer-kill tests. They establish that acknowledged batches survive
a process death. A killed process leaves the page cache intact, so they cannot
show what happens to unsynced writes; the simulator covers that, within its model.
That distinction is part of the engineering claim, not a footnote to hide.

For group commit, follow a failed fsync: which callers learn that their outcome is
uncertain, which learn that nothing was written, and why no caller can still read
the failed batch. Then explain why groups average half the writers, not all.

For compaction, explain why locking the journal inode itself would be wrong after
rename, and what a power loss could undo if reopening did not sync the directory.

A substantive extension is a file-backed index, so live data need not fit in RAM.
Write down which file is authoritative at each step before changing the format.

Built with AI assistance. Reproduce the tests and implement an extension you can
explain before using the project as an interview centerpiece.
