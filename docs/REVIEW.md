# Review the durability boundary

Explain the difference between "the syscall returned", "the frame is complete",
"the file was synchronized", and "the client observed acknowledgement". Identify
which of these facts the store can reconstruct after a process dies.

Read the truncation test and predict what happens when a cut occurs in the length,
checksum, first mutation, second mutation, or immediately after the payload. Then
read the bit-flip test: a complete bad frame must remain on disk after open fails.
Explain why returning success after skipping that frame would be dangerous.

Read the real writer-kill test. It establishes that acknowledged batches survive
a process death and that recovered batches contain both keys. It does not emulate
an unpowered disk or prove every ordering of physical writes. That distinction is
part of the engineering claim, not a footnote to hide.

For compaction, explain why locking the journal inode itself would be wrong after
rename. Follow the path where rename succeeds but directory synchronization fails:
the current handle must stop, while reopening resolves the state.

A substantive extension is chunked snapshots. Write down the recovery state
machine first, then enumerate every publication boundary before changing the
format. Keep the old decoder tests and add compatibility fixtures.

Built with AI assistance. Reproduce the tests and implement an extension you can
explain before using the project as an interview centerpiece.
