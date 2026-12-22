# Crash-replay (simulated power cuts) and I/O-error injection

Replays a `dm-log-writes` log of a real XStore SYNC run to many crash points and checks that every acknowledged call survives
fsck + mount + server restart (WAL replay). Needs root on the server host, `dm_log_writes` in the kernel, and the
`xstore_zmq_fault_client` / `xstore_zmq_insert_client` binaries on a client node (`tests/perf/`).

| File | Role |
|---|---|
| `logw_ctl.sh` | server host: 6 GB ext4 image on loop -> dm-log-writes (log on a 40 GB image), mount, finish, mount a replayed image, teardown (idempotent, never kills anything) |
| `mark_loop.sh` | server host, root: a `t<epoch_ms>` mark into the dm log every ~20 ms |
| `replay.py` | parses the dm-log-writes format and writes crash states (A, B, C0, C1) per target as sparse images; a target is a mark time in ms or `i<entry>` (cut just before that log entry); `replay.py points <log>` lists the entries that can be cut at (flushes and marks); `replay.py info <log>` summarises a log |
| `replay_selftest.py` | checks `replay.py` on a hand-made log (no root, no device) |
| `logw_run.py` | orchestrator, run from a workstation: `logw_run.py <out> <name> <head\|new\|old> <rows list> <seconds> <K points> [SYNC\|ASYNC]` (hosts, paths and binaries are constants at its top; `XS_SSH` is the ssh command, called as `<cmd> <host> '<remote command>'`) |

States per crash point (mark time `t`): A = every write logged before the mark; B = only writes up to the last FLUSH/FUA (the
unflushed ones are lost); C0/C1 = B plus a random half (seeded) of the writes in flight (never past the next flush: the
committed tool did until 2026-12-05, which could build states no drive can hold). dm-log-writes logs a plain write only once a flush
has covered it, so at a mark nothing earlier is unflushed (A equals B there). Required to be present: every call
acked at least 100 ms before `t` (client and server clocks are NTP-synced). The run ends with a negative control, the earliest
state checked against ALL acks, which must report missing calls.

Crash points are one seeded random point per time stripe. ASYNC mode (an ASYNC ack promises no durability; every 8th ack is checked): a missing call is
reported, not an error; the run fails only on fsck/mount/restart errors and on wrong or unanswered rows. Each state is verified
three times, against the acks at least 100 ms, 1 s and 5 s older than the mark, so the output shows how old an ack must be
before nothing is missing.

Not modelled: writes torn inside one bio, reordering across a flush boundary.
Results and method notes: TODO.md, entry "Validate durability on real hardware".

## Freeze/thaw crash replay (`freeze_run.py`)

Power cuts during cold-block compression. The client (`tests/perf/XStoreZmqFreezeCrashClient.cpp`, target `xstore_zmq_freeze_client`)
loads versioned rows, then loops: freeze all, SYNC rewrites into frozen blocks, thaw, SYNC rewrites into the thawed blocks, pause.
`freeze_run.py <out> <server variant> <run seconds> <cuts per kind>` cuts the log at disk flushes inside the freeze, write and thaw
calls and at moments in the pauses; each cut gives states B, C0, C1, A. After fsck, mount and restart, every row must hold a version
at least as new as the last one acked 100 ms before the cut, the server must log no error, and (since 2026-12-22) the zone-map and catalog-index
answers must match the rows just read: MIN/MAX/SUM of columns 0..2 over the year and 16 seeded sub-ranges, and FindByValue for 24 sampled values
(`SIDECAR checks=.. wrong=..` in the verify output; a stale sidecar trusted after the restart fails there, a check of the rows alone cannot see it). The summary also counts the
"Redid an interrupted freeze/thaw" lines (zero means no cut landed inside an operation) and runs the negative control.
A fifth kind, `removal`, cuts the first flushes of the write that follows a freeze: its first thaw removes `<year>.frz`, which must be
durably gone before the journal is cleared (a build that removes it afterwards must fail).
A sixth, `first`, does the same for a freeze: the first block of a call removes the `.frz` the call before it wrote back.
A seventh, `latequiet`, cuts the quiet time after the write that follows a freeze. A `Freeze` or thaw call ends by writing the `.frz` back, whose
flushes also make an unflushed journal clear durable; only here does a build without the journal-clear flush lose data.
The summary's `batch_cuts` counts the cuts with 8 or more writes in flight, which is where a batch's images are on their way to the disk (need at least 3).
Same prerequisites and `XS_SSH` as `logw_run.py`; it cannot overlap a `logw_run.py` or `fault_run.py` run.
`thaw_batch_redo` in the summary counts redone thaws of two or more blocks: a run that shows 0 did not test batched thaw.

To check that the test can fail at all, run it on server builds with one flush removed from `XStore_FrozenFile.cpp` (journal write,
frozen data, journal clear); never commit those. A mutant that loses nothing means this test cannot detect that omission, not that
the flush is unneeded: ext4 commits its metadata journal on later fsyncs, which can carry the skipped work along.

Measured 2026-12-13 with batches of 16 (`120 15`, 420 states per build): normal build 0 failed (`batch_cuts=17`); without the journal-write flush 126;
without the data flush 175; without the journal-clear flush 64 (52 in `latequiet`); `.frz` removed after the journal clear 32; journal cleared after
the first image of a batch 38. The run takes about 62 minutes per build.

Measured 2026-12-05 (`freeze_run.py <out> <variant> 120 15`, 240 states per build): normal build 0 failed; without the data flush 60
(every cut inside a freeze); without the journal-write flush 100; without the journal-clear flush 56 (acked rows silently older, mostly
cuts in the pauses). About 38 minutes per build. In the normal-build run only 23 of 60 cuts had writes in flight; at the others all four
states are the same image. Not covered: undo-path flushes, a thaw's punched zero pages, a second power cut during recovery.

## I/O-error injection (`fault_run.py`, `fault_ctl.sh`)

The other half of the durability check: the data directory sits on loop -> dm -> ext4 and, mid-run, the device is switched to the
dm `error` target (`perm`: stays failed; `trans`: healthy again after 2 s; `none`: control). Then the server is stopped, fsck + remount +
restart (WAL replay), and every acked call is verified present, as in the crash replay. Same prerequisites (root on the server host,
the fault client binaries on a client node); `fault_ctl.sh` is copied to `/NVME_RAID-0/faultimg/` on the server host, and the run
cannot overlap a crash-replay run (both mount `/mnt/xsfault`).

`fault_run.py <out> <name>:<head|new|old>:<mount opts or ->:<none|perm|trans>[:<rows per call>[:<SYNC|ASYNC>]] ...` (the same
`XS_SSH` and constants-at-the-top convention as `logw_run.py`).
