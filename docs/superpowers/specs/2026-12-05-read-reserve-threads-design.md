# Keep request threads free for non-inserts while writes are backed up (2026-12-05; approved; built and measured; SYNC late writers not covered)

## Problem
An insert keeps its request thread while it waits for the WAL writer: ASYNC sleeps while the shard queue holds 1,024 records or more
(`EnqueueWalRecord`), SYNC waits for the apply. With 64 late writers into frozen blocks every thread waits, and point queries stalled
0.8-1.2 s (2 ms idle). With 96 threads instead of 16 the query stall went away. Numbers: `.superpowers/sdd/2026-12-05-late-writes/FINDINGS.md`.

## Design (revised 2026-12-05 after the owner's "no performance cost": a safety valve, not extra capacity)
Normal operation is unchanged: same N regular workers, same arrival-order dispatch, the broker does not read ahead.

- **Signal.** `EnqueueWalRecord`'s backpressure loop (only reached when a shard queue is at its high watermark) counts a thread as
  *stuck* once it has polled 80 times (about 20 ms) and stops counting it when the loop ends. One process-wide atomic.
- **Spare workers.** R = 25 % of N, at least 1, with routing ids `s<i>` and their own idle stack. They never receive an insert, a heavy
  request or a resumed reply. Asleep in `recv` they cost no CPU; after serving they spin for the usual 50 ms window.
- **Valve open** = no regular worker idle, a spare idle, stuck > N/2, and held inserts under 64 MiB. Only then the broker reads the
  frontend while all regular workers are busy: a non-insert goes to a spare; an insert (or a heavy request) is held in a FIFO that
  regular workers take from before the frontend, so inserts keep their arrival order and still use at most N workers.
- **Classification** by first body byte: `0x2A`, `0x42`, `0x5A` (unary, batch, range insert) and `0x00` (compressed frame). A wrong
  guess costs waiting time only.
- **Wake-up.** While no regular worker is idle the broker's poll times out every 10 ms to re-read the signal (today it blocks).
- **Switch.** `XSTORE_RESERVED_THREADS=<R>`; 0 = today's behaviour. Default on. Heavy cap, stream limits, pread pool and reported
  thread count stay computed from N; the shutdown drain counts N + R.
- **Visibility.** At most one log line a minute while the broker reads past busy workers (a request served on a spare, or held), with both
  running totals. Healthy runs must show none (measured: saturated ASYNC inserts do show it).

Files: `ZMQ_Broker.{h,cpp}`, `ZMQ_Server.{h,cpp}`, `XStore_Wal.cpp`, a small header for the signal, `XStore_Tunables.h`, tests, Technical Reference.
No protocol, client or on-disk change.

## Rejected
- Extra threads that queries can always use (first draft): changes behaviour of healthy busy servers (queries on N + R threads).
- Reserve R out of the existing N: lowers insert concurrency.
- A "waited too long" trigger: the broker cannot see a waiting request's class or age without pulling it off the frontend.
- Replying "overloaded" instead of waiting: changes what clients see.

## Not fixed
- Writes still wait: the late-write tail, and SYNC writes behind a thaw (1.1-1.9 s measured).
- A flood of SYNC inserts behind a stalled writer does not raise the signal (they wait on completion, not on queue room). Measure it;
  cover it only if queries actually stall there.
- Inserts to other databases still wait behind the stuck ones. Deletes that thaw run on their request thread, as today.
- Already true today: the broker's queue of waiting heavy requests has no memory bound.

## Tests and acceptance
Tests first: signal counted only after the poll threshold and returns to 0; closed valve dispatches exactly as today; a query passes
stuck inserts to a spare only when the signal is up; inserts never go to spares and keep order; the byte bound stops reading.
Full network and core suites on Mystic.

On Mystic:
1. `run.py others`, switch off and on interleaved, 16 and 32 threads; also with SYNC late writers. Pass: slowest query under ASYNC late
   writes into frozen blocks falls from about 1 s to tens of ms.
2. Healthy loads at 32 threads, interleaved, with a baseline-vs-baseline control: saturated SYNC inserts, ASYNC inserts, queries alone,
   SYNC inserts with queries. Pass: no difference beyond the control, and no spare-thread log line.
