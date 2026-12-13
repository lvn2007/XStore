#!/usr/bin/env python3
"""Replay a dm-log-writes log onto copies of base.img and snapshot crash states.
usage: replay.py <base.img> <log.img> <outdir> <target>...   |   replay.py info <log.img>   |   replay.py points <log.img>
A target is either a time in ms (the first timestamp mark "t<epoch_ms>" at or after it is the cut) or i<n> (the cut is just
before log entry n). 'points' prints one line "<n> <ms of the last mark before it> <F|M>" per FLUSH/FUA entry (F) and mark (M).
Each cut gives these states:
  A<k>.img  every logged write before the mark
  C<k>_0.img, C<k>_1.img  B plus a random half (seeded) of the writes in flight: those after the last flush up to the next
            FLUSH/FUA entry at or after the cut (24 entries past it at most). A power cut that persisted some unflushed writes and
            not others; a write issued after a later flush is never in the window, no drive can hold it without the earlier ones
  B<k>.img  only the writes up to the last FLUSH/FUA entry before the mark (the unflushed writes are lost, as in a power cut
            with a volatile write cache)
Prints one JSON line per target: {"k", "mark_ms", "A", "B", "writes_a", "writes_b"}."""
import json, mmap, os, random, shutil, struct, subprocess, sys
FLUSH, FUA, DISCARD, MARK = 1, 2, 4, 8
def parse(path):
    # entry = 32 B header at a sector boundary. MARK: the name follows the header inside the same sector(s) (data_len bytes).
    # write: nr_sectors*512 data bytes follow the header sector (data_len is 0 for them). discard: header sector only.
    f = open(path, "rb"); m = mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ)
    magic, ver, nent, ssz = struct.unpack_from("<QQQI", m, 0)
    ents, pos = [], ssz
    while pos + 32 <= len(m):
        sector, nsec, flags, dlen = struct.unpack_from("<QQQQ", m, pos)
        if flags > 0xff or (flags == 0 and nsec == 0): break
        if flags & MARK:
            ents.append((sector, nsec, flags, dlen, pos + 32)); size = -(-(32 + dlen) // ssz) * ssz
        elif flags & DISCARD:
            ents.append((sector, nsec, flags, 0, pos + ssz)); size = ssz
        else:
            ents.append((sector, nsec, flags, nsec * 512, pos + ssz)); size = ssz + -(-(nsec * 512) // ssz) * ssz
        pos += size
    return m, ssz, nent, ents
def mark_name(m, e):
    return m[e[4]:e[4] + e[3]].decode(errors="replace")
def main():
    if sys.argv[1] == "info":
        m, ssz, nent, ents = parse(sys.argv[2])
        kinds = {"write": 0, "flush": 0, "fua": 0, "discard": 0, "mark": 0}
        for e in ents:
            if e[2] & MARK: kinds["mark"] += 1
            elif e[2] & DISCARD: kinds["discard"] += 1
            else: kinds["write"] += 1
            if e[2] & FLUSH: kinds["flush"] += 1
            if e[2] & FUA: kinds["fua"] += 1
        print(json.dumps({"super_entries": nent, "parsed": len(ents), "sectorsize": ssz, **kinds}))
        return
    if sys.argv[1] == "points":
        m, ssz, nent, ents = parse(sys.argv[2])
        ms = 0
        for i, e in enumerate(ents):
            if e[2] & MARK:
                nm = mark_name(m, e)
                if nm.startswith("t") and nm[1:].isdigit(): ms = int(nm[1:]); print(i, ms, "M")
            elif e[2] & (FLUSH | FUA) and ms: print(i, ms, "F")
        return
    base, logp, out = sys.argv[1:4]
    m, ssz, nent, ents = parse(logp)
    marks = []  # (entry index, ms)
    for i, e in enumerate(ents):
        if e[2] & MARK:
            nm = mark_name(m, e)
            if nm.startswith("t") and nm[1:].isdigit(): marks.append((i, int(nm[1:])))
    cuts = []  # (entry index, ms of the last mark at or before it)
    for target in sys.argv[4:]:
        if target.startswith("i"):
            idx = int(target[1:])
            before = [ms for i, ms in marks if i <= idx]
            if before and idx < len(ents): cuts.append((idx, before[-1]))
            else: print(json.dumps({"k": len(cuts), "error": "no entry %s after a mark" % target}))
        else:
            mi = next(((i, ms) for i, ms in marks if ms >= int(target)), None)
            if mi is None: print(json.dumps({"k": len(cuts), "error": "no mark at or after %s" % target}))
            else: cuts.append(mi)
    cuts.sort()
    os.makedirs(out, exist_ok=True)
    work = os.path.join(out, "work.img")   # only ever holds writes up to a flush boundary, so each cut can start from it
    subprocess.check_call(["cp", "--sparse=always", base, work])
    def apply_to(path, lo, hi, keep=None):  # entries [lo, hi), or the given ones, onto an image
        fd = os.open(path, os.O_RDWR)
        for e in (ents[lo:hi] if keep is None else keep):
            if e[2] & MARK: continue
            if e[2] & DISCARD:
                if e[1]: os.pwrite(fd, b"\0" * (e[1] * 512), e[0] * 512)
                continue
            if e[1] and e[3]: os.pwrite(fd, m[e[4]:e[4] + e[3]], e[0] * 512)
        os.fsync(fd); os.close(fd)
    def copy(src, name):
        dst = os.path.join(out, name)
        subprocess.check_call(["cp", "--sparse=always", src, dst])
        return dst
    def boundary(lo, hi):  # prefix length that a power cut at entry hi still keeps: a FUA entry is durable itself, a
        for j in range(hi - 1, lo - 1, -1):  # PREFLUSH entry only makes the entries before it durable
            if ents[j][2] & FUA: return j + 1
            if ents[j][2] & FLUSH: return j
        return None
    def writes(entries): return sum(1 for e in entries if not e[2] & (MARK | DISCARD))
    applied = 0
    for k, (idx, ms) in enumerate(cuts):
        bnd = boundary(applied, idx)
        if bnd is not None and bnd > applied:
            apply_to(work, applied, bnd)
            applied = bnd
        b = copy(work, "B%d.img" % k)
        cs, kept = [], []
        for v in range(2):
            end = next((j for j in range(idx, min(idx + 24, len(ents))) if ents[j][2] & (FLUSH | FUA)), min(idx + 24, len(ents)))
            window = [e for e in ents[applied:end] if not e[2] & (MARK | DISCARD) and e[1]]
            rng = random.Random(k * 7 + v)
            keep = [e for e in window if rng.random() < 0.5]
            c = copy(b, "C%d_%d.img" % (k, v))
            apply_to(c, 0, 0, keep)
            cs.append(c); kept.append("%d/%d" % (len(keep), len(window)))
        a = copy(b, "A%d.img" % k)
        apply_to(a, applied, idx)
        print(json.dumps({"k": k, "mark_ms": ms, "entry": idx, "A": a, "B": b, "C0": cs[0], "C1": cs[1], "kept": kept, "window": len(window),
                          "writes_a": writes(ents[:idx]), "writes_b": writes(ents[:applied])}), flush=True)
    os.remove(work)
main()
