#!/usr/bin/env python3
"""Self-test of replay.py on a hand-made dm-log-writes log (no root, no device): usage: replay_selftest.py [path/to/replay.py]"""
import json, os, struct, subprocess, sys, tempfile
SS = 512
WRITE, FLUSH, MARK = 0, 1, 8

def entry(sector, nsec, flags, payload=b""):
    head = struct.pack("<QQQQ", sector, nsec, flags, len(payload) if flags & MARK else 0)
    if flags & MARK: return (head + payload).ljust(SS, b"\0")
    return head.ljust(SS, b"\0") + payload

def write(sector, byte): return entry(sector, 1, WRITE, byte * SS)
def mark(ms): return entry(0, 0, MARK, b"t%d" % ms)

def main():
    replay = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(os.path.abspath(__file__)), "replay.py")
    # entry:   0 mark   1 write@0 'a'   2 mark   3 write@1 'b'   4 mark   5 flush   6 mark   7 write@2 'c'   8 mark
    entries = [mark(1000), write(0, b"a"), mark(1020), write(1, b"b"), mark(1040), entry(0, 0, FLUSH), mark(1060), write(2, b"c"), mark(1080)]
    with tempfile.TemporaryDirectory() as d:
        base, log, out = d + "/base.img", d + "/log.img", d + "/out"
        with open(base, "wb") as f: f.write(b"\0" * 4 * SS)
        with open(log, "wb") as f:
            f.write(struct.pack("<QQQI", 0, 1, len(entries), SS).ljust(SS, b"\0") + b"".join(entries))
        run = subprocess.run([sys.executable, replay, base, log, out, "1020", "1040", "1080"], capture_output=True, text=True)
        assert run.returncode == 0, run.stderr
        points = [json.loads(l) for l in run.stdout.splitlines()]
        def image(path): return b"".join((open(path, "rb").read()[i * SS:i * SS + 1] for i in range(3))).replace(b"\0", b".")
        # C picks from the writes in flight, which end at the next flush: 'c' was issued after that flush made 'a' and 'b' durable,
        # so a state holding 'c' without them cannot happen on a real drive.
        windows = [int(p["kept"][0].split("/")[1]) for p in points]
        assert windows == [2, 2, 1], "C windows hold %s writes, want [2, 2, 1]" % windows
        got = [(image(p["A"]), image(p["B"])) for p in points]
        # A: every write before the cut. B: only the writes before the last flush before the cut.
        want = [(b"a..", b"..."), (b"ab.", b"..."), (b"abc", b"ab.")]
        assert got == want, "got %s, want %s" % (got, want)
        if "points" in open(replay).read():
            listed = subprocess.run([sys.executable, replay, "points", log], capture_output=True, text=True).stdout.split("\n")
            assert "5 1040 F" in listed and "6 1060 M" in listed, listed
            aimed = subprocess.run([sys.executable, replay, base, log, out + "2", "i5", "i8"], capture_output=True, text=True)
            points = [json.loads(l) for l in aimed.stdout.splitlines()]
            got = [(p["mark_ms"], image(p["A"]), image(p["B"])) for p in points]
            assert got == [(1040, b"ab.", b"..."), (1080, b"abc", b"ab.")], got
    print("replay selftest ok")

main()
