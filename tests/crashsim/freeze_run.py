#!/usr/bin/env python3
"""Crash-replay run for freeze/thaw (cold-block compression). The server's data directory sits on ext4 over dm-log-writes; a client on
another node loads versioned rows and then loops freeze, SYNC rewrites into frozen blocks, thaw and rewrites into the thawed blocks
(tests/perf/XStoreZmqFreezeCrashClient.cpp). The log is then cut at disk flushes INSIDE each of those operations, and at moments in the
pauses after them; every state is fsck'd, mounted, the server restarted, and every row checked against the calls acked before the cut.
usage: freeze_run.py <out dir> <server variant> <run seconds> <cuts per kind>
The variant names a server binary <BIN>.<variant>. Hosts and paths are the constants below; XS_SSH as in logw_run.py."""
import json, os, random, re, subprocess, sys, time

SSH = os.environ.get("XS_SSH", "ssh -o BatchMode=yes").split()
SERVER, CLIENT, PORT, MNT = "172.16.5.134", "172.16.5.136", 9498, "/mnt/xsfault"
W = "/NVME_RAID-0/faultimg/logw"
CTL = "sudo %s/logw_ctl.sh " % W
BIN = os.environ.get("XS_BIN", "/home/ubuntu/zmfix/build/XStore")   # XS_BIN: another build dir (the server is <XS_BIN>.<variant>)
CB = "cd ~/fzclient && LD_LIBRARY_PATH=$PWD/lib ./"
ROWS, DB, MARGIN = 12000, "FZ", 100
KINDS = ("freeze", "write", "thaw", "quiet", "removal", "first", "latequiet")
THAW_FLUSHES = 8   # the first flushes of an operation whose first block removes the .frz: a freeze call, or the write that follows one
HERE = os.path.dirname(os.path.abspath(__file__))
OUT, VARIANT, SECS, PER_KIND = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])


def ssh(ip, cmd, timeout=1800, data=None):
    return subprocess.run(SSH + [ip, cmd], capture_output=True, text=True, timeout=timeout, input=data, stdin=None if data is not None else subprocess.DEVNULL)


def log(line):
    print(time.strftime("%H:%M:%S"), line, flush=True)


def foreign():
    return int(ssh(SERVER, "ps -eo comm | grep -cE '^(xstore_|XStore)' || true").stdout.strip() or "0")


def start_server():
    ssh(SERVER, "tmux kill-session -t =zfz 2>/dev/null; true")
    ssh(SERVER, "tmux new-session -d -s zfz -c %s '%s.%s --host 0.0.0.0 --port %d --threads 16 > %s/server.log 2>&1'" % (MNT, BIN, VARIANT, PORT, W))
    for _ in range(120):
        if "up" in ssh(SERVER, "(echo > /dev/tcp/127.0.0.1/%d) 2>/dev/null && echo up" % PORT).stdout:
            time.sleep(3)
            return True
        time.sleep(1)
    return False


def stop_server():
    ssh(SERVER, "tmux send-keys -t =zfz: C-c 2>/dev/null; true")
    for _ in range(60):
        if foreign() == 0:
            break
        time.sleep(1)
    how = "graceful"
    if foreign() != 0:
        ssh(SERVER, "pkill -9 -f '[X]Store\\.[a-z]+ .* --port %d'" % PORT)   # only the server this run started
        how = "SIGKILL"
        time.sleep(3)
    ssh(SERVER, "tmux kill-session -t =zfz 2>/dev/null; true")
    return how


def server_log_summary():
    text = ssh(SERVER, "cat %s/server.log" % W).stdout
    errors = [l for l in text.splitlines() if re.search(r"\[(error|critical)\]", l, re.I)]   # the server writes [ERROR]
    return len(re.findall(r"Redid an interrupted freeze", text)), len(re.findall(r"Redid an interrupted thaw", text)), \
        len(re.findall(r"Discarded a torn journal", text)), errors, len(re.findall(r"Redid an interrupted thaw of (?:[2-9]|\d\d+) block", text)), \
        len(re.findall(r"Redid an interrupted thaw of \d+ block\(s\) in (?:[2-9]|\d\d+) record", text))


def verify(cut_ms):
    r = ssh(CLIENT, CB + "xstore_zmq_freeze_client verify %s:%d %s ~/fzclient/run.log %d" % (SERVER, PORT, DB, cut_ms), timeout=3600)
    return r.returncode, (r.stdout.strip() or r.stderr.strip()[-200:])


def check_state(tag, image, cut_ms, totals):
    r = ssh(SERVER, CTL + "mountimg %s" % image)
    fsck = re.findall(r"fsck_rc=\d+", r.stdout)
    bad = True
    if "mount-ok" not in r.stdout:
        log("%s MOUNT-FAIL %s" % (tag, " | ".join(r.stdout.strip().splitlines()[-4:])))
    elif not start_server():
        log("%s RESTART-FAIL %s" % (tag, ssh(SERVER, "tail -4 %s/server.log | cut -c1-200" % W).stdout.strip().replace("\n", " | ")))
    else:
        rc, text = verify(cut_ms)
        stop_server()   # first, so the log is complete when read
        redo_freeze, redo_thaw, torn, errors, multi, multi_record = server_log_summary()
        totals["redo_freeze"] += redo_freeze
        totals["redo_thaw"] += redo_thaw
        totals["thaw_batch_redo"] += multi
        totals["multi_record_redo"] += multi_record
        totals["torn"] += torn
        bad = rc != 0 or bool(errors)
        log("%s %s %s redo=%d/%d torn=%d errors=%d%s" % (tag, fsck[0] if fsck else "fsck=?", text, redo_freeze, redo_thaw, torn, len(errors),
                                                          " " + errors[0][-160:] if errors else ""))
    stop_server()
    ssh(SERVER, CTL + "umountimg")
    return bad


def choose_cuts(client_log, points):
    """points: (entry, ms, 'F' flush or 'M' mark). For each kind, PER_KIND entries inside that kind's operation windows. 'removal' is the
    write that follows a freeze and 'first' a freeze call; both take only the first THAW_FLUSHES flushes of each such window. 'latequiet' is the
    quiet time after that write: no thaw command has saved a .frz since, so only the journal clear's own flush makes the clear durable."""
    windows = {k: [] for k in KINDS}
    previous = before = None
    for line in client_log.splitlines():
        part = line.split()
        if part and part[0] == "OP":
            window = (int(part[2]), int(part[3]))
            windows[part[1]].append(window)
            if previous == "freeze" and part[1] == "write":
                windows["removal"].append(window)
            if (before, previous, part[1]) == ("freeze", "write", "quiet"):
                windows["latequiet"].append(window)
            before, previous = previous, part[1]
    windows["first"] = list(windows["freeze"])
    rng, cuts, used = random.Random(PER_KIND), [], set()
    for kind in sorted(KINDS, key=lambda k: k not in ("removal", "first", "latequiet")):   # the aimed kinds pick first, the others keep their order
        pad_before, pad_after = (0, 0) if kind.endswith("quiet") else (5, 25)   # client and server clocks: NTP
        want = ("F", "M") if kind.endswith("quiet") else ("F",)
        inside = set()
        for a, b in windows[kind]:
            found = [e for e, ms, t in points if t in want and e not in used and a - pad_before <= ms <= b + pad_after]
            inside.update(found[:THAW_FLUSHES] if kind in ("removal", "first") else found)
        picked = sorted(rng.sample(sorted(inside), min(PER_KIND, len(inside))))
        used.update(picked)
        log("cuts %s: %d windows, %d candidates, %d picked" % (kind, len(windows[kind]), len(inside), len(picked)))
        cuts += [(e, kind) for e in picked]
    return sorted(cuts)


def upload():
    ssh(SERVER, "sudo mkdir -p %s && sudo chown ubuntu:ubuntu %s" % (W, W))
    for name in ("logw_ctl.sh", "replay.py", "mark_loop.sh"):
        with open(os.path.join(HERE, name)) as f:
            r = ssh(SERVER, "cat > %s/%s && chmod +x %s/%s" % (W, name, W, name), data=f.read())
        assert r.returncode == 0, "upload %s: %s" % (name, r.stderr)


def main():
    os.makedirs(OUT, exist_ok=True)
    assert foreign() == 0, "server host not idle"
    totals = {"redo_freeze": 0, "redo_thaw": 0, "thaw_batch_redo": 0, "multi_record_redo": 0, "torn": 0}
    upload()
    try:
        ssh(SERVER, CTL + "teardown")
        r = ssh(SERVER, CTL + "setup")
        assert "setup-ok" in r.stdout, "setup: " + r.stdout + r.stderr
        ssh(SERVER, "sudo rm -f %s/mark.pid %s/mark.pid.stop; sudo setsid nohup bash %s/mark_loop.sh %s/mark.pid >/dev/null 2>&1 < /dev/null &" % (W, W, W, W))
        assert start_server(), "server did not start"
        log("create: " + ssh(CLIENT, CB + "xstore_zmq_insert_client create %s:%d %s" % (SERVER, PORT, DB)).stdout.strip()[:80])
        r = ssh(CLIENT, CB + "xstore_zmq_freeze_client load %s:%d %s %d ~/fzclient/run.log" % (SERVER, PORT, DB, ROWS))
        assert r.returncode == 0, "load: " + r.stdout + r.stderr
        log(r.stdout.strip())
        time.sleep(45)   # a new 128-column DB has an index widening queued (starts after 30 s without growth); freeze refuses until it is done
        r = ssh(CLIENT, CB + "xstore_zmq_freeze_client run %s:%d %s %d ~/fzclient/run.log" % (SERVER, PORT, DB, SECS), timeout=SECS + 600)
        assert r.returncode == 0, "run: " + r.stdout + r.stderr
        log(r.stdout.strip())
        ssh(SERVER, "touch %s/mark.pid.stop" % W)
        time.sleep(1)
        log("stop: " + stop_server())
        errors = server_log_summary()[3]
        assert not errors, "errors during the run: " + errors[0]
        r = ssh(SERVER, CTL + "finish")
        assert "finish-ok" in r.stdout, "finish: " + r.stdout + r.stderr
        log("logw: " + ssh(SERVER, "python3 %s/replay.py info %s/log.img" % (W, W)).stdout.strip())
        client_log = ssh(CLIENT, "cat ~/fzclient/run.log").stdout
        with open(os.path.join(OUT, "client.log"), "w") as f:
            f.write(client_log)
        points = [(int(a), int(b), c) for a, b, c in (l.split() for l in ssh(SERVER, "python3 %s/replay.py points %s/log.img" % (W, W)).stdout.splitlines())]
        cuts = choose_cuts(client_log, points)
        assert cuts, "no cut points"
        r = ssh(SERVER, "rm -rf %s/snaps; python3 %s/replay.py %s/base.img %s/log.img %s/snaps %s" % (
            W, W, W, W, W, " ".join("i%d" % e for e, _ in cuts)), timeout=7200)
        replayed = [json.loads(l) for l in r.stdout.splitlines() if l.startswith("{")]
        log("replayed %d cuts, rc=%d %s" % (len(replayed), r.returncode, r.stderr.strip()[-200:]))
        assert r.returncode == 0 and len(replayed) == len(cuts)
        states, failed = 0, {k: 0 for k in KINDS}
        for p, (entry, kind) in zip(replayed, cuts):
            assert p["entry"] == entry
            for state in ("B", "C0", "C1", "A"):
                tag = "%s p%d %s %s cut=%d" % (VARIANT, p["k"], kind, state, p["mark_ms"])
                states += 1
                failed[kind] += check_state(tag, p[state], p["mark_ms"] - MARGIN, totals)
                if not (p["k"] == 0 and state == "B"):
                    ssh(SERVER, "rm -f %s" % p[state])
        # negative control: the earliest state against every ack of the run must fail, else the check cannot fail
        control = check_state("%s NEGCTL" % VARIANT, replayed[0]["B"], 0, {"redo_freeze": 0, "redo_thaw": 0, "thaw_batch_redo": 0, "multi_record_redo": 0, "torn": 0})
        # cuts with many unflushed writes: a batch's images on their way to the disk (the C states keep a random half of them)
        batch_cuts = sum(1 for p in replayed if p.get("window", 0) >= 8)
        log("SUMMARY variant=%s states=%d failed=%d by_kind=%s redo_freeze=%d redo_thaw=%d thaw_batch_redo=%d multi_record_redo=%d torn=%d negative_control=%s batch_cuts=%d" % (
            VARIANT, states, sum(failed.values()), json.dumps(failed), totals["redo_freeze"], totals["redo_thaw"], totals["thaw_batch_redo"], totals["multi_record_redo"], totals["torn"],
            "fails-as-it-must" if control else "PASSED-SO-THE-CHECK-IS-BROKEN", batch_cuts))
    finally:
        stop_server()
        ssh(SERVER, "touch %s/mark.pid.stop" % W)
        r = ssh(SERVER, CTL + "teardown; rm -rf %s/snaps" % W)
        log("teardown: " + r.stdout.strip()[-40:])
        log("FREEZE_RUN_DONE")


main()
