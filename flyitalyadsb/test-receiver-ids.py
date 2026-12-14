#!/usr/bin/env python3
"""flyitalyadsb: replay test for --hide-receiver-ids.

    flyitalyadsb/test-receiver-ids.py path/to/readsb [--base path/to/base/readsb] [--keep DIR]

Both binaries must be built as the image is (make PRINT_UUIDS=yes TRACKS_UUID=yes, see Dockerfile):
without those the receiver ids are not compiled in. The stream is test-replay.py's (same aircraft,
same synthetic clock, same checkpoints), with every frame prefixed by a Beast receiver id
(0x1a 0xe3 + 8 bytes): a00001-a00004 from receiver 1, the others from receiver 2. readsb runs with
--net-receiver-id and --write-json-globe-index (so traces are written too).

Checks:
  without the option: rId and recentReceiverIds are in aircraft.json and the API's JSON, the
          receiver id of binCraft is not 0 (the test sees what the option must remove);
  --base: without the option, every output of the base binary is byte-identical to this one's;
  --hide-receiver-ids: no rId, recentReceiverIds, rr_lat or rr_lon anywhere in aircraft.json or the
          API's JSON, and every JSON answer is the default one minus those keys; binCraft has the
          same length and the same bytes except the receiver id, which is 0; every trace point's
          receiver id is null (same array length); &filter_uuid is a 400; receiver.json is the
          default one plus "hideReceiverIds": true.
  --write-globe-history (history_run): readsb, fed 20 s of the stream on the wall clock, saves its
          state when it stops; started again on that state with --leg-focus=<an aircraft with a
          position>, it writes that aircraft's --write-globe-history trace for today. With --hide-receiver-ids alone every point of it
          has a null receiver id; with --globe-history-receiver-ids too, every point has the id of
          the receiver that sent it, while every JSON answer still has no receiver key, the json
          traces have null ids and &filter_uuid is a 400. Between 23:40 and 00:56 UTC readsb's day
          boundary falls inside the stream and the trace is not written: the check is skipped.
Stdlib only.
"""
import argparse
import glob
import gzip
import importlib.util
import json
import os
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
_spec = importlib.util.spec_from_file_location("replay", os.path.join(HERE, "test-replay.py"))
R = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(R)

RECEIVER_1 = 0x1111222233334444
RECEIVER_2 = 0x5555666677778888
HIDDEN = ("rId", "recentReceiverIds", "rr_lat", "rr_lon")
EXTRA = ["--net-receiver-id", "--write-json-globe-index"]


def with_receivers(frames):
    """Every frame prefixed by its receiver id: 0x1a 0xe3 + 8 bytes, big endian, 0x1a doubled.
    readsb's Beast parser reads a 0xe3 only as the first thing of a message, never right after a
    synthetic clock tick (0x1a 0xe8, which record() puts before each new time): so an empty command
    (0x1a 'W', no reply, nothing counted) goes between the two."""
    out = []
    for ms, frame in frames:
        icao = int.from_bytes(frame.replace(b"\x1a\x1a", b"\x1a")[10:13], "big")
        rid = RECEIVER_1 if icao <= 0xA00004 else RECEIVER_2
        out.append((ms, b"\x1aW" + b"\x1a\xe3" + rid.to_bytes(8, "big").replace(b"\x1a", b"\x1a\x1a") + frame))
    return out


_REPLAY_QUERIES = R.queries


def queries(cp):
    q = {k: v for k, v in _REPLAY_QUERIES(cp).items() if "+x" not in k and not k.startswith("bad[")}
    q["filter_uuid"] = "?all&filter_uuid=11112222-3333-4444"
    return q


def strip(obj):
    """The JSON without the keys the option removes."""
    if isinstance(obj, dict):
        return {k: strip(v) for k, v in obj.items() if k not in HIDDEN}
    if isinstance(obj, list):
        return [strip(v) for v in obj]
    return obj


def keys(obj, found=None):
    found = set() if found is None else found
    if isinstance(obj, dict):
        for k, v in obj.items():
            found.add(k)
            keys(v, found)
    elif isinstance(obj, list):
        for v in obj:
            keys(v, found)
    return found


def bincraft_diff(a, b):
    """Offsets (within a record) where two binCraft answers differ, and b's bytes there."""
    size = struct.unpack_from("<I", a, 8)[0]
    offs, values = set(), set()
    for i in range(len(a)):
        if a[i] != b[i]:
            if i < size:
                offs.add(("header", i))
            else:
                offs.add((i - size) % size)
                values.add(b[i])
    return size, offs, values


def traces(d):
    """{file: [point arrays]} of the trace files readsb wrote under d."""
    out = {}
    for path in glob.glob(os.path.join(d, "traces", "*", "trace_*.json")):
        with open(path, "rb") as f:
            raw = f.read()
        try:
            doc = json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw)
        except ValueError:
            continue
        out[os.path.basename(path)] = doc.get("trace") or []
    return out


def _start(args, d):
    log = open(os.path.join(d, "log"), "wb")
    return subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT), log


def _stop(proc, log):
    proc.terminate()  # readsb saves its state on the way out
    try:
        proc.wait(20)
    except subprocess.TimeoutExpired:
        proc.kill()
    log.close()


def history_run(binary, work, name, flags, frames, db, seconds=20):
    """readsb with --write-globe-history and flags, fed the first `seconds` of the stream on the wall
    clock (no synthetic clock: readsb resets a saved position that lies in its future), then started
    again on the state it saved, with --leg-focus=<an aircraft that had a position>: loading the state
    forces that aircraft's --write-globe-history trace for today.
    Returns (hex, {query: (status, body)} of the first run, points of that trace or None)."""
    gh, d1, d2 = (os.path.join(work, name + s) for s in ("-gh", "", "-reload"))
    for d in (gh, d1, d2):
        os.makedirs(d)
    base = [binary, "--net-only", "--quiet", "--net-ri-port=0", "--net-ro-port=0", "--net-sbs-port=0",
            "--net-bo-port=0", "--write-json-every=1", "--db-file=" + db] + EXTRA + ["--write-globe-history=" + gh] + flags
    port, sock = R.free_port(), os.path.join(d1, "api.sock")
    proc, log = _start(base + ["--net-bi-port=%d" % port, "--write-json=" + d1, "--net-api-port=unix:" + sock], d1)
    try:
        deadline = time.time() + 20
        while not (os.path.exists(sock) and b"Database update done" in open(os.path.join(d1, "log"), "rb").read()):
            if proc.poll() is not None or time.time() > deadline:
                raise SystemExit("FAIL %s: readsb didn't start: %s" % (name, open(os.path.join(d1, "log")).read()))
            time.sleep(0.1)
        feed = socket.create_connection(("127.0.0.1", port))
        t0, began = frames[0][0], time.time()
        for ms, frame in frames:
            if ms - t0 > seconds * 1000:
                break
            wait = (ms - t0) / 1000.0 - (time.time() - began)
            if wait > 0:
                time.sleep(wait)
            feed.sendall(frame)
        time.sleep(2.5)
        answers = {q: R.http(sock, v)[0::2] for q, v in
                   (("all", "?all"), ("jv2", "?all&jv2"), ("filter_uuid", "?all&filter_uuid=11112222-3333-4444"))}
        feed.close()
    finally:
        _stop(proc, log)
    with_pos = [a["hex"] for a in R.aircraft_list(answers["all"][1]) if "lat" in a]
    if not with_pos:
        return None, answers, None
    hexid = with_pos[0]
    proc, log = _start(base + ["--net-bi-port=0", "--write-json=" + d2, "--leg-focus=" + hexid], d2)
    try:
        pattern = os.path.join(gh, "[0-9]*", "*", "*", "traces", "*", "trace_full_%s.json" % hexid)
        deadline = time.time() + 40
        while time.time() < deadline and not glob.glob(pattern) and proc.poll() is None:
            time.sleep(0.5)
        time.sleep(1)
        found = glob.glob(pattern)
    finally:
        _stop(proc, log)
    if not found:
        return hexid, answers, None
    with open(found[0], "rb") as f:
        raw = f.read()
    return hexid, answers, json.loads(gzip.decompress(raw) if raw[:2] == b"\x1f\x8b" else raw).get("trace") or []


def rid_of(hexid):
    """The trace's receiver id (the top 32 bits, 8 hex digits) of with_receivers()' receiver for hexid."""
    return "%08x" % ((RECEIVER_1 if int(hexid, 16) <= 0xA00004 else RECEIVER_2) >> 32)


def near_midnight():
    """readsb's day for --write-globe-history starts 55 min after 00:00 UTC; the stream starts 15 min ahead."""
    t = time.gmtime()
    minutes = t.tm_hour * 60 + t.tm_min
    return minutes >= 23 * 60 + 40 or minutes <= 56


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("binary")
    ap.add_argument("--base")
    ap.add_argument("--keep")
    args = ap.parse_args()
    R.queries = queries  # record() asks these at every checkpoint
    frames = with_receivers(R.stream())
    work = tempfile.mkdtemp(prefix="rsbid")
    try:
        db = os.path.join(work, "aircraft.csv.gz")
        R.write_db(db)
        binary = os.path.realpath(args.binary)
        default = R.record(binary, work, "default", EXTRA, frames, db)
        hidden = R.record(binary, work, "hidden", EXTRA + ["--hide-receiver-ids"], frames, db)
        base = R.record(os.path.realpath(args.base), work, "base", EXTRA, frames, db) if args.base else None
        cp0 = R.CHECKPOINTS[0]

        # 0. without the option the receiver ids are there (built with the UUID options, fed with ids)
        ac = R.aircraft_list(default[cp0]["aircraft.json"][2])
        R.check(ac and all(a.get("rId") for a in ac if "lat" in a), "default: rId missing (built without TRACKS_UUID?)")
        R.check(any(a.get("recentReceiverIds") for a in ac), "default: recentReceiverIds missing (PRINT_UUIDS?)")
        R.check({a.get("rId", "")[:8] for a in ac} >= {"11112222", "55556666"},
                "default: rId not from the stream's receivers: %s" % sorted({a.get("rId") for a in ac}))
        R.check(default[cp0]["filter_uuid"][0] == 200, "default: filter_uuid answered %s" % default[cp0]["filter_uuid"][0])

        # 1. base vs this binary, no option: byte for byte
        if base:
            before = len(R.FAILS)
            n = R.compare_default(base, default, "base vs default")
            print("UUID build, base vs this binary without the option: %d outputs compared, %s"
                  % (n, "all identical" if len(R.FAILS) == before else "DIFFERENCES"))

        # 2. --hide-receiver-ids
        before = len(R.FAILS)
        offsets = set()
        for cp in R.CHECKPOINTS:
            for name in default[cp]:
                sd, hd, bd = default[cp][name]
                sh, hh, bh = hidden[cp][name]
                if name == "filter_uuid":
                    R.check(sh == 400, "%ss hidden filter_uuid answered %s, expected 400" % (cp, sh))
                    continue
                if name == "receiver.json":
                    jd, jh = json.loads(bd), json.loads(bh)
                    R.check(jh.pop("hideReceiverIds", None) is True, "%ss receiver.json: no hideReceiverIds" % cp)
                    R.check(jd == jh, "%ss receiver.json differs beyond hideReceiverIds" % cp)
                    continue
                R.check(sd == sh, "%ss %s: status %s vs %s" % (cp, name, sd, sh))
                if name == "bincraft":
                    R.check(len(bd) == len(bh), "%ss bincraft: length %d vs %d" % (cp, len(bd), len(bh)))
                    size, offs, values = bincraft_diff(bd, bh)
                    R.check(not any(isinstance(o, tuple) for o in offs), "%ss bincraft header differs" % cp)
                    offsets |= {o for o in offs if not isinstance(o, tuple)}
                    R.check(values <= {0}, "%ss bincraft: the differing bytes are not 0: %s" % (cp, sorted(values)))
                    continue
                jd, jh = json.loads(R.norm(bd)), json.loads(R.norm(bh))
                R.check(not (keys(jh) & set(HIDDEN)), "%ss %s still has %s" % (cp, name, sorted(keys(jh) & set(HIDDEN))))
                R.check(strip(jd) == jh, "%ss %s differs beyond the receiver ids" % (cp, name))
        R.check(len(offsets) <= 4 and offsets, "bincraft: the receiver id should be one 4-byte field, differs at %s"
                % sorted(offsets))
        if offsets:
            R.check(max(offsets) - min(offsets) == 3, "bincraft: differing offsets not contiguous: %s" % sorted(offsets))

        # 3. traces: the receiver id of each point, null with the option, the same array length
        td, th = traces(os.path.join(work, "default")), traces(os.path.join(work, "hidden"))
        if not td:
            print("note: no trace files written during this run (readsb writes them on the wall clock)")
        for name, points in th.items():
            for p in points:
                R.check(p[-1] is None, "hidden %s: a trace point still has a receiver id: %s" % (name, p[-1]))
                break
        for name in sorted(set(td) & set(th)):
            pd, ph = td[name], th[name]
            if pd and ph:
                R.check(isinstance(pd[0][-1], str) and len(pd[0]) == len(ph[0]),
                        "%s: default point %s vs hidden %s" % (name, pd[0], ph[0]))
        print("--hide-receiver-ids: %d checkpoints, binCraft receiver id at record offsets %s, %d trace files; %s"
              % (len(R.CHECKPOINTS), sorted(offsets), len(th), "as expected" if len(R.FAILS) == before else "DIFFERENCES"))

        # 4. --write-globe-history: null with --hide-receiver-ids alone, the id with --globe-history-receiver-ids
        if near_midnight():
            print("note: within 23:40-00:56 UTC, the --write-globe-history check is skipped")
        else:
            before = len(R.FAILS)
            hex1, _, alone = history_run(binary, work, "history-hidden", ["--hide-receiver-ids"], frames, db)
            hex2, answers, kept = history_run(binary, work, "history-kept",
                                              ["--hide-receiver-ids", "--globe-history-receiver-ids"], frames, db)
            R.check(alone, "history, --hide-receiver-ids: no --write-globe-history trace (of %s)" % hex1)
            R.check(kept, "history, --globe-history-receiver-ids: no --write-globe-history trace (of %s)" % hex2)
            R.check(all(len(p) == 15 and p[14] is None for p in alone or ()),
                    "history, --hide-receiver-ids: a point with a receiver id: %s"
                    % sorted({str(p[14:]) for p in alone or ()}))
            rid = rid_of(hex2) if hex2 else None
            R.check(all(len(p) == 15 and p[14] == rid for p in kept or ()),
                    "history, --globe-history-receiver-ids: points without %s: %s"
                    % (rid, sorted({str(p[14:]) for p in kept or ()})))
            # ... and what readsb serves is as with --hide-receiver-ids alone
            R.check(answers["filter_uuid"][0] == 400, "history-kept filter_uuid answered %s" % answers["filter_uuid"][0])
            for q in ("all", "jv2"):
                status, body = answers[q]
                found = keys(json.loads(R.norm(body))) & set(HIDDEN) if status == 200 else {"status %d" % status}
                R.check(not found, "history-kept %s: %s" % (q, sorted(found)))
            for name, points in traces(os.path.join(work, "history-kept")).items():
                R.check(all(p[-1] is None for p in points), "history-kept json trace %s has a receiver id" % name)
            print("--write-globe-history: %d points of %s, all null, with --hide-receiver-ids; %d points of %s, all %s, "
                  "with --globe-history-receiver-ids too; %s"
                  % (len(alone or ()), hex1, len(kept or ()), hex2, rid,
                     "as expected" if len(R.FAILS) == before else "DIFFERENCES"))
    finally:
        if args.keep:
            shutil.copytree(work, args.keep, dirs_exist_ok=True)
        shutil.rmtree(work, ignore_errors=True)
    if R.FAILS:
        print("%d failure(s)" % len(R.FAILS))
        return 1
    print("OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
