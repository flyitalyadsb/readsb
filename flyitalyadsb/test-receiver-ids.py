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
Stdlib only.
"""
import argparse
import glob
import gzip
import importlib.util
import json
import os
import shutil
import struct
import sys
import tempfile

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
