#!/usr/bin/env python3
"""flyitalyadsb: replay test for --track-expire and exclude_dbflags / --api-exclude-dbflags.

    flyitalyadsb/test-replay.py path/to/readsb [--base path/to/base/readsb] [--keep DIR]

readsb gets a generated Beast stream that carries --dump-beast style synthetic
timestamps (0x1a 0xe8 + int64 ms) and runs with --devel=accept_synthetic, so its
clock is the stream's: what it outputs at a checkpoint depends only on the input.
The API thread updates when that clock crosses a whole --write-json-every second
(apiUpdateEntryPoint measures with mstime()) and wakes the json writer. So at each
checkpoint cp: the stream stops at cp - 0.5 s (no traffic in that half second),
readsb's stale-removal pass runs at that instant (it runs on the wall clock), then a
bare clock tick 0x1a 0xe8 <cp> (no message) moves the clock to cp: one API update
and one aircraft.json at cp, with no message racing them. The test waits for both
and records aircraft.json, receiver.json and a set of API queries.

Eight aircraft over Lombardy, all ADS-B, with a small aircraft database:
  a00001 CLK001  no flags     transmits throughout (the clock)
  a00002 SIL002  no flags     stops at 40 s
  a00003 LADD03  LADD (8)
  a00004 PIA004  PIA (4)
  a00005 MIL005  mil (1)
  a00006 LDPI06  PIA+LADD     stops at 40 s
  a00007 INT007  interesting (2)
  a00008 LADD03  no flags     same callsign as a00003, 1.2 nm north of it
Checkpoints 30, 85, 95, 105, 120 s: the two silent ones have been silent ~45, ~55
and ~65 s at 85, 95 and 105.

Checks:
  --base: every default output of the base binary is byte-identical to this one's
          (ptime, the request's own processing time, removed), and a base without
          exclude_dbflags answers 400 to it (a readsb without it fails closed), a base
          with it answers every such request byte for byte as this one;
  --track-expire=50: a00002 and a00006 present at 95 s (silent 55 s) with the
          default, absent with 50; every other byte equal at every checkpoint;
  exclude_dbflags=12: every query equals the default answer minus the flagged
          aircraft, counts included; closest picks the nearest unflagged aircraft;
          repeated parameters OR, in any order; bad values are 400; the answer says
          X-Readsb-Exclude-Dbflags;
  --api-exclude-dbflags=12: applied to every query, a request can't lower it,
          receiver.json says so, the json files are not filtered.
Stdlib only.
"""
import argparse
import gzip
import json
import math
import os
import re
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import time

# ms, the same for every run of one invocation. Ahead of the wall clock: readsb schedules its
# first updates from the wall clock, and a stream that starts in the past would never reach them.
T0 = (int(time.time()) // 60 + 15) * 60 * 1000
GAP_MS = 500  # no traffic in the GAP_MS before a checkpoint (see record())
END_S = 120
CHECKPOINTS = (30, 85, 95, 105, 120)
SILENT_FROM_S = 40
FLAG_BITS = {"0000": 0, "1000": 1, "0100": 2, "0010": 4, "0001": 8, "0011": 12}

# hex, callsign, reg, type, flags (tar1090-db: char j = bit j), lat, lon, alt ft, stops at (s)
AIRCRAFT = (
    (0xA00001, "CLK001", "N101AA", "B738", "0000", 45.500, 9.100, 30000, None),
    (0xA00002, "SIL002", "N102AA", "A320", "0000", 45.600, 9.100, 31000, SILENT_FROM_S),
    (0xA00003, "LADD03", "N103AA", "C25B", "0001", 45.400, 9.100, 32000, None),
    (0xA00004, "PIA004", "N104AA", "C56X", "0010", 45.300, 9.100, 33000, None),
    (0xA00005, "MIL005", "MM62001", "C130", "1000", 45.200, 9.100, 24000, None),
    (0xA00006, "LDPI06", "N106AA", "GLF5", "0011", 45.100, 9.100, 35000, SILENT_FROM_S),
    (0xA00007, "INT007", "N107AA", "B752", "0100", 45.000, 9.100, 36000, None),
    (0xA00008, "LADD03", "N108AA", "B738", "0000", 45.420, 9.100, 34000, None),
)
SILENT = {"a00002", "a00006"}
GS_KT = 240.0  # all fly east at 240 kt


def flags_of(hexid):
    return next(FLAG_BITS[a[4]] for a in AIRCRAFT if "%06x" % a[0] == hexid)


# --- Mode S / Beast encoding -------------------------------------------------------------

def crc24(data88):
    reg = data88 << 24
    for i in range(111, 23, -1):
        if reg >> i & 1:
            reg ^= 0x1FFF409 << (i - 24)
    return reg & 0xFFFFFF


def df17(icao, me):
    data = (17 << 83) | (5 << 80) | (icao << 56) | me
    return ((data << 24) | crc24(data)).to_bytes(14, "big")


def cpr_nl(lat):
    if lat == 0:
        return 59
    if abs(lat) == 87:
        return 2
    if abs(lat) > 87:
        return 1
    a = 1 - math.cos(math.pi / 30)
    b = math.cos(math.pi / 180 * abs(lat)) ** 2
    return int(math.floor(2 * math.pi / math.acos(1 - a / b)))


def cpr_encode(lat, lon, odd):
    dlat = 360.0 / (60 - odd)
    yz = math.floor(2 ** 17 * ((lat % dlat) / dlat) + 0.5)
    rlat = dlat * (yz / 2 ** 17 + math.floor(lat / dlat))
    nl = cpr_nl(rlat) - odd
    dlon = 360.0 / nl if nl > 0 else 360.0
    xz = math.floor(2 ** 17 * ((lon % dlon) / dlon) + 0.5)
    return yz & 0x1FFFF, xz & 0x1FFFF


def me_position(lat, lon, alt, odd):
    n = (alt + 1000) // 25
    alt12 = ((n >> 4) << 5) | (1 << 4) | (n & 0xF)
    yz, xz = cpr_encode(lat, lon, odd)
    return (11 << 51) | (alt12 << 36) | (odd << 34) | (yz << 17) | xz


def me_velocity(gs, track):
    vx, vy = gs * math.sin(math.radians(track)), gs * math.cos(math.radians(track))
    return ((19 << 51) | (1 << 48) | (1 << 43) | ((vx < 0) << 42) | ((round(abs(vx)) + 1) << 32)
            | ((vy < 0) << 31) | ((round(abs(vy)) + 1) << 21) | (1 << 10))


CHARSET = "#ABCDEFGHIJKLMNOPQRSTUVWXYZ##### ###############0123456789######"


def me_ident(callsign):
    chars = 0
    for c in callsign.ljust(8)[:8]:
        chars = (chars << 6) | CHARSET.index(c)
    return (4 << 51) | (3 << 48) | chars


def beast(ms, msg):
    body = ((ms * 12000) % (1 << 48)).to_bytes(6, "big") + bytes([0x60]) + msg
    return b"\x1a3" + body.replace(b"\x1a", b"\x1a\x1a")


def position_at(ac, t):
    lat = ac[5]
    lon = ac[6] + GS_KT / 3600.0 * t / (60.0 * math.cos(math.radians(lat)))
    return lat, lon


def stream():
    """[(ms, frame)] for the whole scenario, sorted by time."""
    out = []
    for i, ac in enumerate(AIRCRAFT):
        icao, callsign, alt, stop = ac[0], ac[1], ac[7], ac[8]
        off = i * 7  # ms: a00001's even position lands exactly on each whole second
        for k in range(END_S + 1):
            if stop is not None and k >= stop:
                break
            for dt, kind in ((0, "even"), (250, "vel"), (500, "odd"), (750, "id")):
                if kind == "id" and k % 5:
                    continue
                ms = k * 1000 + dt + off
                if ms > END_S * 1000 or any(c * 1000 - GAP_MS < ms < c * 1000 for c in CHECKPOINTS):
                    continue
                t = ms / 1000.0
                if kind in ("even", "odd"):
                    lat, lon = position_at(ac, t)
                    me = me_position(lat, lon, alt, kind == "odd")
                elif kind == "vel":
                    me = me_velocity(GS_KT, 90.0)
                else:
                    me = me_ident(callsign)
                out.append((T0 + ms, beast(T0 + ms, df17(icao, me))))
    out.sort(key=lambda x: x[0])
    return out


def write_db(path):
    # tar1090-db format; every field ends with ';' (readsb drops the whole entry otherwise)
    lines = ["%06x;%s;%s;%s;TEST TYPE;2015;TEST OPERATOR;\n" % (a[0], a[2], a[3], a[4]) for a in AIRCRAFT]
    lines += ["b%05x;D-T%03d;A320;0000;PADDING;2000;PADDING;\n" % (j, j) for j in range(60)]  # readsb wants >= 1000 bytes
    with gzip.open(path, "wt") as f:
        f.write("".join(lines))


# --- readsb under test ---------------------------------------------------------------------

def http(sock_path, query, timeout=5):
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    s.settimeout(timeout)
    s.connect(sock_path)
    s.sendall(("GET /%s HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n" % query).encode())
    buf = b""
    while True:
        chunk = s.recv(65536)
        if not chunk:
            break
        buf += chunk
    s.close()
    head, _, body = buf.partition(b"\r\n\r\n")
    lines = head.decode("latin-1").split("\r\n")
    status = int(lines[0].split()[1])
    headers = {}
    for line in lines[1:]:
        k, _, v = line.partition(":")
        headers[k.strip().lower()] = v.strip()
    return status, headers, body


PTIME = re.compile(rb'\n,"ptime": [0-9.]+')


def norm(body):
    """The answer without ptime: the only part that depends on the machine, not the data."""
    return PTIME.sub(b"", body)


def queries(cp):
    lat, lon = position_at(AIRCRAFT[2], cp)  # a00003 (LADD) is the centre: it is the closest
    q = {
        "all": "?all",
        "all_with_pos": "?all_with_pos",
        "jv2": "?all&jv2",
        "box": "?box=44.5,46.5,8.5,11.5",
        "circle": "?circle=%.6f,%.6f,100" % (lat, lon),
        "closest": "?closest=%.6f,%.6f,100" % (lat, lon),
        "find_hex": "?find_hex=a00001,a00002,a00003,a00004,a00006",
        "find_callsign": "?find_callsign=ladd03,pia004,sil002",
        "find_reg": "?find_reg=n103aa,n104aa,n101aa",
        "find_type": "?find_type=c25b,c56x,b738",
        "filter_ladd": "?all&filter_ladd",
        "filter_pia_mil": "?all&filter_pia&filter_mil",
        "box_hex": "?box=44.5,46.5,8.5,11.5&find_hex=a00003",
        "bincraft": "?all_with_pos&bincraft",
    }
    out = dict(q)
    for name, v in q.items():
        out[name + "+x12"] = v + "&exclude_dbflags=12"
    out["all+x0+x12"] = "?all&exclude_dbflags=0&exclude_dbflags=12"
    out["all+x12+x0"] = "?all&exclude_dbflags=12&exclude_dbflags=0"
    out["all+x4"] = "?all&exclude_dbflags=4"
    out["all+x8+x4"] = "?all&exclude_dbflags=8&exclude_dbflags=4"
    out["all+x0"] = "?all&exclude_dbflags=0"
    for bad in ("abc", "-1", "65536", "", "12x"):
        out["bad[%s]" % bad] = "?all&exclude_dbflags=" + bad
    return out


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def sync(beast, ms):
    """Wait until readsb has read all that was sent on the Beast connection, with its clock at ms, and,
    in the same round of reading or an earlier one, what was sent before on its other inputs.

    For the tests that feed several inputs in turn: each has its own connection, and only the order in
    which readsb reads them makes a run repeatable. readsb answers the command 1a 'W' 'O' at once with
    a ping, 1a 'P' and the low 24 bits of its clock."""
    beast.sendall(b"\x1aWO")
    want = b"\x1aP" + struct.pack(">I", ms & 0xFFFFFF)[1:].replace(b"\x1a", b"\x1a\x1a")
    got = b""
    beast.settimeout(20)
    while len(got) < len(want):
        try:
            c = beast.recv(len(want) - len(got))
        except socket.timeout:
            raise SystemExit("FAIL: readsb didn't answer on the Beast input within 20 s")
        if not c:
            raise SystemExit("FAIL: readsb closed the Beast input")
        got += c
    if got != want:
        raise SystemExit("FAIL: readsb's clock is not at %d: answer %r, expected %r" % (ms, got, want))


def record(binary, workdir, name, extra, frames, db):
    """Run binary on the stream; returns {cp: {name: (status, headers, body)}}."""
    d = os.path.join(workdir, name)
    os.makedirs(d)
    sock_path = os.path.join(d, "api.sock")
    port = free_port()
    log = open(os.path.join(d, "log"), "wb")
    args = [binary, "--net-only", "--quiet", "--net-ri-port=0", "--net-ro-port=0", "--net-sbs-port=0",
            "--net-bo-port=0", "--net-bi-port=%d" % port, "--write-json=" + d, "--write-json-every=1",
            "--net-api-port=unix:" + sock_path, "--db-file=" + db, "--devel=accept_synthetic"] + extra
    proc = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT)
    snaps = {}
    try:
        deadline = time.time() + 20
        while time.time() < deadline:
            if os.path.exists(sock_path) and b"Database update done" in open(os.path.join(d, "log"), "rb").read():
                break
            if proc.poll() is not None:
                raise SystemExit("FAIL %s: readsb exited: %s" % (name, open(os.path.join(d, "log")).read()))
            time.sleep(0.1)
        else:
            raise SystemExit("FAIL %s: readsb didn't start (no API socket or database)" % name)
        feed = socket.create_connection(("127.0.0.1", port))
        i = 0
        prev = None
        for cp in CHECKPOINTS:
            last = T0 + cp * 1000 - GAP_MS
            chunk = b""
            while i < len(frames) and frames[i][0] <= last:
                ms, frame = frames[i]
                if ms != prev:
                    chunk += b"\x1a\xe8" + struct.pack("<q", ms)
                    prev = ms
                chunk += frame
                i += 1
            feed.sendall(chunk)
            time.sleep(2.5)  # stale removal (wall clock, every 1 s) runs at cp - GAP_MS
            prev = T0 + cp * 1000
            feed.sendall(b"\x1a\xe8" + struct.pack("<q", prev))  # the tick: clock to cp, no message
            snaps[cp] = settle(d, sock_path, cp, name)
            for qname, q in queries(cp).items():
                snaps[cp][qname] = http(sock_path, q)
        feed.close()
    finally:
        proc.terminate()
        try:
            proc.wait(10)
        except subprocess.TimeoutExpired:
            proc.kill()
        log.close()
    return snaps


def settle(d, sock_path, cp, name):
    """Wait until the API and aircraft.json are at cp and two reads 1.2 s apart are equal."""
    want = "%.3f" % ((T0 + cp * 1000) / 1000.0)
    prev = None
    deadline = time.time() + 30
    time.sleep(0.5)
    while time.time() < deadline:
        _, _, api = http(sock_path, "?all")
        try:
            with open(os.path.join(d, "aircraft.json"), "rb") as f:
                ac = f.read()
            ac_now = "%.3f" % json.loads(ac)["now"]
        except (OSError, ValueError, KeyError):
            ac, ac_now = b"", None
        api_now = "%.3f" % json.loads(api)["now"]
        cur = (norm(api), ac)
        if api_now == want and ac_now == want and cur == prev:
            with open(os.path.join(d, "receiver.json"), "rb") as f:
                rj = f.read()
            return {"aircraft.json": (200, {}, ac), "receiver.json": (200, {}, rj)}
        prev = cur
        time.sleep(1.2)
    raise SystemExit("FAIL %s: outputs did not settle at %ss" % (name, cp))


# --- checks ------------------------------------------------------------------------------

FAILS = []


def check(ok, msg):
    if not ok:
        FAILS.append(msg)
        print("FAIL: " + msg)


def aircraft_list(body, key=None):
    j = json.loads(body)
    if key is None:
        key = "ac" if "ac" in j else "aircraft"
    return j[key]


def without(body, hexes):
    """JSON answer as data, minus the aircraft in hexes and with the counts recomputed."""
    j = json.loads(body)
    key = "ac" if "ac" in j else "aircraft"
    j[key] = [a for a in j[key] if a["hex"] not in hexes]
    for k in ("resultCount", "total"):
        if k in j:
            j[k] = len(j[key])
    j.pop("ptime", None)
    return j


def bincraft_hexes(body):
    size = struct.unpack_from("<I", body, 8)[0]
    return [struct.unpack_from("<I", body, off)[0] & 0xFFFFFF for off in range(size, len(body), size)]


def default_names(snap):
    return [n for n in snap if "+" not in n and not n.startswith("bad[")]


def compare_default(a, b, label, checkpoints=CHECKPOINTS):
    n = 0
    for cp in checkpoints:
        for name in default_names(a[cp]):
            sa, ha, ba = a[cp][name]
            sb, hb, bb = b[cp][name]
            same = sa == sb and norm(ba) == norm(bb) and ha == hb
            check(same, "%s: %ss %s differs" % (label, cp, name))
            n += 1
    return n


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("binary")
    ap.add_argument("--base")
    ap.add_argument("--keep")
    args = ap.parse_args()
    frames = stream()
    work = tempfile.mkdtemp(prefix="rsb")
    try:
        db = os.path.join(work, "aircraft.csv.gz")
        write_db(db)
        binary = os.path.realpath(args.binary)
        print("stream: %d messages over %d s, checkpoints %s" % (len(frames), END_S, list(CHECKPOINTS)))
        default = record(binary, work, "default", [], frames, db)
        te50 = record(binary, work, "te50", ["--track-expire=50"], frames, db)
        server = record(binary, work, "server12", ["--api-exclude-dbflags=12"], frames, db)
        base = record(os.path.realpath(args.base), work, "base", [], frames, db) if args.base else None

        # 0. the data are there: dbFlags reached the output, the silent ones were seen
        d30 = {a["hex"]: a for a in aircraft_list(default[30]["all"][2])}
        check(len(d30) == len(AIRCRAFT), "30s: expected %d aircraft, got %s" % (len(AIRCRAFT), sorted(d30)))
        for hexid, a in d30.items():
            check(a.get("dbFlags", 0) == flags_of(hexid), "30s: %s dbFlags %s" % (hexid, a.get("dbFlags")))
            check("lat" in a, "30s: %s has no position" % hexid)

        # 1. base vs this binary, no option: byte for byte
        if base:
            before = len(FAILS)
            n = compare_default(base, default, "base vs default")
            print("base vs this binary without options: %d outputs compared at %d checkpoints, %s"
                  % (n, len(CHECKPOINTS), "all identical" if len(FAILS) == before else "DIFFERENCES"))
            # a base without exclude_dbflags (before it was added) answers 400 to every request
            # carrying it; a base that has it (every PR since) answers them as this binary does
            base_has_x = base[CHECKPOINTS[0]]["all+x12"][0] == 200
            seen = set()
            for cp in CHECKPOINTS:
                for name, (st, hd, body) in base[cp].items():
                    if "+x" in name or name.startswith("bad["):
                        seen.add(st)
                        if base_has_x:
                            sd, hdd, bdd = default[cp][name]
                            check(st == sd and hd == hdd and norm(body) == norm(bdd),
                                  "base vs default %ss %s differs" % (cp, name))
                        else:
                            check(st == 400, "base %ss %s: answered %s, expected 400" % (cp, name, st))
            if base_has_x:
                print("base readsb has exclude_dbflags: every request carrying it answered as by this binary;"
                      " statuses %s" % sorted(seen))
            else:
                print("base readsb answers every request carrying exclude_dbflags with: %s" % sorted(seen))

        # 2. --track-expire=50
        before = len(FAILS)
        compare_default(default, te50, "te50 vs default", [cp for cp in CHECKPOINTS if cp != 95])
        for cp in (95,):
            dhex = {a["hex"] for a in aircraft_list(default[95]["aircraft.json"][2])}
            thex = {a["hex"] for a in aircraft_list(te50[95]["aircraft.json"][2])}
            check(SILENT <= dhex, "95s default: silent 55 s, expected present: %s" % sorted(SILENT - dhex))
            check(not (SILENT & thex), "95s te50: silent 55 s, expected absent: %s" % sorted(SILENT & thex))
            for name in default_names(default[95]):
                if name in ("receiver.json",):
                    check(default[95][name] == te50[95][name], "95s te50 receiver.json differs")
                    continue
                bd, bt = default[95][name][2], te50[95][name][2]
                if name == "bincraft":
                    check([h for h in bincraft_hexes(bd) if "%06x" % h not in SILENT] == bincraft_hexes(bt),
                          "95s te50 bincraft: other aircraft differ")
                    continue
                check(without(bd, SILENT) == without(bt, set()), "95s te50 %s: differs beyond the silent aircraft" % name)
        # a00002 timeline: present while silent < limit, absent after
        for cp, want_d, want_t in ((85, True, True), (95, True, False), (105, False, False)):
            d = "a00002" in {a["hex"] for a in aircraft_list(default[cp]["all"][2])}
            t = "a00002" in {a["hex"] for a in aircraft_list(te50[cp]["all"][2])}
            check((d, t) == (want_d, want_t), "%ss a00002 present default=%s te50=%s" % (cp, d, t))
        print("--track-expire=50: a00002/a00006 silent 45 s present in both, 55 s present only with the default,"
              " 65 s absent in both; %s" % ("nothing else differs" if len(FAILS) == before else "DIFFERENCES"))

        # 3. exclude_dbflags=12 per request
        before = len(FAILS)
        for cp in CHECKPOINTS:
            s = default[cp]
            for name in default_names(s):
                if name in ("aircraft.json", "receiver.json"):
                    continue
                st, hd, bd = s[name]
                stx, hx, bx = s[name + "+x12"]
                check(st == 200 and stx == 200, "%ss %s: status %s / %s" % (cp, name, st, stx))
                check(hx.get("x-readsb-exclude-dbflags") == "12", "%ss %s+x12: header %s" % (cp, name, hx))
                check("x-readsb-exclude-dbflags" not in hd, "%ss %s: header without a mask" % (cp, name))
                if name == "bincraft":
                    kept = [h for h in bincraft_hexes(bd) if not flags_of("%06x" % h) & 12]
                    check(kept == bincraft_hexes(bx), "%ss bincraft+x12: %s" % (cp, bincraft_hexes(bx)))
                    continue
                flagged = {a["hex"] for a in aircraft_list(bd) if a.get("dbFlags", 0) & 12}
                got = without(bx, set())
                if name == "find_callsign":
                    # one aircraft per callsign: the first unflagged one with it, not "none" when
                    # the first in readsb's hash chain is flagged (a00003 and a00008 are both LADD03)
                    live = aircraft_list(s["all"][2])
                    for call in ("LADD03", "PIA004", "SIL002"):
                        ok = sorted(a["hex"] for a in live
                                    if a.get("flight", "").strip() == call and not a.get("dbFlags", 0) & 12)
                        got_c = [a["hex"] for a in got["aircraft"] if a.get("flight", "").strip() == call]
                        check(len(got_c) == min(1, len(ok)) and set(got_c) <= set(ok),
                              "%ss find_callsign+x12 %s: %s, expected one of %s" % (cp, call, got_c, ok))
                    continue
                if name == "closest":
                    check([a["hex"] for a in aircraft_list(bd)] == ["a00003"], "%ss closest: %s" % (cp, bd[:80]))
                    hexes = [a["hex"] for a in got["aircraft"]]
                    unflagged = [a for a in aircraft_list(s["circle"][2]) if not a.get("dbFlags", 0) & 12]
                    nearest = min(unflagged, key=lambda a: a["dst"])["hex"] if unflagged else None
                    check(hexes == [nearest], "%ss closest+x12: %s, expected %s" % (cp, hexes, nearest))
                    continue
                check(got == without(bd, flagged), "%ss %s+x12: not the default minus %s" % (cp, name, sorted(flagged)))
                check(all(not a.get("dbFlags", 0) & 12 for a in aircraft_list(bx)), "%ss %s+x12: flagged left" % (cp, name))
            all12 = norm(s["all+x12"][2])
            check(norm(s["all+x0+x12"][2]) == all12 and norm(s["all+x12+x0"][2]) == all12,
                  "%ss: repeated exclude_dbflags is not additive" % cp)
            check(norm(s["all+x8+x4"][2]) == all12, "%ss: 8 then 4 is not 12" % cp)
            pia = {a["hex"] for a in aircraft_list(s["all"][2]) if a.get("dbFlags", 0) & 4}
            check(without(s["all+x4"][2], set()) == without(s["all"][2], pia), "%ss: exclude_dbflags=4" % cp)
            check(norm(s["all+x0"][2]) == norm(s["all"][2]), "%ss: exclude_dbflags=0 changed the answer" % cp)
            for bad in ("abc", "-1", "65536", "", "12x"):
                check(s["bad[%s]" % bad][0] == 400, "%ss: exclude_dbflags=%r answered %s" % (cp, bad, s["bad[%s]" % bad][0]))
        print("exclude_dbflags=12: every query = default minus PIA/LADD, closest = nearest unflagged, additive,"
              " bad values 400; %s" % ("ok" if len(FAILS) == before else "DIFFERENCES"))

        # 4. --api-exclude-dbflags=12 on the server
        before = len(FAILS)
        for cp in CHECKPOINTS:
            s, d = server[cp], default[cp]
            flagged = {a["hex"] for a in aircraft_list(d["all"][2]) if a.get("dbFlags", 0) & 12}
            for name in ("all", "jv2", "box", "find_hex", "find_callsign", "find_reg", "filter_ladd", "all+x0"):
                check(without(s[name][2], set()) == without(d[name.replace("+x0", "")][2], flagged),
                      "server12 %ss %s: not the default minus flagged" % (cp, name))
                check(s[name][1].get("x-readsb-exclude-dbflags") == "12", "server12 %ss %s: header" % (cp, name))
            check(json.loads(s["receiver.json"][2]).get("apiExcludeDbFlags") == 12, "server12 receiver.json")
            check(s["aircraft.json"][2] == d["aircraft.json"][2], "server12 %ss: aircraft.json was filtered" % cp)
        check("apiExcludeDbFlags" not in json.loads(default[30]["receiver.json"][2]), "default receiver.json has the key")
        print("--api-exclude-dbflags=12: every query filtered, exclude_dbflags=0 can't lower it, receiver.json"
              " advertises it, aircraft.json not filtered; %s" % ("ok" if len(FAILS) == before else "DIFFERENCES"))
        if args.keep:
            runs = {"default": default, "te50": te50, "server12": server}
            if base:
                runs["base"] = base
            for run, snaps in runs.items():
                for cp, snap in snaps.items():
                    d = os.path.join(args.keep, run, str(cp))
                    os.makedirs(d, exist_ok=True)
                    index = {}
                    for name, (st, hd, body) in snap.items():
                        fn = re.sub(r"[^A-Za-z0-9_.+-]", "_", name)
                        with open(os.path.join(d, fn), "wb") as f:
                            f.write(norm(body))
                        index[name] = {"status": st, "headers": hd, "query": queries(cp).get(name)}
                    with open(os.path.join(d, "index.json"), "w") as f:
                        json.dump(index, f, indent=1, sort_keys=True)
    finally:
        shutil.rmtree(work, ignore_errors=True)
    if FAILS:
        print("%d failures" % len(FAILS))
        sys.exit(1)
    print("ok")


if __name__ == "__main__":
    main()
