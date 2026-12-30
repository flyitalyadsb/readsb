#!/usr/bin/env python3
"""flyitalyadsb: replay test for --sbs-in-ignore-repeated-pos.

    flyitalyadsb/test-sbs-repeated-pos.py path/to/readsb [--base path/to/base/readsb] [--keep DIR]

Same method as test-sbs-zero-alt-ground.py (encoders and helpers from test-replay.py): readsb's
clock is a generated Beast stream's (--devel=accept_synthetic), an SBS input (--net-sbs-in-port,
a port ending in 6, so the MLAT input listens on the one ending in 7) sends lines stamped with the
stream's time, each batch right after the Beast tick that moves the clock there. A client on
--net-sbs-port records what readsb forwards. SBS-only aircraft get MSG,1 (callsign), MSG,3
(altitude, position) and MSG,4 (speed, track, vertical rate) every second.

  a40001  SBS only, airborne at 30000 ft, east at 250 kt. At 30 s the input loses it and from then
          on keeps sending its last position (that of 29 s), altitude 30000, gs 250 / track 90,
          with fresh timestamps, every second until the end.
  a40002  SBS only, airborne at 3000 ft, east at 250 kt throughout.
  a40003  SBS only, ground flag: approach (1450 ft down, gs 140, flag 0) until 28 s, from 29 s on
          the ground (flag -1) at one position, gs 140 still sent.
  a40004  SBS only, an input without the ground flag: parked, altitude 0, one position, the last
          approach's gs 140 / track 0 / -704 fpm repeated.
  a40005  the same input: approach until 28 s, from 29 s altitude 0 at one position, the
          approach's gs 140 / track 0 / -3000 fpm repeated.
  a40006  ADS-B airborne at 2000 ft, east at 240 kt.
  a40007  ADS-B airborne at 20000 ft, the same position in every message, velocity 240 kt.
  a40008  the MLAT SBS input: 5000 ft, the same position every second, gs 150.
  a40009  SBS only, a glider at 3000 ft, north at 60 kt, every line delivered twice 0.4 s apart
          (the copy stamped 0.4 s later).
  a40010  SBS only, a glider at 3000 ft, north at 60 kt, a new position every 4 s, each delivered
          again 2.5 s later with a fresh stamp.
  a40011  SBS only, airborne at 1000 ft, gs 30, the same position every second (below 50 kt).

Runs, same binary: "off" (no option), "on" (--sbs-in-ignore-repeated-pos), "zero"
(--sbs-in-zero-alt-ground) and "both" (the two options).
Checks:
  on, both  a40001: at 50 s its last real position with seen_pos ~20 (not reset by the repeats);
            at 120 and 200 s no position (expired, lastPosition kept), still listed with altitude,
            gs, track and callsign; every other field as without the option.
  off, zero a40001: the repeats are taken, seen_pos < 3.5 at every checkpoint (the issue; readsb
            already drops a repeat within 2 s of the last position as a duplicate, so every third
            one of a 1 s repeat is taken).
  on        a40010: position at every checkpoint, the same as without the option; seen_pos of the
            first delivery (up to 4 s) where without the option the late copy reset it.
  both      a40004 and a40005 (0 ft, same position, stale gs 140): "ground" with their position,
            seen_pos < 3.5 at 50, 120 and 200 s: no ageing, no flapping.
  on/off, both/zero  every other aircraft has the same record with and without the option
            (a40004/a40005 included); the lines forwarded on --net-sbs-port are the same, aircraft
            by aircraft (the current-time fields 9 and 10 aside; lines of different inputs can
            interleave differently from run to run).
  --base    every output of "off" is byte-identical to the base binary's (in binCraft, the two header
            statistics readsb refreshes on the wall clock aside: aircraft with a position, message
            rate), and so is the SBS output, aircraft by aircraft.
Stdlib only.
"""
import argparse
import importlib.util
import json
import math
import os
import random
import re
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
_spec = importlib.util.spec_from_file_location("test_replay", os.path.join(HERE, "test-replay.py"))
R = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(R)

T0 = R.T0
GAP_MS = R.GAP_MS
CHECKPOINTS = (50, 120, 200)
END_S = 200
RX_LAT, RX_LON = 45.630, 8.723

LOST, MOVING, STOPS, PARKED0, LANDS0, ADSB, STUCK, MLAT, TWICE = range(0xA40001, 0xA4000A)
LATE, SLOW = 0xA40010, 0xA40011
LOST_S = 30  # a40001: first repeated line
LAND_S = 29  # a40003, a40005: first line on the ground / at 0 ft
OPT = "--sbs-in-ignore-repeated-pos"
ZERO = "--sbs-in-zero-alt-ground"
STILL_SEEN_POS = 3.5  # the same position every second: every third one is taken (duplicate_check, 2 s)
POS_KEYS = {"lat", "lon", "nic", "rc", "seen_pos", "r_dst", "r_dir", "lastPosition", "messages"}
UNCHANGED = ("a40002", "a40003", "a40006", "a40007", "a40008", "a40009", "a40011")


def sbs(ms, icao, msgtype, call="", alt="", gs="", track="", lat="", lon="", vrate="", ground=""):
    t = time.gmtime(ms // 1000)
    d = time.strftime("%Y/%m/%d", t)
    hms = time.strftime("%H:%M:%S", t) + ".%03d" % (ms % 1000)
    f = ["MSG", str(msgtype), "1", "1", "%06X" % icao, "1", d, hms, d, hms, call,
         alt, gs, track, lat, lon, vrate, "", "", "", "", ground]
    return (",".join(f) + "\r\n").encode()


def north(lat, kt, s):
    return lat + kt / 3600.0 * s / 60.0


def east(lat, lon, kt, s):
    return lon + kt / 3600.0 * s / (60.0 * math.cos(math.radians(lat)))


def events():
    """[(ms, kind, bytes)], kind "beast", "sbs" or "mlat", sorted by time (Beast first)."""
    out = []

    def b(ms, frame):
        out.append((T0 + ms, 0, R.beast(T0 + ms, frame)))

    def s(ms, line, kind=1):
        out.append((T0 + ms, kind, line))

    def update(ms, icao, call, alt, lat, lon, gs, track, vrate, ground=""):
        s(ms, sbs(T0 + ms, icao, 1, call=call))
        s(ms, sbs(T0 + ms, icao, 3, alt=str(alt), lat="%.5f" % lat, lon="%.5f" % lon, ground=ground))
        s(ms, sbs(T0 + ms, icao, 4, gs=str(gs), track=str(track), vrate=str(vrate), ground=ground))

    for k in range(0, END_S + 1):
        ms = k * 1000 + 900
        # a40001: airborne, then the input repeats the last position it had
        kk = min(k, LOST_S - 1)
        update(ms, LOST, "TST401", 30000, 45.9000, east(45.90, 8.20, 250, kk), 250, 90, 0)
        # a40002: airborne, moving throughout
        update(ms, MOVING, "TST402", 3000, 45.7000, east(45.70, 8.60, 250, k), 250, 90, 0)
        # a40003: lands with the ground flag and stops
        if k < LAND_S - 1:
            update(ms, STOPS, "TST403", 1450 - 50 * k, north(45.5000, 140, k), 8.7000, 140, 0, -3000, "0")
        else:
            update(ms, STOPS, "TST403", "", north(45.5000, 140, LAND_S), 8.7000, 140, 0, 0, "-1")
        # a40004: parked, an input without the ground flag (altitude 0, stale values)
        update(ms, PARKED0, "TST404", 0, 45.6200, 8.7100, 140, 0, -704)
        # a40005: lands on that input and stops
        if k < LAND_S - 1:
            update(ms, LANDS0, "TST405", 1450 - 50 * k, north(45.5600, 140, k), 8.7300, 140, 0, -3000)
        else:
            update(ms, LANDS0, "TST405", 0, north(45.5600, 140, LAND_S), 8.7300, 140, 0, -3000)
        # a40006: ADS-B, moving; a40007: ADS-B, the same position in every message
        for dt, odd in ((100, 0), (600, 1)):
            t = (k * 1000 + dt) / 1000.0
            b(k * 1000 + dt, R.df17(ADSB, R.me_position(45.8000, east(45.80, 8.50, 240, t), 2000, odd)))
            b(k * 1000 + dt + 50, R.df17(STUCK, R.me_position(45.4000, 8.9000, 20000, odd)))
        b(k * 1000 + 300, R.df17(ADSB, R.me_velocity(240.0, 90.0)))
        b(k * 1000 + 350, R.df17(STUCK, R.me_velocity(240.0, 90.0)))
        # a40008: MLAT input, the same position
        s(ms, sbs(T0 + ms, MLAT, 3, alt="5000", gs="150", track="270", lat="%.5f" % 45.9500,
                  lon="%.5f" % 9.3000), 2)
        # a40009: every line twice, 0.4 s apart
        for d in (0, 400):
            update(ms + d, TWICE, "TST409", 3000, north(45.3000, 60, k), 8.6000, 60, 0, 0)
        # a40010: a new position every 4 s, sent again 2.5 s later
        if k % 4 == 0:
            for d in (0, 2500):
                update(ms + d, LATE, "TST410", 3000, north(45.2000, 60, k), 8.6000, 60, 0, 0)
        # a40011: slow, the same position
        update(ms, SLOW, "TST411", 1000, 45.1000, 8.5000, 30, 0, 0)
    out = [e for e in out if e[0] - T0 <= END_S * 1000
           and not any(c * 1000 - GAP_MS < e[0] - T0 < c * 1000 for c in CHECKPOINTS)]
    out.sort(key=lambda e: (e[0], e[1]))
    names = {0: "beast", 1: "sbs", 2: "mlat"}
    return [(ms, names[kind], data) for ms, kind, data in out]


# --- readsb under test -------------------------------------------------------------------

def queries():
    return {"all": "?all", "find_hex": "?find_hex=a40001,a40004,a40005,a40010", "bincraft": "?all_with_pos&bincraft"}


def sbs_in_port():
    """A free port ending in 6 whose neighbour ending in 7 (readsb's MLAT SBS input) is free too."""
    for _ in range(200):
        p = random.randrange(20000, 60000) // 10 * 10 + 6
        ok = True
        for q in (p, p + 1):
            s = socket.socket()
            try:
                s.bind(("127.0.0.1", q))
            except OSError:
                ok = False
            finally:
                s.close()
        if ok:
            return p
    raise SystemExit("FAIL: no free port pair for the SBS inputs")


def connect(port, d, name):
    deadline = time.time() + 10
    while True:
        try:
            return socket.create_connection(("127.0.0.1", port))
        except OSError as exc:
            if time.time() > deadline:
                raise SystemExit("FAIL %s: port %d: %s\n%s" % (name, port, exc, open(os.path.join(d, "log")).read()))
            time.sleep(0.2)


def record(binary, workdir, name, extra, evs):
    d = os.path.join(workdir, name)
    os.makedirs(d)
    sock_path = os.path.join(d, "api.sock")
    sport = sbs_in_port()  # readsb also listens on sport + 1 (MLAT), + 2 (PRIO), + 3 (Jaero)
    bport = oport = sport
    while bport in range(sport, sport + 4):
        bport = R.free_port()
    while oport in range(sport, sport + 4) or oport == bport:
        oport = R.free_port()
    log = open(os.path.join(d, "log"), "wb")
    args = [binary, "--net-only", "--quiet", "--net-ri-port=0", "--net-ro-port=0", "--net-sbs-port=%d" % oport,
            "--net-bo-port=0", "--net-bi-port=%d" % bport, "--net-sbs-in-port=%d" % sport,
            "--write-json=" + d, "--write-json-every=1", "--net-api-port=unix:" + sock_path,
            "--lat=%.3f" % RX_LAT, "--lon=%.3f" % RX_LON, "--devel=accept_synthetic"] + extra
    proc = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT)
    snaps = {}
    forwarded = []
    try:
        deadline = time.time() + 20
        while time.time() < deadline:
            if os.path.exists(sock_path) and os.path.exists(os.path.join(d, "receiver.json")):
                break
            if proc.poll() is not None:
                raise SystemExit("FAIL %s: readsb exited: %s" % (name, open(os.path.join(d, "log")).read()))
            time.sleep(0.1)
        else:
            raise SystemExit("FAIL %s: readsb didn't start (no API socket)" % name)
        out = connect(oport, d, name)
        out.settimeout(0.5)
        stop = threading.Event()

        def reader():
            buf = b""
            while not stop.is_set():
                try:
                    c = out.recv(65536)
                except socket.timeout:
                    continue
                except OSError:
                    break
                if not c:
                    break
                buf += c
            forwarded.extend(buf.split(b"\r\n"))

        th = threading.Thread(target=reader)
        th.start()
        beast = connect(bport, d, name)
        sbs_in = connect(sport, d, name)
        mlat_in = connect(sport + 1, d, name)
        time.sleep(0.5)
        i = 0
        prev = None
        for cp in CHECKPOINTS:
            last = T0 + cp * 1000 - GAP_MS
            chunk = b""
            while i < len(evs) and evs[i][0] <= last:
                ms, kind, data = evs[i]
                if kind == "beast":
                    if ms != prev:
                        chunk += b"\x1a\xe8" + struct.pack("<q", ms)
                        prev = ms
                    chunk += data
                    i += 1
                    continue
                # an SBS batch: move the clock to its time first, so readsb takes the lines' stamps
                if ms != prev:
                    chunk += b"\x1a\xe8" + struct.pack("<q", ms)
                    prev = ms
                beast.sendall(chunk)
                chunk = b""
                R.sync(beast, ms)
                lines = {"sbs": b"", "mlat": b""}
                while i < len(evs) and evs[i][0] == ms and evs[i][1] != "beast":
                    lines[evs[i][1]] += evs[i][2]
                    i += 1
                for conn, part in ((mlat_in, lines["mlat"]), (sbs_in, lines["sbs"])):
                    if part:
                        conn.sendall(part)
                        R.sync(beast, ms)
            beast.sendall(chunk)
            time.sleep(2.5)  # stale removal (wall clock, every 1 s) runs at cp - GAP_MS
            prev = T0 + cp * 1000
            beast.sendall(b"\x1a\xe8" + struct.pack("<q", prev))  # the tick: clock to cp, no message
            snaps[cp] = R.settle(d, sock_path, cp, name)
            for qname, q in queries().items():
                snaps[cp][qname] = R.http(sock_path, q)
        time.sleep(1.0)
        stop.set()
        th.join(5)
        out.close()
        beast.close()
        sbs_in.close()
        mlat_in.close()
    finally:
        proc.terminate()
        try:
            proc.wait(10)
        except subprocess.TimeoutExpired:
            proc.kill()
        log.close()
    # fields 9 and 10 are the time of writing (wall clock): out of the comparison
    norm = []
    for line in forwarded:
        f = line.split(b",")
        if len(f) >= 22:
            f[8] = f[9] = b""
            norm.append(b",".join(f))
    return snaps, norm


# --- checks ------------------------------------------------------------------------------

FAILS = []


def check(ok, msg):
    if not ok:
        FAILS.append(msg)
        print("FAIL: " + msg)


def by_hex(body):
    j = json.loads(body)
    return {a["hex"]: a for a in j["ac" if "ac" in j else "aircraft"]}


def without_pos(rec):
    return {k: v for k, v in rec.items() if k not in POS_KEYS}


# binCraft header (api.c): two global statistics that readsb refreshes on the wall clock, so their
# value at a checkpoint depends on how the stream was paced, not on its content: aircraft with a
# position (offset 12) and the message rate (offset 44). Left out of the comparisons.
WALL_CLOCK_HEADER = ((12, 16), (44, 48))


def same_output(name, a, b, label):
    """check() that two answers are the same, binCraft without WALL_CLOCK_HEADER; says what differs."""
    a, b = R.norm(a), R.norm(b)
    if name != "bincraft" or len(a) < 52 or len(b) < 52:
        if a != b:
            i = next((j for j in range(min(len(a), len(b))) if a[j] != b[j]), min(len(a), len(b)))
            check(False, "%s differs at byte %d of %d / %d:\n  %r\n  %r" % (label, i, len(a), len(b), a[max(0, i - 80):i + 80],
                                                                       b[max(0, i - 80):i + 80]))
        return
    size = struct.unpack_from("<I", a, 8)[0]
    ha, hb = bytearray(a[:size]), bytearray(b[:size])
    noted = []
    for lo, hi in WALL_CLOCK_HEADER:
        if ha[lo:hi] != hb[lo:hi]:
            noted.append("offset %d: %d / %d" % (lo, struct.unpack_from("<I", ha, lo)[0], struct.unpack_from("<I", hb, lo)[0]))
        ha[lo:hi] = hb[lo:hi] = b"\0" * (hi - lo)
    if noted:
        print("note: %s, binCraft header statistics differ (wall clock, not compared): %s" % (label, ", ".join(noted)))
    check(ha == hb, "%s: binCraft header differs: %s" % (label, [(j, ha[j], hb[j]) for j in range(len(ha)) if ha[j] != hb[j]]))
    ra = {struct.unpack_from("<I", a, o)[0]: a[o:o + size] for o in range(size, len(a), size)}
    rb = {struct.unpack_from("<I", b, o)[0]: b[o:o + size] for o in range(size, len(b), size)}
    check(set(ra) == set(rb), "%s: binCraft aircraft %s / %s" % (label, ["%x" % h for h in ra], ["%x" % h for h in rb]))
    if set(ra) == set(rb) and list(ra) != list(rb):
        print("note: %s, binCraft records in another order (the order aircraft were first heard across inputs)" % label)
    for h in ra:
        if h in rb and ra[h] != rb[h]:
            check(False, "%s: binCraft record %x differs at %s" % (label, h, [(j, ra[h][j], rb[h][j]) for j in range(size)
                                                                         if ra[h][j] != rb[h][j]]))


def per_aircraft(lines):
    """The forwarded lines by aircraft, each in its order: lines of different inputs and aircraft can
    interleave differently from run to run, those of one aircraft come from one input, in order."""
    out = {}
    for line in lines:
        out.setdefault(line.split(b",")[4], []).append(line)
    return out


def same_fwd(a, b, label):
    pa, pb = per_aircraft(a), per_aircraft(b)
    if pa == pb and len(a) > 1000:
        return
    diff = sorted(h for h in set(pa) | set(pb) if pa.get(h) != pb.get(h))
    detail = ""
    if diff:
        la, lb = pa.get(diff[0], []), pb.get(diff[0], [])
        i = next((j for j in range(min(len(la), len(lb))) if la[j] != lb[j]), min(len(la), len(lb)))
        detail = "; %s: %d / %d lines, first difference at %d:\n  %r\n  %r" % (
            diff[0].decode(), len(la), len(lb), i, la[i] if i < len(la) else None, lb[i] if i < len(lb) else None)
    check(False, "%s: SBS output, %d / %d lines, aircraft differing %s%s" % (label, len(a), len(b),
                                                                            [h.decode() for h in diff], detail))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("binary")
    ap.add_argument("--base")
    ap.add_argument("--keep")
    args = ap.parse_args()
    evs = events()
    work = tempfile.mkdtemp(prefix="rsb")
    try:
        print("stream: %d Beast messages, %d SBS and %d MLAT SBS lines over %d s, checkpoints %s"
              % tuple([sum(e[1] == k for e in evs) for k in ("beast", "sbs", "mlat")] + [END_S, list(CHECKPOINTS)]))
        binary = os.path.realpath(args.binary)
        runs = {}
        for name, extra in (("off", []), ("on", [OPT]), ("zero", [ZERO]), ("both", [OPT, ZERO])):
            runs[name] = record(binary, work, name, extra, evs)
        base = record(os.path.realpath(args.base), work, "base", [], evs) if args.base else None
        snap = {name: r[0] for name, r in runs.items()}
        fwd = {name: r[1] for name, r in runs.items()}
        frozen_lat = float("%.5f" % 45.9000)  # as the input sends it
        frozen_lon = float("%.5f" % east(45.90, 8.20, 250, LOST_S - 1))

        # 1. a lost aircraft's repeated position ages and expires with the option
        before = len(FAILS)
        for src in ("aircraft.json", "all"):
            for run, ref in (("on", "off"), ("both", "zero")):
                for cp in CHECKPOINTS:
                    a = by_hex(snap[run][cp][src][2]).get("a40001", {})
                    o = by_hex(snap[ref][cp][src][2]).get("a40001", {})
                    if cp == 50:
                        check("lat" in a and abs(a["lat"] - frozen_lat) < 1e-6 and abs(a["lon"] - frozen_lon) < 1e-6
                              and 19.5 < a.get("seen_pos", 0) < 21,
                              "%s %ss %s a40001: expected its last real position with seen_pos ~20: %s" % (run, cp, src, a))
                    else:
                        lp = a.get("lastPosition", {})
                        check("lat" not in a and abs(lp.get("lat", 0) - frozen_lat) < 1e-6
                              and abs(lp.get("lon", 0) - frozen_lon) < 1e-6 and lp.get("seen_pos", 0) > cp - 31,
                              "%s %ss %s a40001: expected the position expired (lastPosition only): %s" % (run, cp, src, a))
                    check(a.get("alt_baro") == 30000 and a.get("gs") == 250 and a.get("track") == 90
                          and a.get("flight", "").strip() == "TST401",
                          "%s %ss %s a40001: expected still listed with its other fields: %s" % (run, cp, src, a))
                    check(without_pos(a) == without_pos(o),
                          "%s %ss %s a40001: a field other than the position differs from %s:\n  %s\n  %s"
                          % (run, cp, src, ref, without_pos(a), without_pos(o)))
                    check("lat" in o and o.get("seen_pos", 99) < STILL_SEEN_POS,
                          "%s %ss %s a40001: expected the repeats taken (seen_pos < %s): %s" % (ref, cp, src, STILL_SEEN_POS, o))
        print("a40001 (lost by the input, its last position repeated): seen_pos ~20 at 50 s, expired at 120 and"
              " 200 s, the other fields as without the option (on, and both options); without it the repeats"
              " keep seen_pos < %s; %s" % (STILL_SEEN_POS, "ok" if len(FAILS) == before else "DIFFERENCES"))

        # 2. a duplicate delivered later than 2 s: the first delivery counts
        before = len(FAILS)
        for src in ("aircraft.json", "all"):
            for cp in CHECKPOINTS:
                a = by_hex(snap["on"][cp][src][2]).get("a40010", {})
                o = by_hex(snap["off"][cp][src][2]).get("a40010", {})
                check("lat" in a and a.get("lat") == o.get("lat") and a.get("lon") == o.get("lon")
                      and a.get("seen_pos", 99) < 4.6 and without_pos(a) == without_pos(o),
                      "on %ss %s a40010: expected the same position as without the option, seen_pos < 4.6:\n  on  %s\n  off %s"
                      % (cp, src, a, o))
        a120 = by_hex(snap["on"][120]["all"][2]).get("a40010", {})
        o120 = by_hex(snap["off"][120]["all"][2]).get("a40010", {})
        print("a40010 (each position delivered again 2.5 s later): same position as without the option, seen_pos"
              " at 120 s %s (first delivery) vs %s without; %s"
              % (a120.get("seen_pos"), o120.get("seen_pos"), "ok" if len(FAILS) == before else "DIFFERENCES"))

        # 3. 0 ft with both options: on the ground, the position kept (no ageing, no flapping)
        before = len(FAILS)
        for src in ("aircraft.json", "all"):
            for cp in CHECKPOINTS:
                for h in ("a40004", "a40005"):
                    a = by_hex(snap["both"][cp][src][2]).get(h, {})
                    check(a.get("alt_baro") == "ground" and "lat" in a and a.get("seen_pos", 99) < STILL_SEEN_POS,
                          "both %ss %s %s: expected on the ground with a current position: %s" % (cp, src, h, a))
                    o = by_hex(snap["on"][cp][src][2]).get(h, {})
                    check(o.get("alt_baro") == 0 and "lat" in o and o.get("seen_pos", 99) < STILL_SEEN_POS,
                          "on %ss %s %s: expected 0 ft with a current position, as without the option: %s" % (cp, src, h, o))
        print("a40004/a40005 (0 ft, same position, stale gs 140): with both options on the ground with a current"
              " position at %s s; with this option alone at 0 ft as before; %s"
              % (list(CHECKPOINTS), "ok" if len(FAILS) == before else "DIFFERENCES"))

        # 4. unchanged by the option
        before = len(FAILS)
        for run, ref in (("on", "off"), ("both", "zero")):
            for cp in CHECKPOINTS:
                for src in ("aircraft.json", "all"):
                    a_run, a_ref = by_hex(snap[run][cp][src][2]), by_hex(snap[ref][cp][src][2])
                    for h in UNCHANGED + ("a40004", "a40005"):
                        check(h in a_run and a_run.get(h) == a_ref.get(h),
                              "%ss %s %s differs, %s vs %s:\n  %s\n  %s" % (cp, src, h, run, ref, a_run.get(h), a_ref.get(h)))
            same_fwd(fwd[run], fwd[ref], "%s vs %s" % (run, ref))
        for cp in CHECKPOINTS:
            a = by_hex(snap["on"][cp]["all"][2])
            mv, st, sl = a.get("a40002", {}), a.get("a40003", {}), a.get("a40011", {})
            check("lat" in mv and mv.get("seen_pos", 99) < 2 and mv.get("gs") == 250, "on %ss a40002: %s" % (cp, mv))
            check(st.get("alt_baro") == "ground" and "lat" in st and st.get("seen_pos", 99) < STILL_SEEN_POS,
                  "on %ss a40003: %s" % (cp, st))
            check("lat" in sl and sl.get("seen_pos", 99) < STILL_SEEN_POS and sl.get("gs") == 30, "on %ss a40011: %s" % (cp, sl))
            check(a.get("a40006", {}).get("type") == "adsb_icao" and a.get("a40007", {}).get("type") == "adsb_icao",
                  "on %ss a40006/a40007: %s %s" % (cp, a.get("a40006"), a.get("a40007")))
            check(a.get("a40008", {}).get("type") == "mlat", "on %ss a40008: %s" % (cp, a.get("a40008")))
        print("unchanged by the option (on vs off, both vs zero): moving SBS a40002, ground-flag stop a40003, 0 ft"
              " a40004/a40005, ADS-B a40006 and a40007 (stuck position), MLAT a40008, double delivery a40009, 30 kt"
              " a40011, and the %d lines forwarded on the SBS output; %s"
              % (len(fwd["on"]), "ok" if len(FAILS) == before else "DIFFERENCES"))

        # 5. without the option, byte for byte the base's outputs
        if base:
            before = len(FAILS)
            b_snaps, b_fwd = base
            n = 0
            for cp in CHECKPOINTS:
                for name, (st, hd, body) in snap["off"][cp].items():
                    sb, hb, bb = b_snaps[cp][name]
                    check(st == sb and hd == hb, "base vs off: %ss %s: status/headers differ" % (cp, name))
                    same_output(name, body, bb, "base vs off: %ss %s" % (cp, name))
                    n += 1
            same_fwd(fwd["off"], b_fwd, "off vs base")
            print("base vs this binary without the option: %d outputs at %d checkpoints and the SBS output"
                  " (by aircraft), %s"
                  % (n, len(CHECKPOINTS), "all identical" if len(FAILS) == before else "DIFFERENCES"))

        if args.keep:
            for run, snaps in snap.items():
                for cp, s in snaps.items():
                    d = os.path.join(args.keep, run, str(cp))
                    os.makedirs(d, exist_ok=True)
                    for name, (_, _, body) in s.items():
                        with open(os.path.join(d, re.sub(r"[^A-Za-z0-9_.+-]", "_", name)), "wb") as f:
                            f.write(R.norm(body))
    finally:
        shutil.rmtree(work, ignore_errors=True)
    if FAILS:
        print("%d failures" % len(FAILS))
        sys.exit(1)
    print("ok")


if __name__ == "__main__":
    main()
