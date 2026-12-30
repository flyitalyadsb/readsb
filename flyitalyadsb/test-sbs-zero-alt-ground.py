#!/usr/bin/env python3
"""flyitalyadsb: replay test for --sbs-in-zero-alt-ground.

    flyitalyadsb/test-sbs-zero-alt-ground.py path/to/readsb [--base path/to/base/readsb] [--keep DIR]

Same method as test-stale-fields.py (encoders and helpers from test-replay.py): readsb's clock is
a generated Beast stream's (--devel=accept_synthetic), an SBS input (--net-sbs-in-port, a port
ending in 6, so the MLAT input listens on the one ending in 7) sends lines stamped with the
stream's time, each batch right after the Beast tick that moves the clock there. A client on
--net-sbs-port records what readsb forwards. The SBS lines are shaped like those of an input that
never sets the ground flag: per update MSG,1 (callsign), MSG,3 (altitude, position) and MSG,4
(speed, track, vertical rate), field 22 always empty.

  a30001  SBS only, on the ground from the start: altitude 0, the last approach's gs 140 / track 0
          / -704 fpm repeated, taxiing north at 5 kt.
  a30002  SBS only: approach (1450 ft down to 50 ft, gs 140, track 0, -3000 fpm) until 28 s, on the
          ground (altitude 0, the approach's values repeated) from 29 s, takes off at 150 s (25 ft
          and climbing, gs 160, track 180, +3600 fpm).
  a30003  SBS only, airborne at 3000 ft, gs 250, track 90.
  a30004  ADS-B airborne at 2000 ft (positions and velocity every second), and the SBS input
          sends it at altitude 0 with gs 140 / track 0 / -704 fpm.
  a30005  the MLAT SBS input: altitude 0, no flag, moving west at 150 kt.
  a30006  SBS only, airborne at -50 ft (a negative pressure altitude), east at 100 kt.

Checks, with the option ("on") and without ("off"), same binary:
   on    a30001 at 50, 120 and 200 s: alt_baro "ground", its SBS position, no gs, track or
         baro_rate. a30002: "ground" at 50 and 120 s (no gs/track/baro_rate at 120 s, once the
         approach's values have expired), at 200 s airborne again with its climb's altitude,
         gs 160, track 180, baro_rate 3600.
   off   a30001 and a30002 at 120 s: alt_baro 0 with gs 140, as before the option.
   both  a30003, a30004, a30005 and a30006: the same record with and without the option
         (a30004 at 2000 ft with ADS-B's gs/track, a30006 at -50 ft).
   both  the lines readsb forwards on --net-sbs-port are the same with and without the option
         (the current-time fields 9 and 10 aside).
  --base every output without the option is byte-identical to the base binary's, and so is the
         SBS output.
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

PARKED, LANDS, AIR, BETTER, MLAT, NEG = 0xA30001, 0xA30002, 0xA30003, 0xA30004, 0xA30005, 0xA30006
LAND_S, LIFT_S = 29, 150  # a30002: first line at 0 ft, first line climbing again
SAME = ("a30003", "a30004", "a30005", "a30006")


def sbs(ms, icao, msgtype, call="", alt="", gs="", track="", lat="", lon="", vrate=""):
    t = time.gmtime(ms // 1000)
    d = time.strftime("%Y/%m/%d", t)
    hms = time.strftime("%H:%M:%S", t) + ".%03d" % (ms % 1000)
    f = ["MSG", str(msgtype), "1", "1", "%06X" % icao, "1", d, hms, d, hms, call,
         alt, gs, track, lat, lon, vrate, "", "", "", "", ""]  # field 22 (ground flag) always empty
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

    def update(ms, icao, call, alt, lat, lon, gs, track, vrate, kind=1):
        s(ms, sbs(T0 + ms, icao, 1, call=call), kind)
        s(ms, sbs(T0 + ms, icao, 3, alt=str(alt), lat="%.5f" % lat, lon="%.5f" % lon), kind)
        s(ms, sbs(T0 + ms, icao, 4, gs=str(gs), track=str(track), vrate=str(vrate)), kind)

    for k in range(0, END_S + 1):
        ms = k * 1000 + 900
        # a30001: parked / taxiing, altitude 0, the approach's values repeated
        update(ms, PARKED, "TST301", 0, north(45.6200, 5, k), 8.7100, 140, 0, -704)
        # a30002: approach, ground, take-off
        if k < LAND_S:
            lat = north(45.5600, 140, k)
            update(ms, LANDS, "TST302", 1450 - 50 * k, lat, 8.7300, 140, 0, -3000)
        elif k < LIFT_S:
            lat = north(45.5600, 140, LAND_S) + (0.002 if k > LAND_S + 20 else 0.0001 * (k - LAND_S))
            update(ms, LANDS, "TST302", 0, lat, 8.7300, 140, 0, -3000)
        else:
            lat = north(45.5600, 140, LAND_S) + 0.002 - (160 / 3600.0 * (k - LIFT_S) / 60.0)
            update(ms, LANDS, "TST302", 25 + 60 * (k - LIFT_S), lat, 8.7300, 160, 180, 3600)
        # a30003: SBS only, airborne
        update(ms, AIR, "TST303", 3000, 45.7000, east(45.70, 8.60, 250, k), 250, 90, 0)
        # a30004: ADS-B airborne, and the SBS input says 0 ft with stale values
        for dt, odd in ((100, 0), (600, 1)):
            t = (k * 1000 + dt) / 1000.0
            b(k * 1000 + dt, R.df17(BETTER, R.me_position(45.8000, east(45.80, 8.50, 240, t), 2000, odd)))
        b(k * 1000 + 300, R.df17(BETTER, R.me_velocity(240.0, 90.0)))
        update(ms, BETTER, "TST304", 0, 45.8000, east(45.80, 8.50, 240, k + 0.9), 140, 0, -704)
        # a30005: MLAT input, 0 ft, no flag, moving west
        s(ms, sbs(T0 + ms, MLAT, 3, alt="0", gs="150", track="270", lat="%.5f" % 45.9000,
                  lon="%.5f" % east(45.90, 9.20, -150, k)), 2)
        # a30006: SBS only, airborne at -50 ft
        update(ms, NEG, "TST306", -50, 45.5000, east(45.50, 8.40, 100, k), 100, 90, 0)
    out = [e for e in out if not any(c * 1000 - GAP_MS < e[0] - T0 < c * 1000 for c in CHECKPOINTS)]
    out.sort(key=lambda e: (e[0], e[1]))
    names = {0: "beast", 1: "sbs", 2: "mlat"}
    return [(ms, names[kind], data) for ms, kind, data in out]


# --- readsb under test -------------------------------------------------------------------

def queries():
    return {"all": "?all", "find_hex": "?find_hex=a30001,a30002,a30004", "bincraft": "?all_with_pos&bincraft"}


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
        on, on_fwd = record(binary, work, "on", ["--sbs-in-zero-alt-ground"], evs)
        off, off_fwd = record(binary, work, "off", [], evs)
        base = record(os.path.realpath(args.base), work, "base", [], evs) if args.base else None

        # 1. the input's ground pattern ends on the ground, without its stale values
        before = len(FAILS)
        for src in ("aircraft.json", "all"):
            for cp in CHECKPOINTS:
                p = by_hex(on[cp][src][2]).get("a30001", {})
                check(p.get("alt_baro") == "ground" and p.get("type") == "other" and "lat" in p,
                      "on %ss %s a30001: expected on the ground with its SBS position: %s" % (cp, src, p))
                check(not ({"gs", "track", "baro_rate"} & set(p)),
                      "on %ss %s a30001: stale values taken: %s" % (cp, src, {k: p.get(k) for k in ("gs", "track", "baro_rate")}))
            ld50, ld120, ld200 = (by_hex(on[cp][src][2]).get("a30002", {}) for cp in CHECKPOINTS)
            check(ld50.get("alt_baro") == "ground", "on 50s %s a30002: landed 21 s ago, alt_baro %s" % (src, ld50.get("alt_baro")))
            check(ld120.get("alt_baro") == "ground" and not ({"gs", "track", "baro_rate"} & set(ld120)),
                  "on 120s %s a30002: expected on the ground without gs/track/baro_rate: %s" % (src, ld120))
            check(isinstance(ld200.get("alt_baro"), int) and ld200["alt_baro"] > 2000 and ld200.get("gs") == 160
                  and ld200.get("track") == 180 and ld200.get("baro_rate") == 3600,
                  "on 200s %s a30002: expected climbing after take-off: %s" % (src, ld200))
            for h in ("a30001", "a30002"):
                o = by_hex(off[120][src][2]).get(h, {})
                check(o.get("alt_baro") == 0 and o.get("gs") == 140,
                      "off 120s %s %s: expected the input's 0 ft and gs 140 as before: %s" % (src, h, o))
        print("altitude 0 without the ground flag: a30001 and a30002 on the ground, no gs/track/baro_rate from the"
              " input there, a30002 airborne again after take-off; without the option 0 ft and gs 140 as before; %s"
              % ("ok" if len(FAILS) == before else "DIFFERENCES"))

        # 2. unchanged by the option: airborne SBS, a better source, MLAT, negative altitude
        before = len(FAILS)
        for cp in CHECKPOINTS:
            for src in ("aircraft.json", "all"):
                a_on, a_off = by_hex(on[cp][src][2]), by_hex(off[cp][src][2])
                for h in SAME:
                    check(h in a_on and a_on.get(h) == a_off.get(h),
                          "%ss %s %s differs with the option:\n  on  %s\n  off %s" % (cp, src, h, a_on.get(h), a_off.get(h)))
            a = by_hex(on[cp]["all"][2])
            air, better, neg = a.get("a30003", {}), a.get("a30004", {}), a.get("a30006", {})
            check(air.get("alt_baro") == 3000 and air.get("gs") == 250 and air.get("track") == 90,
                  "%ss a30003: %s" % (cp, air))
            check(better.get("alt_baro") == 2000 and better.get("type") == "adsb_icao"
                  and abs(better.get("gs", 0) - 240) < 1 and abs(better.get("track", 0) - 90) < 1,
                  "%ss a30004 (ADS-B airborne): %s" % (cp, better))
            check(neg.get("alt_baro") == -50 and neg.get("gs") == 100, "%ss a30006: %s" % (cp, neg))
            check(a.get("a30005", {}).get("type") == "mlat", "%ss a30005: %s" % (cp, a.get("a30005")))
        check(len(on_fwd) > 1000 and on_fwd == off_fwd,
              "SBS output: %d lines with the option, %d without, %s" % (len(on_fwd), len(off_fwd),
                                                                       "same" if on_fwd == off_fwd else "different"))
        print("unchanged by the option: airborne SBS a30003, ADS-B airborne a30004 (SBS says 0 ft), MLAT a30005,"
              " -50 ft a30006, and the %d lines forwarded on the SBS output; %s"
              % (len(on_fwd), "ok" if len(FAILS) == before else "DIFFERENCES"))

        # 3. without the option, byte for byte the base's outputs
        if base:
            before = len(FAILS)
            b_snaps, b_fwd = base
            n = 0
            for cp in CHECKPOINTS:
                for name, (st, hd, body) in off[cp].items():
                    sb, hb, bb = b_snaps[cp][name]
                    check(st == sb and hd == hb and R.norm(body) == R.norm(bb), "base vs off: %ss %s differs" % (cp, name))
                    n += 1
            check(b_fwd == off_fwd, "base vs off: SBS output differs (%d / %d lines)" % (len(b_fwd), len(off_fwd)))
            print("base vs this binary without the option: %d outputs at %d checkpoints and the SBS output, %s"
                  % (n, len(CHECKPOINTS), "all identical" if len(FAILS) == before else "DIFFERENCES"))

        if args.keep:
            for run, snaps in (("on", on), ("off", off)):
                for cp, snap in snaps.items():
                    d = os.path.join(args.keep, run, str(cp))
                    os.makedirs(d, exist_ok=True)
                    for name, (_, _, body) in snap.items():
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
