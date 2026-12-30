#!/usr/bin/env python3
"""flyitalyadsb: replay test for fields that were served stale (SBS speed/track on the ground,
true heading, category).

    flyitalyadsb/test-stale-fields.py path/to/readsb [--keep DIR]

Same method as test-replay.py (its encoders and helpers are imported from it): readsb's clock is
a generated Beast stream's (--devel=accept_synthetic), so what it outputs at a checkpoint depends
only on the input. An SBS input (--net-sbs-in-port) sends lines stamped with the stream's time,
each batch right after the Beast tick that moves the clock there. readsb gets --lat/--lon at
Malpensa, the reference for surface positions.

  a20001  ADS-B on the ground: surface positions every 5 s with no movement and no track. The
          SBS input sends gs 140 / track 330 with the airborne flag every second (stale approach
          values, as an SBS input sends for an aircraft that has landed).
  a20002  SBS only, on the ground: positions and gs 120 / track 0, ground flag on every line.
  a20003  SBS only, airborne: positions, gs 250 / track 90 (control: still taken).
  a20004  ADS-B airborne, track 90 (velocity) and magnetic heading 90 (airspeed), the heading
          turns to 200 at 60 s: more than 45 degrees off the track, no true heading derived.
  a20005  ADS-B ground vehicle: identification TEST, category C2, at 10 and 11 s only, then
          surface positions every 5 s.
  ~a20006 the same with a non-ICAO address (DF18 CF=1).

Checks (the base before the fix fails the ones marked *):
   50 s  a20001 and a20002 have no gs and no track*, a20002 keeps its SBS position (type other);
         a20003 gs 250 / track 90; a20004 true_heading = 90 + declination; a20005 category C2
   75 s  a20004 mag_heading 200 and no true_heading* (the base keeps the old one for 60 s)
 2290 s  38 min after a20005's last identification: still C2 in aircraft.json, the API and
         bincraft* (the base drops it after 37 min, 33 in bincraft); ~a20006 has none, as before
Stdlib only.
"""
import argparse
import importlib.util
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

HERE = os.path.dirname(os.path.abspath(__file__))
_spec = importlib.util.spec_from_file_location("test_replay", os.path.join(HERE, "test-replay.py"))
R = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(R)

T0 = R.T0  # ms, ahead of the wall clock (see test-replay.py)
GAP_MS = R.GAP_MS
CHECKPOINTS = (50, 75, 2290)
END_S = 2290
RX_LAT, RX_LON = 45.630, 8.723  # Malpensa

GROUND = 0xA20001
SBS_GROUND = 0xA20002
SBS_AIR = 0xA20003
HEADING = 0xA20004
VEHICLE = 0xA20005
VEHICLE_NI = 0xA20006
VEHICLE_HEX, VEHICLE_NI_HEX = "a20005", "~a20006"
TURN_S = 60  # a20004's magnetic heading goes from 90 to 200


# --- encoding (Beast via test-replay.py, plus surface, identification with a category, airspeed)

def es(df, ca, icao, me):
    """DF17 (ca = capability, 4 on the ground) or DF18 (ca = CF, 1 = non-ICAO address)."""
    data = (df << 83) | (ca << 80) | (icao << 56) | me
    return ((data << 24) | R.crc24(data)).to_bytes(14, "big")


def cpr_surface(lat, lon, odd):
    dlat = 90.0 / (60 - odd)
    yz = math.floor(2 ** 17 * ((lat % dlat) / dlat) + 0.5)
    rlat = dlat * (yz / 2 ** 17 + math.floor(lat / dlat))
    nl = R.cpr_nl(rlat) - odd
    dlon = 90.0 / nl if nl > 0 else 90.0
    xz = math.floor(2 ** 17 * ((lon % dlon) / dlon) + 0.5)
    return yz & 0x1FFFF, xz & 0x1FFFF


def me_surface(lat, lon, odd):
    # TC 7, movement 0 (no information), track status 0 (no track): a stationary aircraft
    yz, xz = cpr_surface(lat, lon, odd)
    return (7 << 51) | (odd << 34) | (yz << 17) | xz


def me_ident(callsign, tc, ca):
    chars = 0
    for c in callsign.ljust(8)[:8]:
        chars = (chars << 6) | R.CHARSET.index(c)
    return (tc << 51) | (ca << 48) | chars


def me_airspeed(mag_heading, tas):
    # subtype 3: heading status 1, heading in 360/1024, airspeed type 1 (TAS)
    hdg = int(round(mag_heading * 1024 / 360.0)) & 0x3FF
    return ((19 << 51) | (3 << 48) | (1 << 43) | (1 << 42) | (hdg << 32) | (1 << 31)
            | ((tas + 1) << 21) | (1 << 10))


def sbs(ms, icao, msgtype, alt="", gs="", track="", lat="", lon="", ground=""):
    t = time.gmtime(ms // 1000)
    d = time.strftime("%Y/%m/%d", t)
    hms = time.strftime("%H:%M:%S", t) + ".%03d" % (ms % 1000)
    f = ["MSG", str(msgtype), "1", "1", "%06X" % icao, "1", d, hms, d, hms, "",
         alt, gs, track, lat, lon, "", "", "", "", "", ground]
    return (",".join(f) + "\r\n").encode()


def events():
    """[(ms, kind, bytes)], kind "beast" or "sbs", sorted by time (Beast first at equal times)."""
    out = []

    def b(ms, frame):
        out.append((T0 + ms, 0, R.beast(T0 + ms, frame)))

    def s(ms, line):
        out.append((T0 + ms, 1, line))

    g_lat, g_lon = 45.6260, 8.7120
    sg_lat, sg_lon = 45.6280, 8.7150
    v_lat, v_lon = 45.6300, 8.7250
    for k in range(0, 81, 5):  # a20001: sparse surface positions, from 0 s
        b(k * 1000 + 50, es(17, 4, GROUND, me_surface(g_lat, g_lon, (k // 5) % 2)))
    for k in range(3, 81):  # ... and the SBS input's stale airborne speed/track, from 3 s
        s(k * 1000 + 900, sbs(T0 + k * 1000 + 900, GROUND, 4, gs="140", track="330", ground="0"))
    for k in range(0, 81):  # a20002: SBS only, on the ground
        s(k * 1000 + 900, sbs(T0 + k * 1000 + 900, SBS_GROUND, 3, lat="%.5f" % sg_lat, lon="%.5f" % sg_lon,
                               ground="-1"))
        s(k * 1000 + 900, sbs(T0 + k * 1000 + 900, SBS_GROUND, 4, gs="120", track="0", ground="-1"))
    for k in range(0, 81):  # a20003: SBS only, airborne, east at 250 kt
        lat, lon = 45.70, 8.60 + 250.0 / 3600.0 * k / (60.0 * math.cos(math.radians(45.70)))
        s(k * 1000 + 900, sbs(T0 + k * 1000 + 900, SBS_AIR, 3, alt="30000", lat="%.5f" % lat, lon="%.5f" % lon,
                               ground="0"))
        s(k * 1000 + 900, sbs(T0 + k * 1000 + 900, SBS_AIR, 4, gs="250", track="90", ground="0"))
    for k in range(0, 121):  # a20004: airborne, track 90, magnetic heading 90 then 200
        for dt, odd in ((100, 0), (600, 1)):
            t = (k * 1000 + dt) / 1000.0
            lat, lon = 45.80, 8.50 + 240.0 / 3600.0 * t / (60.0 * math.cos(math.radians(45.80)))
            b(k * 1000 + dt, es(17, 5, HEADING, R.me_position(lat, lon, 20000, odd)))
        b(k * 1000 + 300, es(17, 5, HEADING, R.me_velocity(240.0, 90.0)))
        b(k * 1000 + 800, es(17, 5, HEADING, me_airspeed(90 if k < TURN_S else 200, 250)))
    for icao, df, ca in ((VEHICLE, 17, 4), (VEHICLE_NI, 18, 1)):  # the two ground vehicles
        for k in range(0, END_S, 5):
            b(k * 1000 + 200 + (icao & 7), es(df, ca, icao, me_surface(v_lat, v_lon, (k // 5) % 2)))
        for k in (10, 11):
            b(k * 1000 + 400 + (icao & 7), es(df, ca, icao, me_ident("TEST", 2, 2)))
    out = [e for e in out if not any(c * 1000 - GAP_MS < e[0] - T0 < c * 1000 for c in CHECKPOINTS)]
    out.sort(key=lambda e: (e[0], e[1]))
    return [(ms, "beast" if kind == 0 else "sbs", data) for ms, kind, data in out]


# --- readsb under test -------------------------------------------------------------------

def queries():
    return {"all": "?all", "find_hex": "?find_hex=%s" % VEHICLE_HEX, "bincraft": "?all_with_pos&bincraft"}


def record(binary, workdir, name, evs):
    d = os.path.join(workdir, name)
    os.makedirs(d)
    sock_path = os.path.join(d, "api.sock")
    bport, sport = R.free_port(), R.free_port()
    log = open(os.path.join(d, "log"), "wb")
    args = [binary, "--net-only", "--quiet", "--net-ri-port=0", "--net-ro-port=0", "--net-sbs-port=0",
            "--net-bo-port=0", "--net-bi-port=%d" % bport, "--net-sbs-in-port=%d" % sport,
            "--write-json=" + d, "--write-json-every=1", "--net-api-port=unix:" + sock_path,
            "--lat=%.3f" % RX_LAT, "--lon=%.3f" % RX_LON, "--devel=accept_synthetic"]
    proc = subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT)
    snaps = {}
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
        beast = socket.create_connection(("127.0.0.1", bport))
        sbs_in = socket.create_connection(("127.0.0.1", sport))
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
                lines = b""
                while i < len(evs) and evs[i][0] == ms and evs[i][1] == "sbs":
                    lines += evs[i][2]
                    i += 1
                sbs_in.sendall(lines)
                R.sync(beast, ms)
            beast.sendall(chunk)
            time.sleep(2.5)  # stale removal (wall clock, every 1 s) runs at cp - GAP_MS
            prev = T0 + cp * 1000
            beast.sendall(b"\x1a\xe8" + struct.pack("<q", prev))  # the tick: clock to cp, no message
            snaps[cp] = R.settle(d, sock_path, cp, name)
            for qname, q in queries().items():
                snaps[cp][qname] = R.http(sock_path, q)
        beast.close()
        sbs_in.close()
    finally:
        proc.terminate()
        try:
            proc.wait(10)
        except subprocess.TimeoutExpired:
            proc.kill()
        log.close()
    return snaps


# --- checks ------------------------------------------------------------------------------

FAILS = []


def check(ok, msg):
    if not ok:
        FAILS.append(msg)
        print("FAIL: " + msg)


def by_hex(body):
    j = json.loads(body)
    return {a["hex"]: a for a in j["ac" if "ac" in j else "aircraft"]}


def bincraft_categories(body):
    """{hex: category} from a bincraft answer (struct binCraft: hex at 0, category at 64)."""
    size = struct.unpack_from("<I", body, 8)[0]
    out = {}
    for off in range(size, len(body), size):
        h = struct.unpack_from("<I", body, off)[0]
        out[("~" if h & (1 << 24) else "") + "%06x" % (h & 0xFFFFFF)] = body[off + 64]
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("binary")
    ap.add_argument("--keep")
    args = ap.parse_args()
    evs = events()
    work = tempfile.mkdtemp(prefix="rsb")
    try:
        print("stream: %d Beast messages and %d SBS lines over %d s, checkpoints %s"
              % (sum(e[1] == "beast" for e in evs), sum(e[1] == "sbs" for e in evs), END_S, list(CHECKPOINTS)))
        snaps = record(os.path.realpath(args.binary), work, "default", evs)

        # 1. SBS speed/track on the ground
        before = len(FAILS)
        for src in ("aircraft.json", "all"):
            ac = by_hex(snaps[50][src][2])
            for h in ("a20001", "a20002", "a20003", "a20004", VEHICLE_HEX, VEHICLE_NI_HEX):
                check(h in ac, "50s %s: %s missing" % (src, h))
            g, sg, air = ac.get("a20001", {}), ac.get("a20002", {}), ac.get("a20003", {})
            check(g.get("alt_baro") == "ground" and "lat" in g, "50s %s a20001: not on the ground with a position: %s" % (src, g))
            check("gs" not in g and "track" not in g,
                  "50s %s a20001 (ADS-B on the ground): SBS speed/track taken: gs %s track %s" % (src, g.get("gs"), g.get("track")))
            check(sg.get("alt_baro") == "ground" and sg.get("type") == "other" and "lat" in sg,
                  "50s %s a20002: expected an SBS position on the ground: %s" % (src, sg))
            check("gs" not in sg and "track" not in sg,
                  "50s %s a20002 (SBS on the ground): speed/track taken: gs %s track %s" % (src, sg.get("gs"), sg.get("track")))
            check(air.get("gs") == 250 and air.get("track") == 90,
                  "50s %s a20003 (SBS airborne): gs %s track %s, expected 250 / 90" % (src, air.get("gs"), air.get("track")))
        print("SBS on the ground: no gs/track for a20001 (ADS-B ground state) and a20002 (SBS ground flag), the"
              " SBS position kept; airborne SBS a20003 has gs/track; %s" % ("ok" if len(FAILS) == before else "DIFFERENCES"))

        # 2. true heading after a refused derivation
        before = len(FAILS)
        h50 = by_hex(snaps[50]["all"][2]).get("a20004", {})
        h75 = by_hex(snaps[75]["all"][2]).get("a20004", {})
        check(h50.get("track") is not None and abs(h50["track"] - 90) < 1, "50s a20004 track %s" % h50.get("track"))
        check(h50.get("mag_heading") is not None and abs(h50["mag_heading"] - 90) < 1, "50s a20004 mag_heading %s" % h50.get("mag_heading"))
        check(h50.get("true_heading") is not None and 0 < h50["true_heading"] - 90 < 10,
              "50s a20004 true_heading %s, expected 90 + declination" % h50.get("true_heading"))
        check(h75.get("mag_heading") is not None and abs(h75["mag_heading"] - 200) < 1, "75s a20004 mag_heading %s" % h75.get("mag_heading"))
        check("true_heading" not in h75,
              "75s a20004: true_heading %s served next to mag_heading %s (derived from the old one)"
              % (h75.get("true_heading"), h75.get("mag_heading")))
        print("true heading: derived while within 45 degrees of the track, dropped when the new magnetic heading"
              " isn't; %s" % ("ok" if len(FAILS) == before else "DIFFERENCES"))

        # 3. category kept while the aircraft is tracked (ICAO), expires as before (non-ICAO)
        before = len(FAILS)
        for cp in (50, 2290):
            for src in ("aircraft.json", "all", "find_hex"):
                ac = by_hex(snaps[cp][src][2])
                check(ac.get(VEHICLE_HEX, {}).get("category") == "C2",
                      "%ss %s %s: category %s, expected C2" % (cp, src, VEHICLE_HEX, ac.get(VEHICLE_HEX, {}).get("category")))
            ac = by_hex(snaps[cp]["all"][2])
            check(VEHICLE_NI_HEX in ac, "%ss: %s missing" % (cp, VEHICLE_NI_HEX))
            want_ni = "C2" if cp == 50 else None
            check(ac.get(VEHICLE_NI_HEX, {}).get("category") == want_ni,
                  "%ss %s: category %s, expected %s" % (cp, VEHICLE_NI_HEX, ac.get(VEHICLE_NI_HEX, {}).get("category"), want_ni))
            bc = bincraft_categories(snaps[cp]["bincraft"][2])
            check(bc.get(VEHICLE_HEX) == 0xC2, "%ss bincraft %s: category %s, expected 0xc2" % (cp, VEHICLE_HEX, bc.get(VEHICLE_HEX)))
            check(bc.get(VEHICLE_NI_HEX) == (0xC2 if cp == 50 else 0),
                  "%ss bincraft %s: category %s" % (cp, VEHICLE_NI_HEX, bc.get(VEHICLE_NI_HEX)))
        print("category: %s keeps C2 38 min after its last identification (aircraft.json, API, bincraft), %s"
              " expires as before; %s" % (VEHICLE_HEX, VEHICLE_NI_HEX, "ok" if len(FAILS) == before else "DIFFERENCES"))

        if args.keep:
            for cp, snap in snaps.items():
                d = os.path.join(args.keep, str(cp))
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
