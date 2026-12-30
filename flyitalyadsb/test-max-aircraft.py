#!/usr/bin/env python3
"""flyitalyadsb: test for the default of --max-aircraft.

    flyitalyadsb/test-max-aircraft.py path/to/readsb

Upstream 3.16.23 ignores new addresses once 100000 aircraft are in the table (--max-aircraft), except
with --net-ingest. With --write-globe-history (or --write-state) and no receiver location, readsb keeps
every aircraft that had a position for 6 months (removeStaleRange in track.c), so an aggregator's table
is above 100000 at all times: with that default it would never show an aircraft it has not seen before.

Feeds one valid DF17 per made-up address, more than 100000 of them, and reads the size of the table from
--write-prom:
  with --write-globe-history: all of them are in the table;
  with --write-globe-history and --max-aircraft=1000: the option still limits it;
  without --write-globe-history: upstream's default limit, unchanged.
Stdlib only.
"""
import importlib.util
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
_spec = importlib.util.spec_from_file_location("replay", os.path.join(HERE, "test-replay.py"))
R = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(R)

UPSTREAM_LIMIT = 100000
SENT = UPSTREAM_LIMIT + 2000
FIRST = 0x400000


def table_size(prom):
    try:
        with open(prom) as f:
            found = re.search(r"(?m)^readsb_mem_aircraft_count (\d+)$", f.read())
    except FileNotFoundError:
        return None
    return int(found.group(1)) if found else None


def run(binary, work, name, extra, frames):
    """The size of the table after all the frames, once it is the same in three reads 5 s apart."""
    d = os.path.join(work, name)
    os.makedirs(d)
    prom, port = os.path.join(d, "metrics"), R.free_port()
    args = [binary, "--net", "--net-only", "--quiet", f"--net-bi-port={port}", "--net-ro-port=0",
            "--net-bo-port=0", "--net-sbs-port=0", "--net-ri-port=0", f"--write-prom={prom}"]
    args += [a.replace("DIR", d) for a in extra]
    with open(os.path.join(d, "log"), "w") as log:
        proc = subprocess.Popen(args, stdout=log, stderr=log)
    try:
        for _ in range(100):
            try:
                s = socket.create_connection(("127.0.0.1", port), timeout=2)
                break
            except OSError:
                time.sleep(0.1)
        else:
            raise SystemExit(f"{name}: readsb does not listen\n" + open(os.path.join(d, "log")).read())
        with s:
            for i in range(0, len(frames), 2000):
                s.sendall(b"".join(frames[i:i + 2000]))
                time.sleep(0.02)
            seen, deadline = [], time.time() + 90
            while time.time() < deadline:
                time.sleep(5)
                seen.append(table_size(prom))
                if len(seen) >= 3 and seen[-1] and len(set(seen[-3:])) == 1:
                    return seen[-1]
        raise SystemExit(f"{name}: the table size never settled: {seen}")
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=60)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def main():
    binary = os.path.abspath(sys.argv[1])
    me = R.me_ident("TEST1")
    frames = [R.beast(i // 100, R.df17(FIRST + i, me)) for i in range(SENT)]
    work = tempfile.mkdtemp(prefix="max-aircraft-")
    failed = 0
    try:
        for name, extra, want in (
                ("history", ["--write-globe-history=DIR/history"], SENT),
                ("history-limited", ["--write-globe-history=DIR/history", "--max-aircraft=1000"], 1000),
                ("no-history", [], UPSTREAM_LIMIT)):
            got = run(binary, work, name, extra, frames)
            ok = got == want
            failed += not ok
            print(f"{'ok  ' if ok else 'FAIL'} {name}: {got} aircraft in the table for {SENT} addresses, expected {want}",
                  flush=True)
    finally:
        shutil.rmtree(work, ignore_errors=True)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
