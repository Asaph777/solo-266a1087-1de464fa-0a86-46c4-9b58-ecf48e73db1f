#!/usr/bin/env python3
"""End-to-end smoke test for the temperature sampling service.

Runs against a live deployment (docker compose up, or a locally started
uvicorn + two simulators).  Uses only the standard library.

Env vars:
  API_BASE         default http://127.0.0.1:8000
  DEVICE1          default thermostat-1
  DEVICE2          default thermostat-2
  DEVICE1_CONTROL  host:port of device 1's UDP socket (default 127.0.0.1:9101)
  POOL_SIZE        expected pool size (default 5)
  PORT_POOL        the service's initial port list (default 5001-5005)
  RELOAD_PORTS     new port list used by the reload checks (default 5011-5013)
"""
from __future__ import annotations

import json
import os
import socket
import sys
import threading
import time
import urllib.error
import urllib.request

API_BASE = os.environ.get("API_BASE", "http://127.0.0.1:8000").rstrip("/")
DEVICE1 = os.environ.get("DEVICE1", "thermostat-1")
DEVICE2 = os.environ.get("DEVICE2", "thermostat-2")
_ctrl = os.environ.get("DEVICE1_CONTROL", "127.0.0.1:9101")
CONTROL1 = (_ctrl.rpartition(":")[0], int(_ctrl.rpartition(":")[2]))
POOL_SIZE = int(os.environ.get("POOL_SIZE", "5"))
PORT_POOL = os.environ.get("PORT_POOL", "5001-5005")
RELOAD_PORTS = os.environ.get("RELOAD_PORTS", "5011-5013")


def parse_ports(spec: str) -> list[int]:
    ports: list[int] = []
    for chunk in spec.split(","):
        chunk = chunk.strip()
        if not chunk:
            continue
        if "-" in chunk:
            lo, hi = (int(x) for x in chunk.split("-", 1))
            ports.extend(range(lo, hi + 1))
        else:
            ports.append(int(chunk))
    return ports


INITIAL_PORTS = parse_ports(PORT_POOL)
NEW_PORTS = parse_ports(RELOAD_PORTS)

failures: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"{'PASS' if ok else 'FAIL'}  {name}" + (f"  ({detail})" if detail else ""))
    if not ok:
        failures.append(name)


def http(method: str, path: str, payload: dict | None = None) -> tuple[int, dict]:
    data = None if payload is None else json.dumps(payload).encode()
    req = urllib.request.Request(
        API_BASE + path,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"} if data else {},
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read())


def http_get(path: str) -> tuple[int, dict]:
    return http("GET", path)


def replace_ports(ports: list[int]) -> tuple[int, dict]:
    return http("PUT", "/pool", {"ports": ports})


def current_ports() -> list[int]:
    _, body = http_get("/pool")
    return [p["port"] for p in body["current_ports"]]


def draining_ports() -> list[int]:
    _, body = http_get("/pool")
    return [p["port"] for p in body["draining_ports"]]


def set_delay(seconds: float) -> None:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.settimeout(3)
        sock.sendto(f"SET_DELAY {seconds}".encode(), CONTROL1)
        data, _ = sock.recvfrom(64)
        assert data == b"OK", f"SET_DELAY rejected: {data!r}"


def quarantined_ports(device: str) -> set[int]:
    _, body = http_get("/pool")
    return {
        p["port"]
        for p in body["current_ports"] + body["draining_ports"]
        for q in p["quarantined"]
        if q["device"] == device
    }


def dropped_total() -> int:
    _, body = http_get("/pool")
    return sum(
        p["dropped_datagrams"] for p in body["current_ports"] + body["draining_ports"]
    )


def main() -> int:
    # 1. health + basic sampling
    status, _ = http_get("/healthz")
    check("health endpoint", status == 200)

    status, body = http_get(f"/sample?device={DEVICE1}")
    check("sample device 1", status == 200 and isinstance(body.get("temperature"), float), f"{status} {body}")
    status, body = http_get(f"/sample?device={DEVICE2}")
    check("sample device 2", status == 200 and isinstance(body.get("temperature"), float), f"{status} {body}")

    status, _ = http_get("/sample?device=nope")
    check("unknown device -> 404", status == 404)

    # 2. concurrency: POOL_SIZE parallel queries to one device succeed, the rest get 409
    def run_concurrent(n: int, device: str) -> list[int]:
        barrier = threading.Barrier(n)
        results: list[int] = []

        def hit() -> None:
            barrier.wait()
            status, _ = http_get(f"/sample?device={device}")
            results.append(status)

        threads = [threading.Thread(target=hit) for _ in range(n)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        return results

    results = run_concurrent(POOL_SIZE * 2, DEVICE1)
    ok_count = results.count(200)
    busy_count = results.count(409)
    check(
        "same-device concurrency limited by pool",
        ok_count == POOL_SIZE and busy_count == POOL_SIZE,
        f"{ok_count}x200 {busy_count}x409 out of {POOL_SIZE * 2}",
    )

    # 3. timeout -> quarantine
    set_delay(5.0)  # device now answers slower than the query timeout
    status, body = http_get(f"/sample?device={DEVICE1}")
    check("slow device -> 504", status == 504, f"{status} {body}")
    frozen = quarantined_ports(DEVICE1)
    check("quarantine recorded for timed-out (port, device)", len(frozen) == 1, f"ports={frozen}")

    # other device unaffected, may use any port including the quarantined one
    status, body = http_get(f"/sample?device={DEVICE2}")
    check("other device still served during quarantine", status == 200, f"{status} {body}")

    # 4. device 1 must not reuse the quarantined port while frozen
    set_delay(0.2)  # restore normal delay; the pending slow reply stays slow
    status, body = http_get(f"/sample?device={DEVICE1}")
    check(
        "device served from a different port during quarantine",
        status == 200 and body.get("port") not in frozen,
        f"{status} {body} frozen={frozen}",
    )

    # 5. the late reply to the timed-out query arrives during quarantine and is dropped
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline and dropped_total() == 0:
        time.sleep(0.2)
    check("late reply discarded during quarantine", dropped_total() >= 1, f"dropped={dropped_total()}")

    # 6. after the quarantine expires the device is fully usable again
    _, pool_body = http_get("/pool")
    quarantine_seconds = float(pool_body["quarantine_seconds"])
    deadline = time.monotonic() + quarantine_seconds + 5
    while time.monotonic() < deadline and quarantined_ports(DEVICE1):
        time.sleep(0.5)
    check("quarantine expires", not quarantined_ports(DEVICE1))
    status, body = http_get(f"/sample?device={DEVICE1}")
    check("device samples normally after quarantine", status == 200, f"{status} {body}")

    # 7. reload: the new list serves new queries, sampling keeps working
    check("/pool exposes current and draining ports", current_ports() == INITIAL_PORTS, str(current_ports()))
    status, body = replace_ports(NEW_PORTS)
    check("reload accepted", status == 200 and body.get("ports") == NEW_PORTS, f"{status} {body}")
    check(
        "reload: removed ports are not current any more",
        all(p not in current_ports() for p in INITIAL_PORTS if p not in NEW_PORTS),
        str(current_ports()),
    )
    status, body = http_get(f"/sample?device={DEVICE1}")
    check(
        "reload: sampling uses a new-list port",
        status == 200 and body.get("port") in NEW_PORTS,
        f"{status} {body}",
    )
    results = run_concurrent(len(NEW_PORTS) * 2, DEVICE2)
    check(
        "reload: concurrency follows the new list size",
        results.count(200) == len(NEW_PORTS) and results.count(409) == len(NEW_PORTS),
        f"{results.count(200)}x200 {results.count(409)}x409",
    )

    # 8. reload failure from the outside is hard to provoke over the API; the
    #    pool-level rollback is covered by tests/test_pool.py.  Here we only
    #    check that an unusable list is refused without touching the pool.
    for bad in ([], [0], [70000]):
        status, body = replace_ports(bad)
        check(f"invalid reload rejected: {bad!r}", status == 422, f"{status} {body}")
    check("invalid reload leaves the list untouched", current_ports() == NEW_PORTS, str(current_ports()))

    # 9. an in-flight query stays on its (soon removed) port until it finishes,
    #    and that port is released afterwards: it is reported as draining first.
    set_delay(0.6)  # device answers in 0.6s: still inside the 1s query timeout
    holder: dict = {}

    def sample_slow() -> None:
        try:
            holder["result"] = http_get(f"/sample?device={DEVICE1}")
        except Exception as exc:  # noqa: BLE001 - reported below
            holder["result"] = (0, {"error": repr(exc)})

    t = threading.Thread(target=sample_slow)
    t.start()
    busy_port = None
    # The simulator was set to answer in 0.6s; the query must be in flight and
    # answered before the 1s timeout, so look for it promptly.
    deadline = time.monotonic() + 0.25
    while time.monotonic() < deadline:
        _, body = http_get("/pool")
        busy = [p for p in body["current_ports"] if DEVICE1 in p["in_flight"]]
        if busy:
            busy_port = busy[0]["port"]
            break
        time.sleep(0.01)
    check("precondition: a query is in flight", busy_port is not None, f"port={busy_port}")
    keep = [p for p in NEW_PORTS if p != busy_port]
    t0 = time.monotonic()
    status, body = replace_ports(keep)
    reload_s = time.monotonic() - t0
    check("reload does not wait for in-flight queries", reload_s < 0.5, f"{reload_s:.2f}s")
    check(
        "removed busy port is reported as draining",
        status == 200 and busy_port in draining_ports() and busy_port not in current_ports(),
        f"{status} draining={draining_ports()} current={current_ports()}",
    )
    t.join()
    status, body = holder["result"]
    check(
        "in-flight query answered on the removed port",
        status == 200 and body.get("port") == busy_port,
        f"{status} {body}",
    )
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline and busy_port in draining_ports():
        time.sleep(0.05)
    check("removed port released after its last query", busy_port not in draining_ports(), str(draining_ports()))
    set_delay(0.2)

    # 10. quarantine survives list changes: a port dropped from the list is
    #     released at once (it has no in-flight query), but when it comes back
    #     the unexpired quarantine still applies -- only to its device.
    set_delay(5.0)
    status, _ = http_get(f"/sample?device={DEVICE1}")
    check("reload setup: timeout on a new-list port", status == 504, str(status))
    frozen = quarantined_ports(DEVICE1)
    check("reload setup: quarantine recorded", bool(frozen), str(frozen))
    [frozen_port] = frozen
    others = [p for p in current_ports() if p != frozen_port]
    status, body = replace_ports([frozen_port])
    check("list narrowed to the quarantined port", status == 200, f"{status} {body}")
    check(
        "ports dropped with no in-flight query are released at once",
        all(p not in draining_ports() for p in others),
        f"draining={draining_ports()} current={current_ports()}",
    )
    status, body = http_get(f"/sample?device={DEVICE1}")
    check(
        "port re-added: quarantine still applies to its device",
        status == 409,
        f"{status} {body}",
    )
    _, body = http_get("/pool")
    check(
        "re-added port: quarantine visible in /pool",
        any(
            q["device"] == DEVICE1 and p["port"] == frozen_port
            for p in body["current_ports"]
            for q in p["quarantined"]
        ),
        str(body["current_ports"]),
    )
    status, body = http_get(f"/sample?device={DEVICE2}")
    check(
        "re-added port: other device unaffected by the quarantine",
        status == 200 and body.get("port") == frozen_port,
        f"{status} {body}",
    )
    # restore the initial list for a re-runnable deployment
    replace_ports(INITIAL_PORTS)
    check("initial port list restored", current_ports() == INITIAL_PORTS, str(current_ports()))
    set_delay(0.2)

    print()
    if failures:
        print(f"{len(failures)} check(s) FAILED")
        return 1
    print("all checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
