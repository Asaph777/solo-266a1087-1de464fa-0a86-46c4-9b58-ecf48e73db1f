#!/usr/bin/env python3
"""Tests for the UDP port pool's hot port-list replacement.

Standard library only (no FastAPI needed): runs the pool against a small
in-process fake thermostat.

    python3 tests/test_pool.py
"""
from __future__ import annotations

import asyncio
import socket
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.pool import (  # noqa: E402
    BusyError,
    DeviceQueryPool,
    PoolConfigError,
    PortBindError,
    QueryTimeoutError,
)

BASE_PORTS = (5701, 5702, 5703)
EXTRA_PORT = 5704
BLOCKED_PORT = 5705
DEVICE_PORT = 5901
DEVICE_B_PORT = 5902
DEVICE = ("127.0.0.1", DEVICE_PORT)
DEVICE_B = ("127.0.0.1", DEVICE_B_PORT)

failures: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"{'PASS' if ok else 'FAIL'}  {name}" + (f"  ({detail})" if detail else ""))
    if not ok:
        failures.append(name)


class FakeThermostat(asyncio.DatagramProtocol):
    def __init__(self) -> None:
        self.delay = 0.05
        self.transport: asyncio.DatagramTransport | None = None

    def connection_made(self, transport) -> None:  # noqa: ANN001
        self.transport = transport

    def datagram_received(self, data, addr) -> None:  # noqa: ANN001
        payload = b"-18.25"
        loop = asyncio.get_running_loop()
        if self.delay <= 0:
            self.transport.sendto(payload, addr)  # type: ignore[union-attr]
        else:
            loop.call_later(
                self.delay, lambda: self.transport.sendto(payload, addr)  # type: ignore[union-attr]
            )


async def start_thermostat(port: int, delay: float = 0.05):
    loop = asyncio.get_running_loop()
    proto = FakeThermostat()
    proto.delay = delay
    transport, _ = await loop.create_datagram_endpoint(lambda: proto, local_addr=("127.0.0.1", port))
    return transport, proto


def can_bind(port: int) -> bool:
    """True if no socket is holding the local port any more."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.bind(("0.0.0.0", port))
        return True
    except OSError:
        return False
    finally:
        sock.close()


def entries(snapshot: dict, number: int) -> list[dict]:
    return [
        e for e in snapshot["current_ports"] + snapshot["draining_ports"] if e["port"] == number
    ]


async def main() -> int:
    device_t, device = await start_thermostat(DEVICE_PORT)
    device_b_t, device_b = await start_thermostat(DEVICE_B_PORT)

    pool = DeviceQueryPool(BASE_PORTS, query_timeout=0.4, quarantine_seconds=2.0)
    await pool.start()

    def name_of(addr):
        if addr == DEVICE:
            return "A"
        if addr == DEVICE_B:
            return "B"
        return f"{addr[0]}:{addr[1]}"

    try:
        # --- baseline ---------------------------------------------------------
        data, port, _ = await pool.query(DEVICE, b"TEMP?")
        check(
            "baseline sample on a pool port",
            data == b"-18.25" and port in BASE_PORTS,
            f"{data} {port}",
        )

        # --- reload replaces the list for new queries -------------------------
        summary = await pool.replace_ports([5701, 5702, 5704])
        check(
            "reload: added/removed reported",
            summary["added"] == [5704] and summary["removed"] == [5703],
            str(summary),
        )
        check("reload: new port is current", pool.port_numbers == [5701, 5702, 5704], str(pool.port_numbers))

        # Fill every current port with one query to the same device; a further
        # query must be refused, and none may land on the removed port.
        pending = [asyncio.create_task(pool.query(DEVICE, b"TEMP?")) for _ in range(3)]
        await asyncio.sleep(0.02)
        try:
            await pool.query(DEVICE, b"TEMP?")
            busy = False
        except BusyError:
            busy = True
        used_ports = {r[1] for r in await asyncio.gather(*pending)}
        check(
            "reload: new queries only use the new list",
            busy and used_ports == {5701, 5702, 5704},
            f"busy={busy} used={sorted(used_ports)}",
        )

        # --- one failed bind rolls back the whole new list --------------------
        blocker = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        blocker.bind(("0.0.0.0", BLOCKED_PORT))
        try:
            try:
                await pool.replace_ports([5701, 5702, 5703, BLOCKED_PORT])
            except PortBindError as exc:
                check(
                    "reload: failing bind reported",
                    exc.port == BLOCKED_PORT,
                    str(exc),
                )
            else:
                check("reload: failing bind reported", False, "no exception")
        finally:
            blocker.close()

        check(
            "reload failure: previous list still in force",
            pool.port_numbers == [5701, 5702, 5704],
            str(pool.port_numbers),
        )
        data, port, _ = await pool.query(DEVICE, b"TEMP?")
        check("reload failure: sampling continues on old list", data == b"-18.25", f"{data} {port}")
        check("reload failure: port bound by the attempt was released", can_bind(5703), "5703")
        check(
            "reload failure: rolled-back port absent from /pool",
            not entries(pool.snapshot(name_of), 5703),
            "5703",
        )

        # --- in-flight query survives removal; port drains, then releases -----
        device.delay = 0.3
        pending = asyncio.create_task(pool.query(DEVICE, b"TEMP?"))
        await asyncio.sleep(0.02)
        started = next(p.number for p in pool._current if DEVICE in p.in_flight)
        keep = [n for n in pool.port_numbers if n != started]
        t0 = time.monotonic()
        await pool.replace_ports(keep)
        reload_s = time.monotonic() - t0
        check("reload does not wait for in-flight queries", reload_s < 0.1, f"{reload_s:.3f}s")
        snap = pool.snapshot(name_of)
        [entry] = entries(snap, started)
        check(
            "removed busy port listed as draining, with its in-flight query",
            entry["state"] == "draining" and entry["in_flight"] == ["A"],
            str(entry),
        )
        check(
            "removed port absent from current list",
            started not in [e["port"] for e in snap["current_ports"]],
            str(pool.port_numbers),
        )
        data, port, _ = await pending
        check(
            "in-flight query still answered on the removed port",
            data == b"-18.25" and port == started,
            f"{data} {port}",
        )
        snap = pool.snapshot(name_of)
        check(
            "removed port released after the last in-flight query",
            not entries(snap, started) and can_bind(started),
            str(snap["draining_ports"]),
        )
        check("draining list empty once released", snap["draining_ports"] == [], str(snap))

        # --- a draining port re-added while its query is still in flight -------
        device.delay = 0.3
        re_added = keep[0]
        pending = asyncio.create_task(pool.query(DEVICE, b"TEMP?"))
        await asyncio.sleep(0.02)
        busy_port = next(p.number for p in pool._current if DEVICE in p.in_flight)
        check("precondition: query is on re_added port", busy_port == re_added, str(busy_port))
        await pool.replace_ports([n for n in pool.port_numbers if n != busy_port])
        snap = pool.snapshot(name_of)
        check(
            "re-add precondition: port is draining with its query",
            entries(snap, busy_port)[0]["state"] == "draining",
            str(entries(snap, busy_port)),
        )
        await pool.replace_ports([busy_port, *[n for n in pool.port_numbers]])
        snap = pool.snapshot(name_of)
        [entry] = entries(snap, busy_port)
        check(
            "port re-added while in flight stays current and keeps its query",
            entry["state"] == "current" and entry["in_flight"] == ["A"],
            str(entry),
        )
        data, port, _ = await pending
        check(
            "query survives remove -> re-add",
            data == b"-18.25" and port == busy_port,
            f"{data} {port}",
        )
        check("re-added port is back in the current list", busy_port in pool.port_numbers, str(pool.port_numbers))

        # --- quarantine survives remove -> re-add, and stays per device -------
        device.delay = 1.2  # slower than the 0.4s query timeout, inside the 2s quarantine
        try:
            await pool.query(DEVICE, b"TEMP?")
            check("timeout starts a quarantine", False, "no timeout")
            frozen = None
        except QueryTimeoutError as exc:
            frozen = exc.port
        check("timeout starts a quarantine", frozen is not None and frozen in pool.port_numbers)
        snap = pool.snapshot(name_of)
        [entry] = entries(snap, frozen)
        check(
            "quarantine recorded for its device",
            [q["device"] for q in entry["quarantined"]] == ["A"],
            str(entry["quarantined"]),
        )

        # Drop the frozen port: it has no query in flight, so it is released
        # immediately, but the quarantine must be remembered.
        await pool.replace_ports([n for n in pool.port_numbers if n != frozen])
        snap = pool.snapshot(name_of)
        check(
            "port with only a quarantine is released at once",
            not entries(snap, frozen) and can_bind(frozen),
            f"{frozen}",
        )

        # Re-add it as the only current port and prove the quarantine came back.
        await pool.replace_ports([frozen])
        try:
            await pool.query(DEVICE, b"TEMP?")
            check("re-added port: quarantine still applies to its device", False, "query succeeded")
        except BusyError:
            check("re-added port: quarantine still applies to its device", True)
        snap = pool.snapshot(name_of)
        [entry] = entries(snap, frozen)
        check(
            "re-added port: quarantine visible in /pool again",
            [q["device"] for q in entry["quarantined"]] == ["A"],
            str(entry["quarantined"]),
        )

        used_b = await pool.query(DEVICE_B, b"TEMP?")
        check(
            "re-added port: quarantine only affects the original device",
            used_b[1] == frozen,
            f"used {used_b[1]}, frozen {frozen}",
        )

        # The late reply from device A is still discarded after the re-add.
        deadline = time.monotonic() + 1.5
        dropped = 0
        while time.monotonic() < deadline:
            snap = pool.snapshot(name_of)
            dropped = sum(
                e["dropped_datagrams"] for e in snap["current_ports"] + snap["draining_ports"]
            )
            if dropped:
                break
            await asyncio.sleep(0.05)
        check("late reply after re-add is discarded", dropped >= 1, f"dropped={dropped}")
        device.delay = 0.05

        # --- quarantine expires and the re-added port serves A again ----------
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            snap = pool.snapshot(name_of)
            [entry] = entries(snap, frozen)
            if not entry["quarantined"]:
                break
            await asyncio.sleep(0.05)
        data, port, _ = await pool.query(DEVICE, b"TEMP?")
        check(
            "quarantine expires for the re-added port",
            data == b"-18.25" and port == frozen,
            f"{data} {port}",
        )

        # --- invalid lists -----------------------------------------------------
        rejected = []
        for bad in ([], [0], [70000], ["abc"]):
            try:
                await pool.replace_ports(bad)
            except PoolConfigError:
                rejected.append(bad)
        check("invalid port lists rejected", len(rejected) == 4, str(rejected))
        check(
            "invalid list leaves the current list untouched",
            pool.port_numbers == [frozen],
            str(pool.port_numbers),
        )

        # --- same-list reload leaves in-flight queries alone -------------------
        device_b.delay = 0.2
        pending = asyncio.create_task(pool.query(DEVICE_B, b"TEMP?"))
        await asyncio.sleep(0.02)
        await pool.replace_ports(list(pool.port_numbers))
        data, port, _ = await pending
        check("same-list reload leaves in-flight queries alone", data == b"-18.25", f"{data} {port}")
    finally:
        await pool.close()
        device_t.close()
        device_b_t.close()

    print()
    if failures:
        print(f"{len(failures)} check(s) FAILED")
        return 1
    print("all checks passed")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
