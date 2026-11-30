"""UDP port pool for querying legacy cold-store thermostats.

The legacy controllers answer a UDP query with a single datagram that carries
only a temperature -- there is no request id in the reply.  A response can
therefore only be matched to a request by the (local port, remote address)
pair it arrives on.  That constraint drives the three rules enforced here:

1. One local port may talk to several *different* devices at the same time
   (their replies are distinguished by source address).
2. Concurrent in-flight queries to the *same* device must use *different*
   ports (two replies from the same device on one port would be
   indistinguishable).
3. After a query times out, the device's reply may still arrive late.  For a
   configurable quarantine period the (port, device) pair is frozen: late
   datagrams from that device on that port are discarded and the port is not
   used again for that device.  Other devices keep using the port normally.

Replacing the port list
-----------------------
The local port list can be replaced at any time with ``replace_ports``.
A list is applied as a unit and the rules above are unchanged:

4. Every *newly* added port is bound before the new list takes over.  If any
   of them fails to bind, the ports bound by this attempt are closed again and
   the old list stays in force: a reload is never half applied.  Ports that
   are already in the pool are never rebound, so a reload can happen while
   queries are in flight.
5. A reload does not wait for in-flight queries.  A query that was already
   sent stays on its port until the reply arrives or the query times out.
6. Only the new list serves *new* queries.  A port dropped from the list moves
   to the *draining* set: it keeps its socket and its in-flight queries but is
   never acquired again.  When its last in-flight query ends the socket is
   closed and the port is released.  Quarantine time does not hold a port
   open; the quarantine record is kept separately.
7. Quarantine state belongs to the (port, device) pair, not to the list.  A
   port re-added while its old queries are still in flight reuses that socket
   and those queries, and an unexpired quarantine is restored when the port
   comes back.  Quarantine still only affects the device it was recorded for.

All mutable state is only touched from the event-loop thread, and no `await`
happens between checking a port and reserving it, so the check-and-reserve
sequence is atomic without locks.  ``replace_ports`` only awaits while binding
brand-new sockets; its promotion step is synchronous and therefore cannot
interleave with an acquire.
"""
from __future__ import annotations

import asyncio
import socket
import time
from dataclasses import dataclass
from typing import Callable, Iterable

Address = tuple[str, int]  # (ip, port)

STATE_CURRENT = "current"
STATE_DRAINING = "draining"


class BusyError(Exception):
    """No port in the current list is usable for the requested device."""


class QueryTimeoutError(Exception):
    """The device did not answer within the configured timeout."""

    def __init__(self, port: int, quarantine_seconds: float) -> None:
        super().__init__(f"no reply on port {port} within timeout")
        self.port = port
        self.quarantine_seconds = quarantine_seconds


class PoolConfigError(Exception):
    """The requested port list is not usable (empty, out of range, ...)."""


class PortBindError(Exception):
    """A newly added port could not be bound; the reload was rolled back."""

    def __init__(self, port: int, cause: BaseException) -> None:
        super().__init__(f"cannot bind local UDP port {port}: {cause}")
        self.port = port
        self.cause = cause


def normalise_ports(ports: Iterable[int]) -> tuple[int, ...]:
    """Validate a port list and return it de-duplicated in the given order."""
    try:
        numbers = [int(p) for p in ports]
    except (TypeError, ValueError) as exc:
        raise PoolConfigError(f"port list must contain integers: {exc}") from exc
    if not numbers:
        raise PoolConfigError("port list must contain at least one port")
    for number in numbers:
        if not 1 <= number <= 65535:
            raise PoolConfigError(f"invalid port: {number}")
    return tuple(dict.fromkeys(numbers))


@dataclass
class _InFlight:
    future: "asyncio.Future[bytes]"
    started_at: float


class _PortProtocol(asyncio.DatagramProtocol):
    def __init__(self, port: "PoolPort") -> None:
        self._port = port

    def datagram_received(self, data: bytes, addr) -> None:  # noqa: ANN001 - asyncio API
        self._port.on_datagram(data, (addr[0], addr[1]))


class PoolPort:
    """One local UDP socket plus the bookkeeping for the (port, device) pairs using it."""

    def __init__(self, number: int) -> None:
        self.number = number
        self.state = STATE_CURRENT
        self.transport: asyncio.DatagramTransport | None = None
        self.sock: socket.socket | None = None
        self.in_flight: dict[Address, _InFlight] = {}
        self.quarantine_until: dict[Address, float] = {}  # monotonic expiry per device
        self.matched_datagrams = 0
        self.dropped_datagrams = 0  # late (quarantined) or unsolicited datagrams

    def on_datagram(self, data: bytes, addr: Address) -> None:
        entry = self.in_flight.get(addr)
        if entry is None or entry.future.done():
            # No query is waiting for this (port, device): it is either a late
            # reply inside the quarantine window or unsolicited junk.  Drop it.
            self.dropped_datagrams += 1
            return
        self.matched_datagrams += 1
        entry.future.set_result(data)

    def quarantined(self, addr: Address, now: float) -> bool:
        expiry = self.quarantine_until.get(addr)
        if expiry is None:
            return False
        if expiry > now:
            return True
        del self.quarantine_until[addr]  # expired: pair is usable again
        return False


class DeviceQueryPool:
    def __init__(self, ports, query_timeout: float, quarantine_seconds: float) -> None:
        self._current = [PoolPort(p) for p in normalise_ports(ports)]
        self._draining: dict[int, PoolPort] = {}
        # (port, device) -> monotonic expiry.  Kept even while a port is
        # released so an unexpired quarantine survives a remove/re-add cycle.
        self._quarantines: dict[tuple[int, Address], float] = {}
        self._timeout = query_timeout
        self._quarantine = quarantine_seconds
        # Binds happen with awaits, so two reloads could otherwise interleave
        # their swaps.  Sampling never takes this lock.
        self._reload_lock = asyncio.Lock()

    @property
    def port_numbers(self) -> list[int]:
        """Ports of the current list (the ones new queries may use)."""
        return [p.number for p in self._current]

    @property
    def draining_port_numbers(self) -> list[int]:
        """Ports dropped from the list that still have queries in flight."""
        return sorted(self._draining)

    async def start(self) -> None:
        started: list[PoolPort] = []
        try:
            for port in self._current:
                await self._open(port)
                started.append(port)
        except BaseException:
            for p in started:
                self._close_transport(p)
            raise

    async def close(self) -> None:
        for p in list(self._current) + list(self._draining.values()):
            self._close_transport(p)

    async def _open(self, port: PoolPort) -> None:
        """Bind a new socket for *port*, raising PortBindError on failure."""
        loop = asyncio.get_running_loop()
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        except OSError as exc:  # e.g. out of file descriptors
            raise PortBindError(port.number, exc) from exc
        try:
            sock.bind(("0.0.0.0", port.number))
            sock.setblocking(False)
        except OSError as exc:
            sock.close()
            raise PortBindError(port.number, exc) from exc
        try:
            transport, _ = await loop.create_datagram_endpoint(
                lambda p=port: _PortProtocol(p), sock=sock
            )
        except BaseException as exc:
            sock.close()
            if isinstance(exc, OSError):
                raise PortBindError(port.number, exc) from exc
            raise
        port.transport = transport  # type: ignore[assignment]
        port.sock = sock

    @staticmethod
    def _close_transport(port: PoolPort) -> None:
        """Close the socket *now* so the port is immediately free again.

        ``transport.close()``/``abort()`` only schedule the close for the next
        loop iteration; a released port may have to be bound again (re-added
        to the list) or handed back to the firewall right away, so the
        underlying socket is closed synchronously.  The transport has no
        pending sends when a port is released (its queries have all ended).
        """
        if port.transport is not None:
            port.transport.abort()
            port.transport = None
        if port.sock is not None:
            port.sock.close()
            port.sock = None

    async def replace_ports(self, ports: Iterable[int]) -> dict[str, list[int]]:
        """Replace the local port list as a unit.

        Returns a summary with the list now in force, the numbers added and
        removed in this call, and the numbers still draining.

        Raises PoolConfigError for an unusable list and PortBindError if any
        newly added port cannot be bound (in which case nothing changed).
        """
        new_order = normalise_ports(ports)
        async with self._reload_lock:
            return await self._replace(new_order)

    async def _replace(self, new_order: tuple[int, ...]) -> dict[str, list[int]]:
        old_order = tuple(self.port_numbers)
        if new_order == old_order:
            # Same list: keep existing sockets and in-flight queries untouched.
            return {
                "ports": list(new_order),
                "added": [],
                "removed": [],
                "draining": self.draining_port_numbers,
            }

        current_by_number = {p.number: p for p in self._current}
        draining_by_number = dict(self._draining)
        # A number that is current or draining already owns a socket on that
        # port; rebinding it would fail and needlessly reject the reload.  Reuse
        # it instead, so re-adding a draining port keeps its in-flight queries
        # (and so the quarantine state of that very socket).
        to_bind = [
            n for n in new_order if n not in current_by_number and n not in draining_by_number
        ]
        bound: dict[int, PoolPort] = {}
        try:
            for number in to_bind:
                port = PoolPort(number)
                await self._open(port)  # a failure propagates...
                bound[number] = port
        except BaseException:
            # ...and every port bound by this attempt is released again, while
            # the previous list keeps serving queries untouched.
            for port in bound.values():
                self._close_transport(port)
            raise

        # From here on, no await: the swap is atomic with respect to acquires.
        now = time.monotonic()
        by_number = {**current_by_number, **draining_by_number, **bound}
        new_current = [by_number[n] for n in new_order]
        kept = {p.number for p in new_current}

        for port in new_current:
            if port.number in self._draining:
                del self._draining[port.number]  # back in the list: not draining any more
            port.state = STATE_CURRENT

        for port in bound.values():
            self._restore_quarantine(port, now)

        for port in self._current:
            if port.number not in kept:
                port.state = STATE_DRAINING
                self._draining[port.number] = port

        self._current = new_current
        self._sweep_draining(now)

        return {
            "ports": list(new_order),
            "added": [n for n in new_order if n not in old_order],
            "removed": [n for n in old_order if n not in new_order],
            "draining": self.draining_port_numbers,
        }

    def _restore_quarantine(self, port: PoolPort, now: float) -> None:
        for (number, addr), expiry in self._quarantines.items():
            if number == port.number and expiry > now and addr not in port.quarantine_until:
                port.quarantine_until[addr] = expiry

    def _sweep_draining(self, now: float | None = None) -> None:
        """Release draining ports with no in-flight query and prune expired records."""
        if now is None:
            now = time.monotonic()
        for number, port in list(self._draining.items()):
            if not port.in_flight:
                self._close_transport(port)
                del self._draining[number]
        for key, expiry in list(self._quarantines.items()):
            if expiry <= now:
                del self._quarantines[key]

    def _acquire(self, addr: Address) -> tuple[PoolPort, "_InFlight"]:
        """Reserve (port, addr) on the first usable port of the current list.
        Runs synchronously in the event loop, so the scan-and-reserve sequence
        cannot race."""
        now = time.monotonic()
        for port in self._current:
            if addr in port.in_flight:
                continue  # rule 2: same device already in flight on this port
            if port.quarantined(addr, now):
                continue  # rule 3: pair frozen after an earlier timeout
            fut: "asyncio.Future[bytes]" = asyncio.get_running_loop().create_future()
            entry = _InFlight(fut, now)
            port.in_flight[addr] = entry
            return port, entry
        raise BusyError(f"no pool port available for {addr[0]}:{addr[1]}")

    async def query(self, addr: Address, payload: bytes) -> tuple[bytes, int, float]:
        """Send *payload* to *addr* from a pooled port and await the reply.

        Returns (response_bytes, local_port, latency_seconds).
        Raises BusyError immediately if no port is usable for this device, and
        QueryTimeoutError (starting the quarantine) if the reply is late.
        """
        port, entry = self._acquire(addr)
        assert port.transport is not None
        try:
            port.transport.sendto(payload, addr)
        except OSError:
            if port.in_flight.get(addr) is entry:
                del port.in_flight[addr]
            self._sweep_draining()
            raise
        try:
            data = await asyncio.wait_for(entry.future, timeout=self._timeout)
        except asyncio.TimeoutError:
            expiry = time.monotonic() + self._quarantine
            existing = self._quarantines.get((port.number, addr))
            if existing is not None and existing > expiry:
                expiry = existing  # never shorten a running quarantine
            self._quarantines[(port.number, addr)] = expiry
            if port.transport is not None:
                # If this port object was released meanwhile, the same number
                # may already be bound afresh: the stale reply belongs to the
                # old socket and must not freeze the new one.  The number-keyed
                # record alone keeps the quarantine then.
                port.quarantine_until[addr] = expiry
            raise QueryTimeoutError(port.number, self._quarantine)
        finally:
            if port.in_flight.get(addr) is entry:
                del port.in_flight[addr]
            # A port dropped from the list is released once its last query ends.
            self._sweep_draining()
        return data, port.number, time.monotonic() - entry.started_at

    def _port_view(self, port: PoolPort, name_of: Callable[[Address], str], now: float) -> dict:
        return {
            "port": port.number,
            "state": port.state,
            "in_flight": [name_of(a) for a in port.in_flight],
            "quarantined": [
                {"device": name_of(a), "remaining_seconds": round(exp - now, 3)}
                for a, exp in port.quarantine_until.items()
                if exp > now
            ],
            "matched_datagrams": port.matched_datagrams,
            "dropped_datagrams": port.dropped_datagrams,
        }

    def snapshot(self, name_of: Callable[[Address], str]) -> dict[str, list[dict]]:
        """Current list and not-yet-released old ports, kept separate."""
        now = time.monotonic()
        return {
            "current_ports": [self._port_view(p, name_of, now) for p in self._current],
            "draining_ports": [
                self._port_view(p, name_of, now)
                for p in sorted(self._draining.values(), key=lambda p: p.number)
            ],
        }
