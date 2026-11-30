"""FastAPI sampling service for legacy UDP thermostats."""
from __future__ import annotations

import asyncio
import socket
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

from .config import load_settings, parse_port_list
from .pool import (
    BusyError,
    DeviceQueryPool,
    PoolConfigError,
    PortBindError,
    QueryTimeoutError,
    normalise_ports,
)

settings = load_settings()
pool = DeviceQueryPool(
    settings.pool_ports,
    query_timeout=settings.query_timeout_seconds,
    quarantine_seconds=settings.quarantine_seconds,
)

QUERY_PAYLOAD = b"TEMP?"

# device name -> resolved (ip, port); filled at startup
resolved_devices: dict[str, tuple[str, int]] = {}
name_by_addr: dict[tuple[str, int], str] = {}


async def _resolve_devices(attempts: int = 30, delay: float = 1.0) -> None:
    """Resolve device hostnames once at startup (retrying while the compose
    network comes up).  Replies are matched by source address, so we pin the
    IP instead of resolving per query."""
    loop = asyncio.get_running_loop()
    for name, (host, port) in settings.devices.items():
        last_exc: Exception | None = None
        for _ in range(attempts):
            try:
                infos = await loop.getaddrinfo(
                    host, port, family=socket.AF_INET, type=socket.SOCK_DGRAM
                )
                addr = (infos[0][4][0], port)
                resolved_devices[name] = addr
                name_by_addr[addr] = name
                break
            except socket.gaierror as exc:
                last_exc = exc
                await asyncio.sleep(delay)
        else:
            raise RuntimeError(f"cannot resolve device {name!r} ({host}:{port}): {last_exc}")


@asynccontextmanager
async def lifespan(app: FastAPI):
    await pool.start()
    await _resolve_devices()
    yield
    await pool.close()


app = FastAPI(title="Cold-store temperature sampler", version="1.1.0", lifespan=lifespan)


class PortListRequest(BaseModel):
    """New local UDP port list.

    ``ports`` may be an array of port numbers (``[5001, 5002]``) or a spec
    string using the same syntax as ``PORT_POOL`` (``"5001-5005"``).
    """

    ports: Any = Field(
        ...,
        description='port list, e.g. [5001, 5002] or "5007-5010"',
        examples=[[5001, 5002, 5003]],
    )


@app.get("/healthz")
async def healthz() -> dict:
    return {"status": "ok"}


@app.get("/devices")
async def list_devices() -> dict:
    return {"devices": sorted(settings.devices)}


@app.get("/sample")
async def sample(device: str = Query(..., description="device name from /devices")) -> dict:
    addr = resolved_devices.get(device)
    if addr is None:
        raise HTTPException(status_code=404, detail=f"unknown device {device!r}")
    try:
        data, port, latency = await pool.query(addr, QUERY_PAYLOAD)
    except BusyError:
        raise HTTPException(
            status_code=409,
            detail=f"device {device!r} is busy: no pool port available right now",
        )
    except QueryTimeoutError as exc:
        raise HTTPException(
            status_code=504,
            detail=(
                f"device {device!r} did not answer within "
                f"{settings.query_timeout_seconds}s; port {exc.port} quarantined "
                f"for this device for {exc.quarantine_seconds}s"
            ),
        )
    except OSError as exc:
        raise HTTPException(status_code=502, detail=f"failed to query device {device!r}: {exc}")
    text = data.decode("ascii", "replace").strip()
    try:
        temperature = float(text)
    except ValueError:
        raise HTTPException(
            status_code=502, detail=f"unparseable reply from device {device!r}: {text!r}"
        )
    return {
        "device": device,
        "temperature": temperature,
        "unit": "celsius",
        "port": port,
        "latency_ms": round(latency * 1000, 2),
    }


@app.get("/pool")
async def pool_state() -> dict:
    """Debug view of the port pool.

    ``current_ports`` is the list that serves new queries; ``draining_ports``
    are ports already removed from the list that still hold in-flight queries
    and therefore cannot be closed yet.  Firewall rules can be dropped for a
    port once it shows up in neither section.
    """

    def name_of(addr: tuple[str, int]) -> str:
        return name_by_addr.get(addr, f"{addr[0]}:{addr[1]}")

    state = pool.snapshot(name_of)
    return {
        "query_timeout_seconds": settings.query_timeout_seconds,
        "quarantine_seconds": settings.quarantine_seconds,
        "current_ports": state["current_ports"],
        "draining_ports": state["draining_ports"],
    }


def _parse_reload_ports(raw: str) -> tuple[int, ...]:
    """Parse the ``PORT_POOL`` syntax, translating errors to PoolConfigError."""
    try:
        return parse_port_list(raw)
    except ValueError as exc:
        raise PoolConfigError(str(exc)) from exc


@app.put("/pool")
async def replace_pool_ports(body: PortListRequest) -> dict:
    """Replace the local UDP port list.

    200: the new list is in force.  Ports dropped from the list may still
    appear under ``draining_ports`` until their in-flight queries finish.

    409: a newly added port could not be bound; the ports bound by this
    attempt were released and the previous list is unchanged.  (422: the
    submitted list itself is unusable.)
    """
    try:
        if isinstance(body.ports, str):
            ports = _parse_reload_ports(body.ports)
        elif isinstance(body.ports, (list, tuple)):
            ports = normalise_ports(body.ports)
        else:
            raise PoolConfigError("ports must be a list of port numbers or a string spec")
    except PoolConfigError as exc:
        raise HTTPException(status_code=422, detail=f"invalid port list: {exc}")
    try:
        return await pool.replace_ports(ports)
    except PortBindError as exc:
        raise HTTPException(
            status_code=409,
            detail=(
                f"port {exc.port} could not be bound ({exc.cause}); "
                "the new ports bound by this attempt were released and the "
                "previous port list is still in force"
            ),
        )
