#!/usr/bin/env python3
"""WebRTC signalling and fallback relay server for the browser P2P demo."""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import re
import secrets
import time
from dataclasses import dataclass, field
from typing import Any

import websockets
from websockets.server import WebSocketServerProtocol

LOG = logging.getLogger("p2p-signaling")


@dataclass
class Client:
    id: str
    group: str
    ws: WebSocketServerProtocol
    name: str = ""
    joined_at: float = field(default_factory=time.time)


groups: dict[str, dict[str, Client]] = {}
clients: dict[WebSocketServerProtocol, Client] = {}
SAFE_ID = re.compile(r"[^a-zA-Z0-9_.:-]")


def make_client_id(requested: Any, members: dict[str, Client]) -> str:
    base = SAFE_ID.sub("-", str(requested or "").strip())[:64].strip("-._:")
    if not base:
        base = secrets.token_urlsafe(8)
    candidate = base
    while candidate in members:
        candidate = f"{base}-{secrets.token_urlsafe(3)}"
    return candidate


def peer_payload(client: Client) -> dict[str, Any]:
    return {
        "id": client.id,
        "name": client.name or client.id,
        "group": client.group,
        "joinedAt": client.joined_at,
    }


async def send(client: Client, payload: dict[str, Any]) -> None:
    await client.ws.send(json.dumps(payload, ensure_ascii=False))


async def broadcast_peers(group: str) -> None:
    members = groups.get(group, {})
    peers = [peer_payload(c) for c in members.values()]
    dead: list[Client] = []
    for client in list(members.values()):
        try:
            await send(client, {"type": "peers", "peers": [p for p in peers if p["id"] != client.id]})
        except Exception:
            dead.append(client)
    for client in dead:
        await unregister(client.ws)


async def unregister(ws: WebSocketServerProtocol) -> None:
    client = clients.pop(ws, None)
    if not client:
        return
    members = groups.get(client.group)
    if members:
        members.pop(client.id, None)
        if members:
            await broadcast_peers(client.group)
        else:
            groups.pop(client.group, None)
    ip, port = ws.remote_address if ws.remote_address else ("unknown", 0)
    LOG.info("Client left: id=%s group=%s socket_address=%s:%s", client.id, client.group, ip, port)


async def route_signal(sender: Client, data: dict[str, Any]) -> None:
    target_id = data.get("to")
    target = groups.get(sender.group, {}).get(target_id)
    if not target:
        await send(sender, {"type": "error", "message": f"peer {target_id!r} is not online"})
        return
    payload = {k: v for k, v in data.items() if k not in {"to"}}
    payload["from"] = sender.id
    await send(target, payload)

    msg_type = data.get("type", "unknown")
    sender_ip, sender_port = sender.ws.remote_address if sender.ws.remote_address else ("unknown", 0)
    target_ip, target_port = target.ws.remote_address if target.ws.remote_address else ("unknown", 0)

    LOG.info(
        "Routing %s: from %s (%s:%s) to %s (%s:%s)",
        msg_type, sender.id, sender_ip, sender_port, target.id, target_ip, target_port
    )

    if msg_type == "ice":
        candidate_info = data.get("candidate", {})
        candidate_str = candidate_info.get("candidate", "") if isinstance(candidate_info, dict) else ""
        if candidate_str:
            try:
                parts = candidate_str.split()
                if len(parts) >= 8:
                    proto = parts[2]
                    cand_ip = parts[4]
                    cand_port = parts[5]
                    cand_type = parts[7]

                    type_desc = {
                        "host": "内网(host)",
                        "srflx": "公网反射(srflx)",
                        "prflx": "对端反射(prflx)",
                        "relay": "中继(relay)"
                    }.get(cand_type, cand_type)

                    LOG.info(
                        "  [ICE Candidate Detail] Type: %s, Protocol: %s, Address: %s:%s",
                        type_desc, proto.upper(), cand_ip, cand_port
                    )
            except Exception:
                pass


async def handle_message(ws: WebSocketServerProtocol, raw: str) -> None:
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        await ws.send(json.dumps({"type": "error", "message": "invalid JSON"}))
        return

    msg_type = data.get("type")
    if msg_type == "join":
        group = str(data.get("group", "")).strip()
        if not group:
            await ws.send(json.dumps({"type": "error", "message": "group is required"}))
            return
        members = groups.setdefault(group, {})
        client_id = make_client_id(data.get("id"), members)
        client = Client(id=client_id, group=group, ws=ws, name=str(data.get("name", "")).strip())
        clients[ws] = client
        members[client_id] = client
        await send(client, {"type": "joined", "id": client.id, "group": group})
        await broadcast_peers(group)
        ip, port = ws.remote_address if ws.remote_address else ("unknown", 0)
        LOG.info("Client joined: id=%s group=%s socket_address=%s:%s name=%s", client.id, group, ip, port, client.name)
        return

    sender = clients.get(ws)
    if not sender:
        await ws.send(json.dumps({"type": "error", "message": "join a group before sending messages"}))
        return

    if msg_type in {"offer", "answer", "ice", "tunnel"}:
        await route_signal(sender, data)
    elif msg_type == "refresh":
        await broadcast_peers(sender.group)
    else:
        await send(sender, {"type": "error", "message": f"unknown message type: {msg_type}"})


async def handler(ws: WebSocketServerProtocol) -> None:
    try:
        async for raw in ws:
            await handle_message(ws, raw)
    finally:
        await unregister(ws)


async def main() -> None:
    parser = argparse.ArgumentParser(description="WebRTC signalling and fallback tunnel relay server")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", default=8765, type=int)
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args()

    logging.basicConfig(level=getattr(logging, args.log_level.upper(), logging.INFO), format="%(asctime)s %(levelname)s %(message)s")
    async with websockets.serve(handler, args.host, args.port, ping_interval=20, ping_timeout=20):
        LOG.info("signalling server listening on ws://%s:%s", args.host, args.port)
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
