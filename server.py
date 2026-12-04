import os
import json
import random
from aiohttp import web, WSMsgType

ALPHABET = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
next_peer_id = 1
clients = {}      # peer_id -> ws
peer_room = {}    # peer_id -> room_code
rooms = {}        # room_code -> {"host_id", "info", "players"}


def gen_code():
    while True:
        code = "".join(random.choices(ALPHABET, k=6))
        if code not in rooms:
            return code


async def safe_send(ws, payload):
    try:
        if not ws.closed:
            await ws.send_str(json.dumps(payload, separators=(",", ":")))
    except Exception:
        pass


async def broadcast_room(code, payload, exclude_id=None):
    room = rooms.get(code)
    if not room:
        return
    for pid_str in list(room["players"].keys()):
        pid = int(pid_str)
        if exclude_id is not None and pid == exclude_id:
            continue
        ws = clients.get(pid)
        if ws:
            await safe_send(ws, payload)


async def remove_from_room(pid):
    code = peer_room.pop(pid, None)
    if not code or code not in rooms:
        return
    room = rooms[code]
    if room["host_id"] == pid:
        # Host left -> close room and notify squadmates
        for other_str in list(room["players"].keys()):
            other_id = int(other_str)
            if other_id != pid:
                peer_room.pop(other_id, None)
                ws = clients.get(other_id)
                if ws:
                    await safe_send(ws, {"t": "host_left"})
        rooms.pop(code, None)
    else:
        room["players"].pop(str(pid), None)
        await broadcast_room(code, {"t": "lobby", "host_info": room["info"], "players": room["players"]})


async def ws_handler(request):
    global next_peer_id

    # Health check for Render HTTP probes
    if request.headers.get("Upgrade", "").lower() != "websocket":
        return web.Response(text="TextBreach Relay Server Online")

    ws = web.WebSocketResponse(heartbeat=20.0, max_msg_size=1024 * 1024)
    await ws.prepare(request)

    pid = next_peer_id
    next_peer_id += 1
    clients[pid] = ws
    await safe_send(ws, {"t": "welcome", "peer_id": pid})

    try:
        async for msg in ws:
            if msg.type != WSMsgType.TEXT:
                continue
            try:
                data = json.loads(msg.data)
            except Exception:
                continue

            mtype = data.get("t", "")

            if mtype == "list":
                out_rooms = []
                for code, r in rooms.items():
                    out_rooms.append({
                        "code": code,
                        "name": r["info"]["name"],
                        "mode": r["info"]["mode"],
                        "difficulty": r["info"]["difficulty"],
                        "players": len(r["players"]),
                        "max_players": r["info"]["max_players"],
                    })
                await safe_send(ws, {"t": "rooms", "ts": data.get("ts", 0), "rooms": out_rooms})

            elif mtype == "create":
                await remove_from_room(pid)
                code = gen_code()
                max_p = max(2, min(6, int(data.get("max_players", 4))))
                info = {
                    "name": str(data.get("name", "Alpha Squad"))[:26],
                    "mode": str(data.get("mode", "classic")),
                    "difficulty": str(data.get("difficulty", "normal")),
                    "max_players": max_p,
                    "code": code,
                    "port": 7777,
                    "ip": code,
                }
                players = {
                    str(pid): {
                        "name": str(data.get("nick", "Host"))[:16],
                        "ready": True,
                        "is_host": True,
                        "visual": data.get("visual", {}),
                    }
                }
                rooms[code] = {"host_id": pid, "info": info, "players": players}
                peer_room[pid] = code
                await safe_send(ws, {"t": "created", "host_info": info, "players": players})

            elif mtype == "join":
                await remove_from_room(pid)
                code = str(data.get("code", "")).strip().upper()
                room = rooms.get(code)
                if not room:
                    await safe_send(ws, {"t": "error", "reason": "not_found"})
                    continue
                if len(room["players"]) >= room["info"]["max_players"]:
                    await safe_send(ws, {"t": "error", "reason": "full"})
                    continue
                room["players"][str(pid)] = {
                    "name": str(data.get("nick", "Operator"))[:16],
                    "ready": False,
                    "is_host": False,
                    "visual": data.get("visual", {}),
                }
                peer_room[pid] = code
                await safe_send(ws, {"t": "joined", "host_info": room["info"], "players": room["players"]})
                await broadcast_room(code, {"t": "lobby", "host_info": room["info"], "players": room["players"]}, exclude_id=pid)

            elif mtype == "leave":
                await remove_from_room(pid)

            elif mtype == "profile":
                code = peer_room.get(pid)
                if code and code in rooms and str(pid) in rooms[code]["players"]:
                    rooms[code]["players"][str(pid)]["name"] = str(data.get("nick", "Operator"))[:16]
                    rooms[code]["players"][str(pid)]["visual"] = data.get("visual", {})
                    await broadcast_room(code, {"t": "lobby", "host_info": rooms[code]["info"], "players": rooms[code]["players"]})

            elif mtype == "ready":
                code = peer_room.get(pid)
                if code and code in rooms and str(pid) in rooms[code]["players"]:
                    cur = bool(rooms[code]["players"][str(pid)].get("ready", False))
                    rooms[code]["players"][str(pid)]["ready"] = not cur
                    await broadcast_room(code, {"t": "lobby", "host_info": rooms[code]["info"], "players": rooms[code]["players"]})

            elif mtype == "toggle_mode":
                code = peer_room.get(pid)
                if code and code in rooms and rooms[code]["host_id"] == pid:
                    cur_m = rooms[code]["info"]["mode"]
                    rooms[code]["info"]["mode"] = "night" if cur_m == "classic" else "classic"
                    await broadcast_room(code, {"t": "lobby", "host_info": rooms[code]["info"], "players": rooms[code]["players"]})

            elif mtype == "start_raid":
                code = peer_room.get(pid)
                if code and code in rooms and rooms[code]["host_id"] == pid:
                    await broadcast_room(code, {"t": "start_raid", "cfg": data.get("cfg", {})}, exclude_id=pid)

            elif mtype == "relay":
                code = peer_room.get(pid)
                if code and code in rooms:
                    payload = {"t": "relay", "from": pid, "kind": data.get("kind", ""), "data": data.get("data")}
                    if data.get("to_host"):
                        h_ws = clients.get(rooms[code]["host_id"])
                        if h_ws:
                            await safe_send(h_ws, payload)
                    else:
                        await broadcast_room(code, payload, exclude_id=pid)
    finally:
        clients.pop(pid, None)
        await remove_from_room(pid)

    return ws


app = web.Application()
app.router.add_get("/", ws_handler)
app.router.add_get("/ws", ws_handler)

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 10000))
    web.run_app(app, host="0.0.0.0", port=port)
