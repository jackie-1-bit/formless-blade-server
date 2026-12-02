from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager, closing, contextmanager
from dataclasses import dataclass, field
import json
import logging
import math
import os
from pathlib import Path
import re
import secrets
import sqlite3
from typing import Annotated
from uuid import uuid4

from fastapi import FastAPI, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field, StringConstraints


BASE_DIR = Path(__file__).resolve().parent
DB_PATH = Path(os.environ.get("FIREGAME_DB_PATH", BASE_DIR / "game_data.db"))
SQLITE_INTEGER_MAX = 2**63 - 1
MAX_LEADERBOARD_ENTRIES = 20
ROOM_CODE_PATTERN = re.compile(r"[0-9]{4}")
VALID_MODES = ("1v1", "bo3")
RELAY_TYPES = ("input_cmd", "state_sync", "combat_event", "rematch_request")
HOST_ONLY_TYPES = ("state_sync", "combat_event")
LOGGER = logging.getLogger("uvicorn.error")
RecordText = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=32)]


@contextmanager
def database_connection():
    with closing(sqlite3.connect(DB_PATH)) as database, database:
        database.row_factory = sqlite3.Row
        yield database


@asynccontextmanager
async def lifespan(app: FastAPI):
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    with database_connection() as database:
        database.executescript("""
            CREATE TABLE IF NOT EXISTS leaderboard (
                nickname TEXT PRIMARY KEY,
                max_wins INTEGER NOT NULL,
                class_name TEXT NOT NULL,
                updated_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
            );
            CREATE TABLE IF NOT EXISTS match_logs (
                id INTEGER PRIMARY KEY,
                room_session_id TEXT NOT NULL,
                room_code TEXT NOT NULL,
                match_id INTEGER NOT NULL,
                mode TEXT NOT NULL,
                host_name TEXT NOT NULL,
                guest_name TEXT NOT NULL,
                winner INTEGER NOT NULL,
                duration REAL NOT NULL,
                created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
                UNIQUE (room_session_id, match_id)
            );
        """)
    yield


app = FastAPI(title="FireGame Server", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


class LeaderboardSubmission(BaseModel):
    nickname: RecordText
    max_wins: int = Field(strict=True, ge=0, le=SQLITE_INTEGER_MAX)
    class_name: RecordText


@app.get("/")
async def health():
    return {"status": "ok", "service": "FireGame Server", "online_rooms": len(rooms.active)}


@app.get("/api/leaderboard")
def get_leaderboard(limit: Annotated[int, Query(ge=1, le=100)] = MAX_LEADERBOARD_ENTRIES):
    with database_connection() as database:
        entries = database.execute("""
            SELECT nickname, max_wins, class_name, updated_at FROM leaderboard
            ORDER BY max_wins DESC, updated_at ASC, nickname ASC
            LIMIT ?
        """, (min(limit, MAX_LEADERBOARD_ENTRIES),)).fetchall()
    return {"entries": [dict(entry) for entry in entries]}


@app.post("/api/leaderboard")
def submit_leaderboard(entry: LeaderboardSubmission):
    with database_connection() as database:
        database.execute("""
            INSERT INTO leaderboard (nickname, max_wins, class_name) VALUES (?, ?, ?)
            ON CONFLICT (nickname) DO UPDATE SET
                max_wins = excluded.max_wins,
                class_name = excluded.class_name,
                updated_at = excluded.updated_at
            WHERE excluded.max_wins > leaderboard.max_wins
        """, (entry.nickname, entry.max_wins, entry.class_name))
        saved = database.execute("""
            SELECT nickname, max_wins, class_name, updated_at FROM leaderboard WHERE nickname = ?
        """, (entry.nickname,)).fetchone()
    return dict(saved)


class ProtocolError(ValueError):
    pass


@dataclass(eq=False)
class Client:
    websocket: WebSocket
    nickname: str = ""
    room: Room | None = None
    outbound: asyncio.Queue[str] = field(default_factory=lambda: asyncio.Queue(maxsize=128))
    sender: asyncio.Task | None = None
    overloaded: bool = False

    def send(self, kind: str, **fields):
        self.forward(json.dumps({"type": kind, **fields}, ensure_ascii=False, separators=(",", ":")))

    def forward(self, text: str):
        if self.overloaded:
            return
        try:
            self.outbound.put_nowait(text)
        except asyncio.QueueFull:
            self.overloaded = True
            if self.sender is not None:
                self.sender.cancel()

    async def send_messages(self):
        while True:
            await self.websocket.send_text(await self.outbound.get())


@dataclass(eq=False)
class Room:
    code: str
    mode: str
    host: Client
    guest: Client | None = None
    session_id: str = field(default_factory=lambda: uuid4().hex)


def store_result(room: Room, host_name: str, guest_name: str, match_id: int, winner: int, duration: float):
    with database_connection() as database:
        inserted = database.execute("""
            INSERT INTO match_logs (room_session_id, room_code, match_id, mode, host_name,
                                    guest_name, winner, duration)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (room_session_id, match_id) DO NOTHING
        """, (room.session_id, room.code, match_id, room.mode, host_name, guest_name, winner, duration))
        return inserted.rowcount == 1


def reject_json_constant(value: str):
    raise ValueError(value)


class Rooms:
    def __init__(self):
        self.active: dict[str, Room] = {}

    def generate_code(self):
        start = secrets.randbelow(9000)
        for offset in range(9000):
            code = str(1000 + (start + offset) % 9000)
            if code not in self.active:
                return code
        raise ProtocolError("房间数已达上限，请稍后重试。")

    def enter(self, client: Client, kind: str, payload: dict):
        if client.room is not None:
            raise ProtocolError("你已在房间中，请先退出当前房间。")
        nickname = payload.get("nickname")
        nickname = nickname.strip() if isinstance(nickname, str) else ""
        if not 1 <= len(nickname) <= 32:
            raise ProtocolError("请输入 1 到 32 个字符的昵称。")
        try:
            nickname.encode("utf-8")
        except UnicodeEncodeError as error:
            raise ProtocolError("昵称含有无效字符。") from error
        if kind == "create_room":
            mode = payload.get("mode")
            if mode not in VALID_MODES:
                raise ProtocolError("无效的对战模式。")
            room = Room(self.generate_code(), mode, client)
            self.active[room.code] = room
            client.nickname = nickname
            client.room = room
            client.send("room_created", room_code=room.code, mode=room.mode, player_index=0)
            return

        code = payload.get("room_code")
        if not isinstance(code, str) or ROOM_CODE_PATTERN.fullmatch(code) is None:
            raise ProtocolError("房间号必须是四位数字。")
        room = self.active.get(code)
        if room is None:
            raise ProtocolError("房间不存在。")
        if room.guest is not None:
            raise ProtocolError("房间已满。")
        room.guest = client
        client.nickname = nickname
        client.room = room
        ready = {"room_code": code, "mode": room.mode, "host_name": room.host.nickname,
                 "guest_name": client.nickname}
        room.host.send("room_ready", player_index=0, **ready)
        client.send("room_ready", player_index=1, **ready)

    def leave(self, client: Client):
        room = client.room
        if room is None:
            return
        del self.active[room.code]
        client.room = None
        peer = room.guest if client is room.host else room.host
        if peer is not None:
            peer.room = None
            peer.send("peer_disconnected", room_code=room.code, message="对手已离开房间。")

    async def relay(self, client: Client, kind: str, payload: dict, text: str):
        room = client.room
        if room is None or room.guest is None:
            raise ProtocolError("请先加入一个双方已就绪的房间。")
        is_host = client is room.host
        if kind in HOST_ONLY_TYPES and not is_host:
            raise ProtocolError("此消息只能由房主发送。")
        peer = room.guest if is_host else room.host
        if kind == "combat_event" and payload.get("event_name") == "match_result":
            match_id = payload.get("match_id")
            winner = payload.get("winner")
            duration = payload.get("duration")
            if (type(match_id) is not int or not 0 < match_id <= SQLITE_INTEGER_MAX
                    or type(winner) is not int or winner not in (0, 1, 2)
                    or type(duration) not in (int, float) or not 0 <= duration <= SQLITE_INTEGER_MAX
                    or not math.isfinite(duration)):
                raise ProtocolError("对战结果格式错误。")
            try:
                inserted = await asyncio.to_thread(store_result, room, room.host.nickname, room.guest.nickname,
                                                   match_id, winner, float(duration))
            except sqlite3.Error as error:
                LOGGER.exception("Failed to store FireGame match result")
                raise ProtocolError("无法保存对战结果，请稍后重试。") from error
            if not inserted or client.room is not room or peer.room is not room:
                return
        peer.forward(text)

    async def receive_messages(self, client: Client):
        while True:
            message = await client.websocket.receive()
            if message["type"] == "websocket.disconnect":
                return
            text = message.get("text")
            try:
                if text is None:
                    raise ProtocolError("请发送 JSON 文本消息。")
                try:
                    payload = json.loads(text, parse_constant=reject_json_constant)
                except (ValueError, RecursionError) as error:
                    raise ProtocolError("消息不是有效的 JSON。") from error
                if not isinstance(payload, dict) or not isinstance(payload.get("type"), str):
                    raise ProtocolError("消息格式错误，缺少有效的 type。")
                kind = payload["type"]
                if kind == "ping":
                    nonce = payload.get("nonce")
                    if type(nonce) is not int:
                        raise ProtocolError("ping 消息需要整数 nonce。")
                    client.send("pong", nonce=nonce)
                elif kind in ("create_room", "join_room"):
                    self.enter(client, kind, payload)
                elif kind == "leave_room":
                    self.leave(client)
                elif kind in RELAY_TYPES:
                    await self.relay(client, kind, payload, text)
                else:
                    raise ProtocolError("不支持的消息类型。")
            except ProtocolError as error:
                client.send("error", message=str(error))


rooms = Rooms()


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    client = Client(websocket)
    client.sender = asyncio.create_task(client.send_messages())
    reader = asyncio.create_task(rooms.receive_messages(client))
    tasks = (reader, client.sender)
    try:
        await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    finally:
        rooms.leave(client)
        for task in tasks:
            task.cancel()
        results = await asyncio.gather(*tasks, return_exceptions=True)
    for result in results:
        if isinstance(result, BaseException) and not isinstance(result, (asyncio.CancelledError, WebSocketDisconnect)):
            raise result
    if client.overloaded:
        try:
            await websocket.close(code=1013)
        except WebSocketDisconnect:
            pass


if __name__ == "__main__":
    import uvicorn

    port = int(os.environ.get("PORT", os.environ.get("FIREGAME_PORT", "8765")))
    uvicorn.run(app, host=os.environ.get("FIREGAME_HOST", "0.0.0.0"),
                port=port, ws_max_size=256 * 1024)
