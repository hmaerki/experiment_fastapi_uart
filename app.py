import asyncio
import os
import stat
from collections import deque
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import serial
import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse


MAX_EVENTS = 100
BASE_DIR = Path(__file__).resolve().parent
UI_FILE = BASE_DIR / "static" / "index.html"


class ReaderRegistry:
    def __init__(self) -> None:
        self.events: deque[dict[str, Any]] = deque(maxlen=MAX_EVENTS)
        self.resources: list[dict[str, Any]] = []
        self.clients: set[WebSocket] = set()

    def add_event(self, source: str, data: bytes) -> None:
        event = {
            "source": source,
            "size": len(data),
            "text": data.decode("utf-8", errors="replace"),
            "hex": data.hex(),
        }
        self.events.append(event)

        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return

        loop.create_task(self.broadcast_event(event))

    async def broadcast_event(self, event: dict[str, Any]) -> None:
        stale_clients: list[WebSocket] = []
        for client in list(self.clients):
            try:
                await client.send_json(event)
            except (WebSocketDisconnect, RuntimeError):
                stale_clients.append(client)

        for client in stale_clients:
            self.clients.discard(client)


state = ReaderRegistry()


def _register_uart(loop: asyncio.AbstractEventLoop, path: str) -> None:
    if not path:
        return

    uart_path = Path(path)
    device = serial.Serial(str(uart_path), baudrate=115200, timeout=0)

    def uart_ready() -> None:
        data = os.read(device.fileno(), 4096)
        if data:
            print(f"uart_ready('{path}'): {data!r}")
            state.add_event("uart", data)

    loop.add_reader(device.fileno(), uart_ready)
    state.resources.append(
        {
            "name": "uart",
            "path": str(uart_path),
            "fd": device.fileno(),
            "close": device.close,
        }
    )


def _register_named_pipe(loop: asyncio.AbstractEventLoop, path: str) -> None:
    if not path:
        return

    pipe_path = Path(path)

    if pipe_path.exists():
        mode = pipe_path.stat().st_mode
        if not stat.S_ISFIFO(mode):
            raise RuntimeError(f"{pipe_path} exists but is not a named pipe")
    else:
        os.mkfifo(pipe_path)

    fd = os.open(pipe_path, os.O_RDWR | os.O_NONBLOCK)

    def pipe_ready() -> None:
        try:
            data = os.read(fd, 4096)
        except BlockingIOError:
            return
        if data:
            print(f"pipe_ready('{path}'): {data!r}")
            state.add_event("pipe", data)

    loop.add_reader(fd, pipe_ready)
    state.resources.append(
        {
            "name": "pipe",
            "path": str(pipe_path),
            "fd": fd,
            "close": lambda: os.close(fd),
        }
    )


@asynccontextmanager
async def lifespan(_app: FastAPI):
    loop = asyncio.get_running_loop()

    try:
        _register_uart(loop, os.getenv("ENV_UART", "").strip())
        _register_named_pipe(loop, os.getenv("ENU_PIPE", "").strip())
        yield
    finally:
        for resource in reversed(state.resources):
            loop.remove_reader(resource["fd"])
            resource["close"]()
        state.resources.clear()
        state.clients.clear()


app = FastAPI(lifespan=lifespan)


@app.get("/")
async def read_root() -> dict:
    return {
        "status": "ok",
        "open_resources": [
            {"name": resource["name"], "path": resource["path"]}
            for resource in state.resources
        ],
        "event_count": len(state.events),
    }


@app.get("/events")
async def read_events() -> list[dict]:
    return list(state.events)


@app.get("/ui")
async def read_ui() -> FileResponse:
    return FileResponse(UI_FILE)


@app.websocket("/ws/events")
async def ws_events(websocket: WebSocket) -> None:
    await websocket.accept()
    state.clients.add(websocket)

    try:
        for event in state.events:
            await websocket.send_json(event)

        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        state.clients.discard(websocket)


def main() -> None:
    uvicorn.run("app:app")