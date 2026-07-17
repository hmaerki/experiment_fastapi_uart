import asyncio
import dataclasses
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
POLL_INTERVAL_S = 0.001
BASE_DIR = Path(__file__).resolve().parent
UI_FILE = BASE_DIR / "static" / "index.html"


@dataclasses.dataclass(slots=True, frozen=True)
class Event:
    source: str
    text: str
    path: str

    @property
    def to_dict(self) -> dict[str, str]:
        return {
            "source":self. source,
            "text": self.text,
            "path": self.path,
        }


class EventObserver:
    def __init__(self) -> None:
        self.events: deque[Event] = deque(maxlen=MAX_EVENTS)
        self.resources: list[dict[str, Any]] = []
        self.clients: set[WebSocket] = set()

    def add_event(self, event: Event) -> None:
        self.events.append(event)

        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return

        loop.create_task(self.broadcast_event(event))

    async def broadcast_event(self, event: Event) -> None:
        stale_clients: list[WebSocket] = []
        for client in list(self.clients):
            try:
                await client.send_json(event.to_dict)
            except (WebSocketDisconnect, RuntimeError):
                stale_clients.append(client)

        for client in stale_clients:
            self.clients.discard(client)


state = EventObserver()


def _register_uart(loop: asyncio.AbstractEventLoop, path: str) -> None:
    if not path:
        return

    uart_path = Path(path)
    device = serial.Serial(str(uart_path), baudrate=115200, timeout=0)

    def uart_ready() -> None:
        data = os.read(device.fileno(), 4096)
        if data:
            text = data.decode("utf-8", errors="replace")
            print(f"uart_ready('{path}'): {text}")
            state.add_event(Event(source="uart", text=text, path=path))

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
            text = data.decode("utf-8", errors="replace")
            print(f"pipe_ready('{path}'): {text}")
            state.add_event(Event(source="pipe", text=text, path=path))

    loop.add_reader(fd, pipe_ready)
    state.resources.append(
        {
            "name": "pipe",
            "path": str(pipe_path),
            "fd": fd,
            "close": lambda: os.close(fd),
        }
    )


async def _poll_file_presence(path: Path, stop_event: asyncio.Event) -> None:
    was_present = path.exists()

    while not stop_event.is_set():
        is_present = path.exists()

        if is_present != was_present:
            event_name = "created" if is_present else "removed"
            print(f"file_presence('{path.name}'): {event_name}")
            state.add_event(
                Event(source="file_presence", text=event_name, path=path.name)
            )
            was_present = is_present

        await asyncio.sleep(POLL_INTERVAL_S)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    loop = asyncio.get_running_loop()
    poll_stop_event = asyncio.Event()
    poll_task: asyncio.Task[Any] | None = None

    try:
        _register_uart(loop, os.getenv("ENV_UART", "").strip())
        _register_named_pipe(loop, os.getenv("ENU_PIPE", "").strip())
        poll_file = os.getenv("ENV_FILE", "").strip()
        if poll_file:
            poll_path = Path(poll_file)
            state.resources.append(
                {
                    "name": "file_poll",
                    "path": str(poll_path),
                    "fd": None,
                    "close": lambda: None,
                }
            )
            poll_task = asyncio.create_task(
                _poll_file_presence(poll_path, poll_stop_event)
            )
        yield
    finally:
        poll_stop_event.set()
        if poll_task is not None:
            await poll_task

        for resource in reversed(state.resources):
            fd = resource.get("fd")
            if fd is not None:
                loop.remove_reader(fd)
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
