import asyncio
import pathlib
from contextlib import asynccontextmanager

import uvicorn
from fastapi import FastAPI, WebSocket
from fastapi.responses import FileResponse

import eventloop_async

DIRECTORY_OF_THIS_FILE = pathlib.Path(__file__).resolve().parent

observer = eventloop_async.EventObserver()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    loop = asyncio.get_running_loop()

    try:
        eventloop_async.initialize_datasources(loop=loop, observer=observer)
        await eventloop_async.console_logger(observer=observer)
        yield
    finally:
        await observer.cleanup(loop=loop)


app = FastAPI(lifespan=lifespan)


@app.get("/")
async def read_root() -> FileResponse:
    return FileResponse(DIRECTORY_OF_THIS_FILE / "static" / "index.html")


@app.websocket("/ws/events")
async def ws_events(websocket: WebSocket) -> None:
    await websocket.accept()
    assert websocket.client is not None

    with observer.sink(
        f"websocket-{websocket.client.host}-{websocket.client.port}"
    ) as sink:
        while True:
            event = await sink.get()
            await websocket.send_json(event.to_dict)


def main() -> None:
    uvicorn.run("app:app")


if __name__ == "__main__":
    main()
