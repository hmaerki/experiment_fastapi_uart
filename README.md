# experiment_fastapi_uart

This is a FastAPI app which

* http://127.0.0.1:8000/ui listing incoming messages. Updates via websocket.
* Gets messages from UART
* Gets messages from named pipe
* Polls every ms for the presence of a file. Send 'created' or 'removed' events.

Implementation

* Uses the starlet main loop - which is based on `epoll`/`select`/`poll`.
* No pollinig! 0% CPU if no load. Fastes possible response time on incoming data.

Demonstration

* Run FastAPI and send data via UART or named pipe.
* This then will update http://127.0.0.1:8000/ui.

## Run

Without installation:

```bash
uv run --with=git+https://github.com/hmaerki/experiment_fastapi_uart.git@main fastapidemo
```

Install dependencies and start the app:

```bash
mknod namedpipe p

uv venv --python 3.13.12
. .venv/bin/activate
uv pip install -e .
uvicorn app:app --reload
```

Optional inputs:

```bash
ENV_UART=/dev/ttyUSB0 uvicorn app:app --reload
ENV_PIPE=namedpipe uvicorn app:app --reload
ENV_UART=/dev/ttyUSB0 ENV_PIPE=namedpipe uvicorn app:app --reload
ENV_FILE_POLLER=trigger.flag uvicorn app:app --reload
```

If `ENV_UART` is empty, the app does not open a UART. If `ENV_PIPE` is empty, the app does not open a named pipe.

If `ENV_FILE_POLLER` is set, the app polls this path every 1 ms and emits `file_presence` events:

* `event: created` when the file appears
* `event: removed` when the file disappears

## Read events

Snapshot of buffered events:

```bash
curl http://127.0.0.1:8000/events
```

Live updates via websocket:

```text
ws://127.0.0.1:8000/ws/events
```

Note for Chrome: opening `ws://...` in the address bar does not work, and creating a websocket from an unrelated page can be blocked by local network access checks.

Use one of these instead:

```text
http://127.0.0.1:8000/ui
```

Or open DevTools on `http://127.0.0.1:8000/ui` and run:

```javascript
const ws = new WebSocket(`${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/ws/events`);
ws.onmessage = (e) => console.log(JSON.parse(e.data));
```

Browser UI:

```text
http://127.0.0.1:8000/ui
```

## UART virtual loopback

I do not have a UART null modem cable. This is how to use a virtual loopback.

```bash
socat -d -d pty,raw,echo=0 pty,raw,echo=0
```

