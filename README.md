# experiment_fastapi_uart

![](images/observer.drawio.svg)

This is a FastAPI app which

  * Event sources

    * Gets messages from UART
    * Gets messages from named pipe
    * Polls every ms for the presence of a file. Send 'created' or 'removed' events.

  * Event sinks

    * http://127.0.0.1:8000: Events are sent via websocket to update the webpage.
    * Stdout: Events are sent to stdout too

Implementation

 * Uses the starlet main loop - which is based on `epoll`/`select`/`poll`.
 * No pollinig! 0% CPU if no load. Fastes possible response time on incoming data.

Demonstration

  * app.py:

    * Run FastAPI and receive events from UART, namedpipe and the filepoller.
    * This then will update http://127.0.0.1:8000.

  * eventloop_async.py

    * The same but without FastAPI

  * eventloop_sync_trivial.py

    * Demonstrates a main loop using of the select() system call.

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

Optional environment variables:

```bash
ENV_UART=/dev/ttyUSB0
ENV_PIPE=namedpipe
ENV_FILE_POLLER=pollfile
```

If `ENV_UART` is empty, the app does not open a UART. If `ENV_PIPE` is empty, the app does not open a named pipe.

If `ENV_FILE_POLLER` is set, the app polls this path every 1 ms and emits `file_presence` events:

* `event: created` when the file appears
* `event: removed` when the file disappears

## Read events

Browser UI:

```text
http://127.0.0.1:8000
```

Command line websocket

```bash
docker run --network host --rm -ti ghcr.io/vi/websocat:nightly ws://127.0.0.1:8000/ws/events
```

## UART virtual loopback

I do not have a UART null modem cable. This is how to use a virtual loopback.

```bash
socat -d -d pty,raw,echo=0 pty,raw,echo=0
```

