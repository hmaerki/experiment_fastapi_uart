Yes. This fits well with the way **Starlette** (and therefore **FastAPI**) runs on top of an **asyncio** event loop.

If your UART is exposed as a file descriptor (e.g. `/dev/ttyUSB0`, `/dev/ttyS0` on Linux), you can register it with the event loop using `loop.add_reader()`. Whenever the descriptor becomes readable, your callback is invoked without blocking the rest of the application.

### Option 1: `loop.add_reader()` (recommended on Unix)

```python
import asyncio
import os
import serial

from fastapi import FastAPI

app = FastAPI()

ser = serial.Serial("/dev/ttyUSB0", baudrate=115200, timeout=0)

@app.on_event("startup")
async def startup():
    loop = asyncio.get_running_loop()

    def uart_ready():
        data = os.read(ser.fileno(), 4096)
        if data:
            handle_uart_data(data)

    loop.add_reader(ser.fileno(), uart_ready)


@app.on_event("shutdown")
async def shutdown():
    loop = asyncio.get_running_loop()
    loop.remove_reader(ser.fileno())
    ser.close()


def handle_uart_data(data: bytes):
    print("Received:", data)
    # Process data here
```

The callback executes in the event loop thread, so it should be fast. If parsing is expensive, hand the work off:

```python
async def process_packet(data):
    ...

def uart_ready():
    data = os.read(ser.fileno(), 4096)
    asyncio.create_task(process_packet(data))
```

---

### Option 2: An async task reading from the UART

If you're using `pyserial-asyncio`, you can simply run an async reader:

```python
@app.on_event("startup")
async def startup():
    asyncio.create_task(uart_reader())


async def uart_reader():
    while True:
        data = await reader.read(1024)
        ...
```

This is often cleaner if the UART library already provides asyncio support.

---

### Option 3: Publish events to the rest of FastAPI

Rather than "calling back into FastAPI", it's common to decouple UART events from HTTP endpoints.

For example:

```python
queue = asyncio.Queue()

async def process_uart():
    while True:
        packet = await queue.get()
        ...
```

The UART callback simply does:

```python
queue.put_nowait(data)
```

Then:

* HTTP endpoints can inspect shared state.
* WebSocket endpoints can broadcast received UART data.
* Background tasks can consume the queue.

---

### Things to watch out for

* `loop.add_reader()` is **Unix-only**. It isn't available with the default asyncio event loop on Windows.
* The callback should never block. If processing takes significant time, create a task or use an executor.
* If you're running multiple Uvicorn workers (`--workers > 1`), each worker is a separate process. Only one process should own the UART unless you've explicitly designed for shared access.

### Is this "Starlette polling"?

Not exactly. `add_reader()` doesn't poll in a loop. On Linux, the asyncio event loop uses OS facilities such as `epoll`/`select`/`poll` to be notified when the file descriptor becomes readable. This is event-driven and efficient.

So yes, Starlette's event loop can monitor a UART file descriptor and invoke your callback as soon as data arrives, making it a good fit for integrating UART input into a FastAPI application on Unix-like systems.
