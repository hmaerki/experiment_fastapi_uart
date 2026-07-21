from __future__ import annotations

import abc
import asyncio
import contextlib
import dataclasses
import os
import pathlib
import stat
import tracemalloc
import typing

import serial

MAX_EVENTS = 100
POLL_INTERVAL_S = 0.001


@dataclasses.dataclass(slots=True, frozen=True)
class Event:
    source: DataSourceBase
    text: str

    @property
    def to_dict(self) -> dict[str, str]:
        return {
            "name": self.source.name_full,
            "text": self.text,
        }


class Sink(asyncio.Queue[Event]):
    def __init__(self, name: str) -> None:
        super().__init__(maxsize=MAX_EVENTS)
        self.name = name


class EventObserver:
    """
    Observer Design Pattern. See: https://www.geeksforgeeks.org/python/observer-method-python-design-patterns/
    """

    def __init__(self) -> None:
        self.sinks: list[Sink] = []
        """
        Observer Pattern: These are the observers
        """

        self.sources: list[DataSourceBase] = []
        """
        Observer Pattern: These are the observables
        """

    @contextlib.contextmanager
    def sink(self, name: str) -> typing.Generator[Sink, None, None]:
        sink = self.attach_sink(name=name)
        try:
            yield sink
        finally:
            self.detach_sink(sink)

    def attach_sink(self, name: str) -> Sink:
        print(f"attach_sink(): {name}")
        sink: Sink = Sink(name=name)
        self.sinks.append(sink)
        return sink

    def detach_sink(self, sink: Sink) -> None:
        # pyright: ignore[reportAttributeAccessIssue]
        print(f"detach_sink(): {sink.name}")  # type: ignore[attr-defined]
        sink.shutdown()
        self.sinks.remove(sink)

    def attach_source(self, source: DataSourceBase) -> None:
        print(f"attach_source(): {source.name_full}")
        self.sources.append(source)

    def detach_source(self, source: DataSourceBase) -> None:
        print(f"detach_source(): {source.name_full}")
        self.sources.remove(source)

    def send_event(self, event: Event) -> None:
        """
        Send 'event' to all sinks.
        Sending is delayed as we use asyncio.Queue.
        """
        for sink in self.sinks:
            sink.put_nowait(event)

    async def cleanup(self, loop: asyncio.AbstractEventLoop) -> None:
        """
        Cleanup all sources and sinks
        """
        for source in reversed(self.sources):
            await source.cleanup()
            self.detach_source(source=source)
        self.sources.clear()


class DataSourceBase(abc.ABC):
    def __init__(self, name: str, observer: EventObserver):
        assert isinstance(name, str)
        assert isinstance(observer, EventObserver)

        self.name = name
        self.observer = observer
        self.observer.attach_source(self)

    @property
    def name_full(self) -> str:
        return f"{self.__class__.__name__}('{self.name}')"

    @abc.abstractmethod
    async def cleanup(self) -> None: ...


class DataSourceUart(DataSourceBase):
    def __init__(self, uart: str, observer: EventObserver) -> None:
        assert isinstance(uart, str)

        super().__init__(name=uart, observer=observer)

        self.device = serial.Serial(uart, baudrate=115200, timeout=0)

        def callback_read() -> None:
            data = os.read(self.device.fileno(), 4096)
            text = data.decode("utf-8", errors="replace").strip()
            observer.send_event(Event(source=self, text=text))

        loop = asyncio.get_running_loop()
        loop.add_reader(self.device.fileno(), callback_read)

    async def cleanup(self) -> None:
        loop = asyncio.get_running_loop()
        loop.remove_reader(self.device.fileno())
        self.device.close()


class DataSourceNamedPipe(DataSourceBase):
    def __init__(self, namedpipe: pathlib.Path, observer: EventObserver) -> None:
        assert isinstance(namedpipe, pathlib.Path)

        super().__init__(name=namedpipe.name, observer=observer)

        if not namedpipe.exists():
            os.mkfifo(namedpipe)

        mode = namedpipe.stat().st_mode
        if not stat.S_ISFIFO(mode):
            raise RuntimeError(f"{namedpipe} exists but is not a named pipe")

        self.fd = os.open(namedpipe, os.O_RDWR | os.O_NONBLOCK)

        def callback_read() -> None:
            data = os.read(self.fd, 4096)
            text = data.decode("utf-8", errors="replace").strip()
            observer.send_event(Event(source=self, text=text))

        loop = asyncio.get_running_loop()
        loop.add_reader(self.fd, callback_read)

    async def cleanup(self) -> None:
        loop = asyncio.get_running_loop()
        loop.remove_reader(self.fd)
        os.close(self.fd)


class DataSourceFilePoller(DataSourceBase):
    def __init__(self, filename: pathlib.Path, observer: EventObserver) -> None:
        assert isinstance(filename, pathlib.Path)

        super().__init__(name=filename.name, observer=observer)

        self.filename = filename
        self.terminate = False

        async def task_poll() -> None:
            was_present = self.filename.exists()

            while True:
                if self.terminate:
                    return
                is_present = self.filename.exists()
                if is_present != was_present:
                    event_name = "created" if is_present else "removed"
                    observer.send_event(Event(source=self, text=event_name))
                    was_present = is_present

                await asyncio.sleep(POLL_INTERVAL_S)

        self.poll_task = asyncio.create_task(task_poll())

    async def cleanup(self) -> None:
        self.terminate = True
        await asyncio.wait_for(self.poll_task, timeout=0.5)


async def console_logger_loop(observer: EventObserver) -> None:
    """
    Creates as sink printing to stdout forever.
    """
    with observer.sink("console") as sink:
        while True:
            event = await sink.get()
            print(f"{event.source.name_full}: {event.text}")


async def console_logger(observer: EventObserver) -> None:
    """
    Start a task: Creates as sink printing to stdout forever.
    """

    async def task_poll() -> None:
        await console_logger_loop(observer=observer)

    _task = asyncio.create_task(task_poll())


def initialize_datasources(
    loop: asyncio.AbstractEventLoop,
    observer: EventObserver,
) -> None:
    assert isinstance(loop, asyncio.AbstractEventLoop)
    assert isinstance(observer, EventObserver)

    filename = os.getenv("ENV_PIPE", None)
    if filename:
        DataSourceNamedPipe(namedpipe=pathlib.Path(filename), observer=observer)
    uart = os.getenv("ENV_UART", None)
    if uart:
        DataSourceUart(uart=uart, observer=observer)
    filename = os.getenv("ENV_FILE_POLLER", None)
    if filename:
        DataSourceFilePoller(filename=pathlib.Path(filename), observer=observer)


async def main() -> None:
    observer = EventObserver()

    loop = asyncio.get_running_loop()
    try:
        initialize_datasources(loop=loop, observer=observer)

        if False:
            await console_logger_loop(observer=observer)
        else:
            await console_logger(observer=observer)
            await asyncio.sleep(delay=10)
    finally:
        await observer.cleanup(loop=loop)


if __name__ == "__main__":
    tracemalloc.start()
    asyncio.run(main())
