"""
This file shows the Unix-way of implementing a very performant event loop.

Only one thread handles all events using the select() or epoll() unix system call.

This loop will be used by many frameworks as:

* python asyncio and therefore fastapi
* NGINX on Linux
"""

from __future__ import annotations

import os
import pathlib
import select
import stat
import sys


def main() -> None:
    def get_fd_namedpipe() -> int:
        pipe_name = os.getenv("ENV_PIPE")
        if not pipe_name:
            raise RuntimeError("ENV_PIPE is not set")

        namedpipe = pathlib.Path(pipe_name)
        if not namedpipe.exists():
            os.mkfifo(namedpipe)

        mode = namedpipe.stat().st_mode
        if not stat.S_ISFIFO(mode):
            raise RuntimeError(f"{namedpipe} exists but is not a named pipe")

        pipe_fd = os.open(namedpipe, os.O_RDWR | os.O_NONBLOCK)
        return pipe_fd

    def get_fd_stdin() -> int:
        return sys.stdin.fileno()

    fd_namedpipe = get_fd_namedpipe()
    fd_stdin = get_fd_stdin()
    print(f"fd_namedpipe: {fd_namedpipe}")
    print(f"fd_stdin: {fd_stdin}")

    try:
        while True:
            readable, _, _ = select.select([fd_namedpipe, fd_stdin], [], [])
            for fd_ready in readable:
                if fd_ready == fd_namedpipe:
                    data = os.read(fd_namedpipe, 4096)
                    if data:
                        text = data.decode("utf-8", errors="replace").strip()
                        print(f"namedpipe: {text}")
                    continue
                if fd_ready == fd_stdin:
                    data = os.read(fd_namedpipe, 4096)
                    if data:
                        text = data.decode("utf-8", errors="replace").strip()
                        print(f"stdin: {text}")
                    continue
    finally:
        os.close(fd_namedpipe)


if __name__ == "__main__":
    main()
