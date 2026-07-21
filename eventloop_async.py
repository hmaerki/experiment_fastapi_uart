import asyncio
import os


async def open_pipe_from_env() -> None:
    pipe_path = os.getenv("ENV_PIPE")
    if not pipe_path:
        raise RuntimeError("ENV_PIPE is not set")

    # Open read/write so FIFO paths do not block while waiting for a peer.
    fd = await asyncio.to_thread(os.open, pipe_path, os.O_RDWR | os.O_NONBLOCK)
    try:
        print(f"Opened: {pipe_path} (fd={fd})")
        while True:
            await asyncio.sleep(3600)
    finally:
        os.close(fd)


async def main() -> None:
    task = asyncio.create_task(open_pipe_from_env())
    await task


if __name__ == "__main__":
    asyncio.run(main())
