"""wire.py CUT AT=TO...: a wire from each address AT to the address TO, as a router makes it (tests/wires.rs).

While the file CUT names both ends of a connection, by the address that its first words give for the one that dials and
by AT, it takes what comes on that connection and passes nothing on, without a word to either side. It has forgotten
that connection then, and passes nothing on it any more. Each other connection goes on."""

import asyncio
import sys


def is_cut(ends):
    try:
        with open(sys.argv[1]) as cut:
            return set(cut.read().split()) == ends
    except FileNotFoundError:
        return False


async def passes(comes, goes, ends, forgotten):
    while part := await comes.read(1 << 16):
        if is_cut(ends):
            forgotten.add(True)
        if not forgotten:
            goes.write(part)
            await goes.drain()
    if not forgotten:
        goes.close()


async def carries(at, to, near, near_goes):
    try:
        far, far_goes = await asyncio.open_connection(*to.rsplit(":", 1))
        head = await near.readexactly(12)
        hello = await near.readexactly(int.from_bytes(head[:4], "big"))
        ends, forgotten = {at, hello.decode().split()[-1]}, set()
        if is_cut(ends):
            forgotten.add(True)
        else:
            far_goes.write(head + hello)
        there = passes(near, far_goes, ends, forgotten)
        await asyncio.gather(there, passes(far, near_goes, ends, forgotten))
    except (OSError, EOFError):
        near_goes.close()


async def main():
    for wire in sys.argv[2:]:
        at, to = wire.split("=")
        dialled = lambda comes, goes, at=at, to=to: carries(at, to, comes, goes)
        await asyncio.start_server(dialled, *at.rsplit(":", 1))
    print("there", flush=True)
    await asyncio.Event().wait()


asyncio.run(main())
