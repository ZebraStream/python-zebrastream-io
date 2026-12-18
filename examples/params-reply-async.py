#!/usr/bin/env python3
"""
ZebraStream Async Params/Reply Example

This script demonstrates the Connect handshake maps of the async staged API: the
writer sends wait ``params`` describing what it wants to send, the reader checks
them in a ``decide`` callable and accepts with a ``reply`` (or rejects), and the
writer prints the reader's reply before it streams stdin.

This example showcases:
- open_reader() with a decide callable returning Accept(reply=...) / Reject(...)
- The staged writer flow: Connector.wait() -> Offer.accept() -> Outcome -> AsyncWriter.open()
- Reading the peer's reply from Outcome.peer_reply
- Treating peer maps as untrusted text

The staged async API is imported from the public module zebrastream.io.aio and
may change between releases.

Usage:
    python params-reply-async.py read <stream_path> --access-token <token> [OPTIONS]
    python params-reply-async.py write <stream_path> --access-token <token> --table <name> [OPTIONS]

Example:
    python params-reply-async.py read "/my-stream" --access-token "abc123" --allow orders --allow customers > orders.csv
    cat orders.csv | python params-reply-async.py write "/my-stream" --access-token "abc123" --table orders
"""

import asyncio
import logging
import sys

import anyio
import typer

from zebrastream.io.aio import Accept, AsyncWriter, Connector, Offer, Reject, open_reader

app = typer.Typer()


def make_decide(allowed: set[str]):
    def decide(offer: Offer) -> Accept | Reject:
        # Peer params are raw, untrusted text: compare against known values only,
        # and use repr() (bounded) when logging them.
        table = offer.peer_params.get("table")
        if table not in allowed:
            logging.warning("Rejecting writer: table %.64r not allowed", table)
            return Reject("table not allowed", retry_after=60)
        logging.info("Accepting writer for table %s", table)
        return Accept(reply={"table": table, "format": "csv"})

    return decide


@app.command()
def read(
    stream_path: str = typer.Argument(..., help="ZebraStream stream path (e.g., '/my-stream')"),
    access_token: str = typer.Option(..., help="Access token for Authorization header"),
    allow: list[str] = typer.Option(["orders"], help="Table name a writer may send (repeatable)"),
    timeout: int = typer.Option(None, help="Connect timeout in seconds (default: None)"),
):
    """Accept only writers whose 'table' param is allowed, reply, and write the data to stdout."""
    asyncio.run(read_main(stream_path, access_token, set(allow), timeout))


async def read_main(stream_path, access_token, allowed, timeout):
    try:
        async with (
            open_reader(
                stream_path, access_token=access_token, connect_timeout=timeout, decide=make_decide(allowed)
            ) as reader,
            anyio.wrap_file(sys.stdout.buffer) as f,
        ):
            while data := await reader.read_variable_block(4096):
                await f.write(data)
    except Exception as e:
        logging.error(f"Broken stream: {e}")
        sys.exit(1)


@app.command()
def write(
    stream_path: str = typer.Argument(..., help="ZebraStream stream path (e.g., '/my-stream')"),
    access_token: str = typer.Option(..., help="Access token for Authorization header"),
    table: str = typer.Option(..., help="Table name sent to the reader as the 'table' param"),
    timeout: int = typer.Option(None, help="Connect timeout in seconds (default: None)"),
):
    """Send a 'table' param, print the reader's reply to stderr, then stream stdin."""
    asyncio.run(write_main(stream_path, access_token, table, timeout))


async def write_main(stream_path, access_token, table, timeout):
    try:
        conn = Connector(
            stream_path, "write", access_token=access_token, connect_timeout=timeout, params={"table": table}
        )
        async with await conn.wait() as offer:
            outcome = await offer.accept()
        # The reply is untrusted peer text as well; repr() keeps it inert.
        print(f"Reader replied: {outcome.peer_reply!r}", file=sys.stderr)
        if outcome.transfer is None:
            print("Reader declined the transfer", file=sys.stderr)
            return
        async with (
            AsyncWriter.open(outcome, content_type="text/csv") as writer,
            anyio.wrap_file(sys.stdin.buffer) as astdin,
        ):
            while data := await astdin.read(4096):
                await writer.write(data)
    except Exception as e:
        logging.error(f"Broken stream: {e}")
        sys.exit(1)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, stream=sys.stderr)
    app()
