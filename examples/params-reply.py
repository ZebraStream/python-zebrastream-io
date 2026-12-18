#!/usr/bin/env python3
"""
ZebraStream Synchronous Params/Reply Example

This script demonstrates the Connect handshake maps of the synchronous
file-like API: the writer sends wait ``params`` describing what it wants to
send, the reader checks them in a ``decide`` callable and accepts with a
``reply`` (or rejects), and the writer prints the reader's reply before it
streams stdin.

This example showcases:
- zsfile.open(..., decide=...) with Accept(reply=...) / Reject(...)
- zsfile.open(..., params=...) and reading peer_params / peer_reply snapshots
- Running decide synchronously on the calling thread
- Treating peer maps as untrusted text

Usage:
    python params-reply.py read <stream_path> --access-token <token> [OPTIONS]
    python params-reply.py write <stream_path> --access-token <token> --table <name> [OPTIONS]

Example:
    python params-reply.py read "/my-stream" --access-token "abc123" --allow orders --allow customers > orders.csv
    cat orders.csv | python params-reply.py write "/my-stream" --access-token "abc123" --table orders
"""

import logging
import sys

import typer

import zebrastream.io.file as zsfile
from zebrastream.io.file import Accept, Reject

app = typer.Typer()


def make_decide(allowed: set[str]):
    def decide(offer) -> Accept | Reject:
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
    try:
        with zsfile.open(
            mode="rb",
            stream_path=stream_path,
            access_token=access_token,
            connect_timeout=timeout,
            decide=make_decide(set(allow)),
        ) as reader:
            # The writer's params are a snapshot of untrusted peer text.
            logging.info("Writer params: %r", reader.peer_params)
            while data := reader.read(4096):
                sys.stdout.buffer.write(data)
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
    try:
        with zsfile.open(
            mode="wb",
            stream_path=stream_path,
            access_token=access_token,
            connect_timeout=timeout,
            params={"table": table},
            content_type="text/csv",
        ) as writer:
            # The reply is untrusted peer text as well; repr() keeps it inert.
            print(f"Reader replied: {writer.peer_reply!r}", file=sys.stderr)
            while data := sys.stdin.buffer.read(4096):
                writer.write(data)
    except Exception as e:
        logging.error(f"Broken stream: {e}")
        sys.exit(1)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, stream=sys.stderr)
    app()
