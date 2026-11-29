"""Serve the 3D spectator view and stream a live game's Kafka events to the browser.

    python -m viz.serve --players 6

Open http://localhost:8000 and press Play. The server starts a distributed game
(a referee + one process per player, see distributed/launch.py) and relays every
event on that game's Kafka topic to the page with Server-Sent Events.
"""
import argparse
import asyncio
import json
import os
import sys
import uuid
from pathlib import Path

import dotenv
from aiohttp import web
from aiokafka import AIOKafkaConsumer, TopicPartition

from bus.kafka import ensure_topic
from distributed.channel import bootstrap_servers
from distributed.protocol import GAME_OVER, topic_for

STATIC = Path(__file__).parent / "static"


def _running(app: web.Application) -> bool:
    proc = app["proc"]
    return proc is not None and proc.returncode is None


async def index(request: web.Request) -> web.FileResponse:
    return web.FileResponse(STATIC / "index.html")


async def status(request: web.Request) -> web.Response:
    app = request.app
    return web.json_response({
        "live": True,
        "running": _running(app),
        "game": app["game"] if _running(app) else None,
        "players": app["players"],
    })


async def play(request: web.Request) -> web.Response:
    """Start a game, or return the one already running."""
    app = request.app
    if _running(app):
        return web.json_response({"game": app["game"], "players": app["players"]})

    if not os.getenv("OPENAI_API_KEY"):
        return web.json_response(
            {"error": "No OpenAI API key found. Add OPENAI_API_KEY to the .env file and restart the server."},
            status=400,
        )
    game = str(uuid.uuid4())
    try:
        await asyncio.wait_for(ensure_topic(bootstrap_servers(), topic_for(game), partitions=1), timeout=15)
    except Exception:
        return web.json_response(
            {"error": f"Can't reach Kafka at {bootstrap_servers()}. Start it with: docker compose up -d"},
            status=503,
        )

    app["game"] = game
    app["proc"] = await asyncio.create_subprocess_exec(
        sys.executable, "-m", "distributed.launch",
        "--game", game, "--players", str(app["players"]), "--round-minutes", str(app["round_minutes"]),
    )
    return web.json_response({"game": game, "players": app["players"]})


async def events(request: web.Request) -> web.StreamResponse:
    """Stream a game's events from the start of its topic, as Server-Sent Events."""
    game = request.query.get("game", "")
    try:
        uuid.UUID(game)
    except ValueError:
        raise web.HTTPBadRequest(text="game must be a game id")

    resp = web.StreamResponse(headers={
        "Content-Type": "text/event-stream",
        "Cache-Control": "no-cache",
        "X-Accel-Buffering": "no",
    })
    await resp.prepare(request)

    tp = TopicPartition(topic_for(game), 0)
    consumer = AIOKafkaConsumer(bootstrap_servers=bootstrap_servers(), enable_auto_commit=False)
    await consumer.start()
    try:
        consumer.assign([tp])
        await consumer.seek_to_beginning(tp)
        while True:
            batch = await consumer.getmany(timeout_ms=15000)
            if not batch:
                await resp.write(b": keep-alive\n\n")
                continue
            for records in batch.values():
                for record in records:
                    await resp.write(b"data: " + record.value + b"\n\n")
                    if json.loads(record.value).get("kind") == GAME_OVER:
                        return resp
    except (ConnectionResetError, asyncio.CancelledError):
        pass
    finally:
        await consumer.stop()
    return resp


async def _stop_game(app: web.Application) -> None:
    if _running(app):
        app["proc"].terminate()
        await app["proc"].wait()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--players", type=int, default=6)
    parser.add_argument("--round-minutes", type=float, default=1.5)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()

    dotenv.load_dotenv(override=True)
    app = web.Application()
    app.update(proc=None, game=None, players=args.players, round_minutes=args.round_minutes)
    app.router.add_get("/", index)
    app.router.add_get("/api/status", status)
    app.router.add_post("/api/play", play)
    app.router.add_get("/api/events", events)
    app.router.add_static("/assets", STATIC / "assets")
    app.on_shutdown.append(_stop_game)

    print(f"Open http://{args.host}:{args.port} and press Play", flush=True)
    web.run_app(app, host=args.host, port=args.port, print=None)


if __name__ == "__main__":
    main()
