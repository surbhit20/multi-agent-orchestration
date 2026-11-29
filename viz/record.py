"""Save a finished game from Kafka as a recording the 3D view can replay.

    python -m viz.record --game <game_id> > viz/static/assets/recording.json
"""
import argparse
import asyncio
import json

from aiokafka import AIOKafkaConsumer, TopicPartition

from distributed.channel import bootstrap_servers
from distributed.protocol import JOIN, topic_for


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--game", required=True)
    args = parser.parse_args()

    tp = TopicPartition(topic_for(args.game), 0)
    consumer = AIOKafkaConsumer(bootstrap_servers=bootstrap_servers(), enable_auto_commit=False)
    await consumer.start()
    try:
        consumer.assign([tp])
        await consumer.seek_to_beginning(tp)
        end = (await consumer.end_offsets([tp]))[tp]
        events = []
        while await consumer.position(tp) < end:
            for records in (await consumer.getmany(tp, timeout_ms=2000)).values():
                events.extend(json.loads(r.value) for r in records)
    finally:
        await consumer.stop()

    players = len({e["sender"] for e in events if e["kind"] == JOIN})
    print(json.dumps({"meta": {"players": players, "game_id": args.game}, "events": events}, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    asyncio.run(main())
