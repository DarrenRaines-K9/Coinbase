import asyncio
import json
import os

import aio_pika
import psycopg2
import psycopg2.extras
from dotenv import load_dotenv
from loguru import logger

load_dotenv()

RABBITMQ_HOST = os.environ["RABBITMQ_HOST"]
RABBITMQ_PORT = int(os.environ["RABBITMQ_PORT"])
RABBITMQ_USER = os.environ["RABBITMQ_USER"]
RABBITMQ_PASSWORD = os.environ["RABBITMQ_PASSWORD"]
QUEUE_NAME = os.environ["QUEUE_NAME"]

POSTGRES_HOST = os.environ["POSTGRES_HOST"]
POSTGRES_PORT = int(os.environ["POSTGRES_PORT"])
POSTGRES_DB = os.environ["POSTGRES_DB"]
POSTGRES_USER = os.environ["POSTGRES_USER"]
POSTGRES_PASSWORD = os.environ["POSTGRES_PASSWORD"]

log = logger.bind(component="consumer")


async def run() -> None:
    while True:
        try:
            pg = psycopg2.connect(
                host=POSTGRES_HOST, port=POSTGRES_PORT,
                dbname=POSTGRES_DB, user=POSTGRES_USER, password=POSTGRES_PASSWORD,
            )
            log.info("Postgres connected")

            connection = await aio_pika.connect(
                host=RABBITMQ_HOST, port=RABBITMQ_PORT,
                login=RABBITMQ_USER, password=RABBITMQ_PASSWORD,
            )
            async with connection:
                channel = await connection.channel()
                await channel.set_qos(prefetch_count=100)
                queue = await channel.declare_queue(QUEUE_NAME, durable=True)
                log.info("RabbitMQ connected — consuming")

                async with queue.iterator() as messages:
                    async for message in messages:
                        try:
                            payload = json.loads(message.body)
                            rows = [
                                (json.dumps(trade),)
                                for event in payload.get("events", [])
                                for trade in event.get("trades", [])
                            ]
                            if rows:
                                with pg.cursor() as cur:
                                    psycopg2.extras.execute_values(
                                        cur,
                                        "INSERT INTO bronze.raw_trades (raw_payload) VALUES %s",
                                        rows,
                                        template="(%s::jsonb)",
                                    )
                                pg.commit()
                                log.debug(f"Inserted {len(rows)} trade(s)")
                            await message.ack()
                        except Exception as exc:
                            pg.rollback()
                            await message.nack(requeue=True)
                            log.warning(f"Message failed — nacked: {exc}")

        except Exception as exc:
            log.warning(f"Consumer error — reconnecting in 5s: {exc}")
            await asyncio.sleep(5)
