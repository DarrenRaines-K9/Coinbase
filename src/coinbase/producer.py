import asyncio
import json
import os

import aio_pika
import websockets
from dotenv import load_dotenv
from loguru import logger

load_dotenv()

RABBITMQ_HOST = os.environ["RABBITMQ_HOST"]
RABBITMQ_PORT = int(os.environ["RABBITMQ_PORT"])
RABBITMQ_USER = os.environ["RABBITMQ_USER"]
RABBITMQ_PASSWORD = os.environ["RABBITMQ_PASSWORD"]
QUEUE_NAME = os.environ["QUEUE_NAME"]

WS_URL = "wss://advanced-trade-ws.coinbase.com"

log = logger.bind(component="producer")


async def run() -> None:
    while True:
        try:
            connection = await aio_pika.connect(
                host=RABBITMQ_HOST,
                port=RABBITMQ_PORT,
                login=RABBITMQ_USER,
                password=RABBITMQ_PASSWORD,
            )
            async with connection:
                channel = await connection.channel()
                await channel.declare_queue(QUEUE_NAME, durable=True)

                log.info("RabbitMQ connected")

                async with websockets.connect(WS_URL) as ws:
                    await ws.send(json.dumps({
                        "type": "subscribe",
                        "product_ids": ["XRP-USD"],
                        "channel": "market_trades",
                    }))
                    log.info("Subscribed to XRP-USD market_trades")

                    async for raw in ws:
                        msg = json.loads(raw)
                        if msg.get("channel") != "market_trades":
                            continue
                        await channel.default_exchange.publish(
                            aio_pika.Message(
                                body=raw.encode(),
                                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                            ),
                            routing_key=QUEUE_NAME,
                        )
                        log.debug("Message published")

        except Exception as exc:
            log.warning(f"Producer error — reconnecting in 5s: {exc}")
            await asyncio.sleep(5)
