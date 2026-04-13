import asyncio

from coinbase import consumer, producer


async def main() -> None:
    await asyncio.gather(
        producer.run(),
        consumer.run(),
    )


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
