
from process.packet_consumer import start_consumer
import asyncio


QUEUE_NAME = "ts.route_os_events"

async def main():
    while True:
        try:
            await start_consumer(QUEUE_NAME)
        except asyncio.CancelledError:
            raise
        except Exception as err:
            print("Consumer error, retrying in 5 seconds...", err)
            await asyncio.sleep(5)


if __name__ == "__main__":
    asyncio.run(main())