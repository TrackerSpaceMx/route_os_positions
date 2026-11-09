import asyncio
import json
import aio_pika
from control.configuration import Config
from process.gateway_process import GatewayPackets

gateway_process = GatewayPackets()

async def process_message(message: aio_pika.abc.AbstractIncomingMessage):
    async with message.process(ignore_processed=True):
        try:
            body = json.loads(message.body.decode("utf-8"))
            await gateway_process.process_gateway_messsage(body)
        except json.JSONDecodeError as err:
            print("Invalid message: ", err)
        except Exception as err:
            print("Error processing the message: ", err)


async def start_consumer(queue_name):
    # connection = await aio_pika.connect_robust(
    #     host=Config.rabbitHost,
    #     port=Config.rabbitPort,
    #     login=Config.rabbitUser,
    #     password=Config.rabbitPass,
    #     virtualhost="/",
    # )
    connection = await aio_pika.connect_robust(host="localhost")

    async with connection:
        channel = await connection.channel()
        await channel.set_qos(prefetch_count=10)

        queue = await channel.declare_queue(queue_name, durable=True)
        await queue.consume(process_message)

        print(f"Waiting for rabbit messages in {queue_name}")
        await asyncio.Future() 


