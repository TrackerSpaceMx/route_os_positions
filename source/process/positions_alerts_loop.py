import asyncio
from process.parser_requests import ParseRequestProcess

class EventsSender:
    def __init__(self):
        self.__positions_process = ParseRequestProcess()

    async def create_positions_loop(self):
        while True:
            try:
                print("STARTING POSITIONS")
                positions = await self.__positions_process.parse_gps_requests()

                await asyncio.sleep(60)  

            except Exception as err:
                print("Error iterating positions loop: ", err)
                await asyncio.sleep(60)

    async def create_alerts_loop(self):
        while True:
            try:
                alerts = await self.__positions_process.parse_alerts_request()

                await asyncio.sleep(50)  

            except Exception as err:
                print("Error iterating alerts loop: ", err)
                await asyncio.sleep(50)

    async def create_consumer(self):
        await asyncio.gather(
            self.create_positions_loop(),
            self.create_alerts_loop(),
        )