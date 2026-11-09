from control.configuration import Config
from database.operations_db import OperationsDB
import httpx



class ParseRequestProcess:
    API_KEY = Config.API_KEY
    SECRET_KEY = Config.SECRET_KEY
    def __init__(self):
        self._dbOperations = OperationsDB()
        self._endpoint_events_all = "https://ws.fulltrack2.com/events/all/apiKey/{}/secretKey/{}"

    async def parse_gps_requests(self):
        try:
            url_parsed =self._endpoint_events_all.format(self.API_KEY,self.SECRET_KEY)
            print("URL: ",url_parsed)
            positions = await self.request_events_all(url_parsed)
            if positions:
                message = {"type":"position","positions":positions}
                send_message= await self._dbOperations.send_message_to_gateway(message,"ts.route_os_events")


        except Exception as err:
            print("Error parsing positions:",err)

    async def parse_alerts_request(self):
        try:
            print("here to parse alerts")
        except Exception as err:
            print("Error parsing alerts: ",err)


    async def request_events_all(self,url):
        async with httpx.AsyncClient() as client:
            events_all_response = await client.get(url)
            if events_all_response.status_code ==200:
                events_all_response_json = events_all_response.json()
                data = events_all_response_json.get("data",[])
                if len(data)>0:
                    return data
        return []