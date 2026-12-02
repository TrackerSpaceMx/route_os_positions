from database.operations_db import OperationsDB
from datetime import datetime


class GatewayPackets:
    def __init__(self):
        self.__dbOperations = OperationsDB()
        self._trip_by_plate: dict[str, list[dict]] = {}


    async def process_gateway_messsage(self,message):
        try:
            packet_type = message.get("type",None)
            if packet_type:
                if packet_type =="new_trip":
                    process_packet = await self.handle_new_trip_packet(message)

                elif packet_type =="position":
                    process_packet = await self.handle_position_packet_position(message)

                elif packet_type =="event":
                    process_packet = await self.handle_event_packet(message)
                
        except Exception as err:
            print("Error processing gateway message: ",err)
    
    async def load_already_started_trips(self):
        try:
            trips_to_laod = await self.__dbOperations.load_trips()
            if not trips_to_laod:
                pass
                
            if isinstance(trips_to_laod,list) and len(trips_to_laod)>0:
                for trip in trips_to_laod:
                    insert_trip = await self.handle_new_trip_packet(trip)
                print("TRIPS LOADED CORRECTLY:" ,trips_to_laod)
        except Exception as err:
            print("Error loading the trips:",err)
        
    
    async def start_trips_by_time(self):
        try:
            print("HERE TO START TRIPS")
            await self.__dbOperations.activate_trips_not_started()
        except Exception as err:
            print("Error starting trips: ",err)
    

    @staticmethod
    def parse_position(message: dict,trip_id,route_id,account_id) -> dict | None:
        try:
            if message.get("ras_eve_gps_status") != "1":        
                return None
            lat = float(message["ras_eve_latitude"])
            lng = float(message["ras_eve_longitude"])
            if not (-90 <= lat <= 90 and -180 <= lng <= 180) or (lat == 0 and lng == 0):
                return None
            return {
                "plate": message["ras_vei_placa"],
                "lat": lat,
                "lng": lng,
                "speed": float(message.get("ras_eve_velocidad") or 0),
                "device_time": datetime.strptime(message["ras_eve_data_gps"], "%d/%m/%Y %H:%M:%S"),
                "ignition": message.get("ras_eve_ignicao") == "1",
                "trip_id": trip_id,
                "route_id":route_id,
                "account_id":account_id
            }
        except (KeyError, ValueError, TypeError):
            return None


    async def handle_position_packet_position(self,message):
        positions = message.get("positions")
        if positions:
            for position in positions:
                ras_vei_placa = position.get("ras_vei_placa", None)
                if not ras_vei_placa:
                    continue
                if ras_vei_placa in self._trip_by_plate:
                    trip_found = self._trip_by_plate[ras_vei_placa]
                    position_parsed = GatewayPackets.parse_position(position, trip_found[0]["trip_id"], trip_found[0]["route_id"],trip_found[0]["account_id"])
                    position_insertion = await self.__dbOperations.insert_position_data(position_parsed)
                    if position_insertion:
                        type_message = position_insertion["message_type"]
                        if type_message == "delete_trip":
                            trip_information = position_insertion["message"]
                            trip_information_plate = trip_information["plate"]
                            trip_information_id = trip_information["trip_id"]
                            if trip_information_plate in self._trip_by_plate:
                                trip_found = False
                                for trip in self._trip_by_plate[trip_information_plate]:
                                    trip_id = trip["trip_id"]
                                    if trip_id == trip_information_id:
                                        trip_found = True
                                        break
                                if trip_found:
                                    hash_to_delete = self._trip_by_plate[trip_information_plate][0]
                                    account_id_to_update = hash_to_delete["account_id"]
                                    driver_id_to_update = hash_to_delete["driver_id"]
                                    update_driver_status = await self.__dbOperations.update_driver_status_in_table(account_id_to_update,driver_id_to_update)
                                    delete_result = self._trip_by_plate.pop(trip_information_plate,None)
                                    if delete_result:
                                        print("Trip deleted from hash: ",trip_information_plate, "ID:", trip_information_id)


    async def handle_event_packet(self, message):
        pass

    async def handle_new_trip_packet(self,message):
        print("new trip message:",message)
        trip_id = message.get("trip_id")
        key = message.get("vehicle_plate")
        if not trip_id or not key:
            print("new_trip invaido:", message)
            return

        trips = self._trip_by_plate.setdefault(key, [])
        if any(t["trip_id"] == trip_id for t in trips):
            return                                   
        trips.append({
            "trip_id": trip_id,
            "account_id": message.get("account_id"),
            "vehicle_name": message.get("vehicle_name"),
            "route_id": message.get("route_id"),
            "client_id": message.get("client"),
            "client_name": message.get("client_name"),
            "driver_id":message.get("driver_id")
        })


