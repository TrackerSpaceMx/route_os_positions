from database.mysql_operations import MysqlOperations
from database.rabbit_operations import RabbitOperations
import bcrypt
from datetime import timedelta,datetime
import json
import uuid
import math

class OperationsDB:
    def __init__(self):
        self.__mysqlOperations = MysqlOperations()
        self._rabbitOperations = RabbitOperations()


    async def send_message_to_gateway(self,message,exchange):
        try:
            message_to_send = json.dumps(message)
            send_message = await self._rabbitOperations.publish_event_in_queue(message_to_send,exchange)
        except Exception as err:
            print("Error")


    async def insert_position_data(self,payload):
        try:
            position_insertion_response = await self.__mysqlOperations.insert_trip_live_state(payload)
            if position_insertion_response:
                geofence_validation = await self.validate_if_cross_a_point(payload)
                if geofence_validation:
                    return geofence_validation
               
        except Exception as err:
            print("Error inserting position data:",err)


    def haversine_metros(self,lat1: float, lng1: float, lat2: float, lng2: float) -> float:
        R = 6_371_000
        to_rad = math.radians

        d_lat = to_rad(lat2 - lat1)
        d_lng = to_rad(lng2 - lng1)

        a = (math.sin(d_lat / 2) ** 2
            + math.cos(to_rad(lat1)) * math.cos(to_rad(lat2)) * math.sin(d_lng / 2) ** 2)

        return R * 2 * math.asin(math.sqrt(a))

    async def validate_if_cross_a_point(self,points_information:dict):
        try:
            print("POINTS INFORMATION: ",points_information)
            route_id = points_information["route_id"]
            waypoints_information = await self.__mysqlOperations.select_waypoints_information(route_id)
            if waypoints_information:
                waypoints_information_list = list(waypoints_information)
                waypoints_information_list_sorted = sorted(waypoints_information_list,key=lambda item: (item[6]!="pending",item[5]))
                next_point = [item for item in waypoints_information_list_sorted if item[6] == "pending"]
                if next_point:
                    next_point_information = next_point[0]
                    point_lat = next_point_information[2]
                    point_lng = next_point_information[3]
                    point_gps_lat = points_information["lat"]
                    point_gps_lng = points_information["lng"]
                    radius_meters = next_point_information[4]
                    distance = self.haversine_metros(float(point_gps_lat), float(point_gps_lng), float(point_lat), float(point_lng))
                    within_the_point  = distance <= radius_meters
                    if within_the_point:
                        print("GPSSS COORDINATES INSIDE THE POINT")
                        id_to_update = next_point_information[7]
                        update_point_response = await self.__mysqlOperations.update_route_os_trip_stops_log_point(id_to_update)
                    else:
                        print("OUTISDE THE POINT")
                else:
                    print("ALL WAYPOINTS COMPLETED")
                    trip_id = points_information["trip_id"]
                    account_id = points_information["account_id"]
                    trip_status_update = await self.__mysqlOperations.update_trip_status(account_id,trip_id,"completed")
                    print("TRIP UPDSTE RESPONSE: ",trip_status_update)
                    trip_to_delete = {"message_type":"delete_trip","message":points_information}
                    return trip_to_delete


        except Exception as err:
            print("Error validating if the vehicle cross a point:",err)
            return None

    async def update_driver_status_in_table(self,account_id,driver_id): 
        release_driver = await self.__mysqlOperations.update_driver_status(account_id,0,driver_id)
        return release_driver

    
    async def load_trips(self):
        trips_started_response  =await self.__mysqlOperations.select_trips_started()
        
        if not trips_started_response:
             return None
         
        if len(trips_started_response)<= 0:
            return None
        trips_started =[]
        
        for trip in trips_started_response:
            trip_structured = {"trip_id":trip[0],"account_id":trip[1],"vehicle_name":trip[2],"vehicle_plate":trip[3],"route_id":trip[5],"client_name":trip[6],"client":trip[7], "driver_id": trip[8]}
            trips_started.append(trip_structured)
        return trips_started


    
    async def activate_trips_not_started(self):
        trips_not_started = await self.__mysqlOperations.select_trips_not_started()
        
        if not trips_not_started:
            return
        now = datetime.now()
        for trip in trips_not_started:
            date_to_start = trip[15]
            trip_id  = trip[0]
            account_id = trip[2]
            
            if date_to_start <= now:
                print("Trip started: ",trip_id)
                updare_result = await self.__mysqlOperations.update_trip_status(account_id,trip_id,"in_progress")
