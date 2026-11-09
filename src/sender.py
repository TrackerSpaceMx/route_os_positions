from process.positions_alerts_loop import EventsSender
import asyncio


start_process = EventsSender()

def main():
    try:
        asyncio.run(start_process.create_consumer())
    except Exception as err:
        print("Error starting event sender: ",err)

if __name__ == "__main__":
    main()