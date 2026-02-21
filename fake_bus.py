import json
import trio
from trio_websocket import open_websocket_url


async def send_bus_data():
    url = 'ws://127.0.0.1:8080'

    try:
        async with open_websocket_url(url) as ws:
            with open('156.json', 'r', encoding='utf-8') as file:
                route_data = json.load(file)

                while True:
                    for lat, lng in route_data['coordinates']:
                        bus_info = {
                            "busId": "156-0",
                            "lat": lat,
                            "lng": lng,
                            "route": "156"
                        }

                        await ws.send_message(json.dumps(bus_info))
                        await trio.sleep(1)
    except Exception as e:
        print(f"Ошибка имитатора: {e}")

trio.run(send_bus_data)
