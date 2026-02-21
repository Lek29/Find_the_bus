import json
import os
import trio

from trio_websocket import open_websocket_url


def load_routes(directory_path='routes'):
    for filename in os.listdir(directory_path):
        if filename.endswith(".json"):
            filepath = os.path.join(directory_path, filename)
            with open(filepath, 'r', encoding='utf8') as file:
                yield json.load(file)

async def run_bus(url, bus_id, route):

    async with open_websocket_url(url) as ws:
        while True:
            for lat, lng in route['coordinates']:
                bus_info = {
                    "busId": bus_id,
                    "lat": lat,
                    "lng": lng,
                    "route": route['name']
                }

                await ws.send_message(json.dumps(bus_info, ensure_ascii=False))
                await trio.sleep(1)


async def main():
    url = 'ws://127.0.0.1:8080'

    async with trio.open_nursery() as nursery:
        for route in load_routes():
            bus_id = f"{route['name']}-0"
            nursery.start_soon(run_bus, url, bus_id, route)

if __name__ == '__main__':
    trio.run(main)
