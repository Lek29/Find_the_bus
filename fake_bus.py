import json
import itertools
import os
import random

import trio

from trio_websocket import open_websocket_url

def generate_bus_id(route_id, bus_index):
    return f"{route_id}-{bus_index}"


def load_routes(directory_path='routes'):
    for filename in os.listdir(directory_path):
        if filename.endswith(".json"):
            filepath = os.path.join(directory_path, filename)
            with open(filepath, 'r', encoding='utf8') as file:
                yield json.load(file)


async def run_bus(url, bus_id, route):
    coordinates = route['coordinates']
    infinite_coords = itertools.cycle(coordinates)

    start_offset = random.randint(0, len(coordinates) - 1)
    shifted_coords = itertools.islice(infinite_coords, start_offset, None)

    async with open_websocket_url(url) as ws:
        for lat, lng in shifted_coords:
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
    bus_per_route = 5

    async with trio.open_nursery() as nursery:
        for route in load_routes():
            for i in range(bus_per_route):
                bus_id = generate_bus_id(route['name'], i)
                nursery.start_soon(run_bus, url, bus_id, route)


if __name__ == '__main__':
    trio.run(main)
