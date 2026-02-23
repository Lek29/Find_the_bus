import argparse
import json
import itertools
import os
import random
from contextlib import suppress

import trio

from trio_websocket import open_websocket_url


def get_args():
    parser = argparse.ArgumentParser(description='Имитататор движения автобуса')

    parser.add_argument(
        '--server', default='ws://127.0.0.1:8080', help='Адрес сервера'
    )
    parser.add_argument(
        '--routes_number', type=int, default=595, help='Количество маршрутов'
    )
    parser.add_argument(
        '--buses_per_route', type=int, default=34, help='Количество автобусов на маршрут'
    )
    parser.add_argument(
        '--websocket_number', type=int, default=50, help='Количесво веб-сокетов'
    )
    parser.add_argument(
        '--emulator_id', default='EMU', help='Префикс к busId'
    )
    parser.add_argument(
        '--refresh_timeout', type=float, default=0.1, help='Задержка обновления (сек)'
    )
    parser.add_argument(
        "-v", action="store_true", help="Включить подробное логирование"
    )
    return parser.parse_args()

def generate_bus_id(route_id, bus_index, emulator_id="EMU"):
    return f"{emulator_id}-{route_id}-{bus_index}"


def load_routes(directory_path='routes'):
    for filename in os.listdir(directory_path):
        if filename.endswith(".json"):
            filepath = os.path.join(directory_path, filename)
            with open(filepath, 'r', encoding='utf8') as file:
                yield json.load(file)


async def run_bus(send_chanel, bus_id, route, refresh_timeout):
    coordinates = route['coordinates']
    infinite_coords = itertools.cycle(coordinates)

    start_offset = random.randint(0, len(coordinates) - 1)
    shifted_coords = itertools.islice(infinite_coords, start_offset, None)

    for lat, lng in shifted_coords:
        bus_info = {
            "busId": bus_id,
            "lat": lat,
            "lng": lng,
            "route": route['name']
        }

        await send_chanel.send(bus_info)
        await trio.sleep(refresh_timeout)


async def send_updates(server_address, receive_channel):
    async with open_websocket_url(server_address) as ws:
        while True:
            bus_info = await receive_channel.receive()

            await ws.send_message(json.dumps(bus_info, ensure_ascii=False))


async def main():
    url = 'ws://127.0.0.1:8080'
    args = get_args()


    with suppress(KeyboardInterrupt):
        async with trio.open_nursery() as nursery:
            channels = []
            for _ in range(args.websocket_number):
                send_chan, recv_chan = trio.open_memory_channel(100)
                channels.append(send_chan)
                nursery.start_soon(send_updates, url, recv_chan)

            processed_routes = 0

            for route in load_routes():
                if args.routes_number > 0 and processed_routes >= args.routes_number:
                    break

                for i in range(args.buses_per_route):
                    bus_id = generate_bus_id(route['name'], i, args.emulator_id)
                    chosen_channel = random.choice(channels)
                    nursery.start_soon(run_bus, chosen_channel, bus_id, route, args.refresh_timeout)
                processed_routes += 1

                if args.v:
                    print(f"[LOG] Запущен маршрут {processed_routes}: {route['name']}")

                await trio.sleep(args.refresh_timeout)

if __name__ == '__main__':
    trio.run(main)
