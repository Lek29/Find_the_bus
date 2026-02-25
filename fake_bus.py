import argparse
import functools
import json
import itertools
import os
import random
import logging
from contextlib import suppress
from trio_websocket import ConnectionClosed, HandshakeError
import trio

from trio_websocket import open_websocket_url


logger =logging.getLogger(__name__)


def relaunch_on_disconnect(async_function):
    @functools.wraps(async_function)
    async def wrapper(*args, **kwargs):
        while True:
            try:
                return await async_function(*args, **kwargs)
            except (ConnectionClosed, HandshakeError, ConnectionRefusedError):
                logger.error('Сеть не доступна. Повторная попытка через 2 сек')
            except Exception as e:
                logger.error(f'Непредвиденная ошибка: {e}')
                raise
    return wrapper


def get_args():
    parser = argparse.ArgumentParser(description='Имитататор движения автобуса')

    parser.add_argument(
        '--server', default='ws://127.0.0.1:8080', help='Адрес сервера'
    )
    parser.add_argument(
        '--routes_number', type=int, default=10, help='Количество маршрутов'
    )
    parser.add_argument(
        '--buses_per_route', type=int, default=5, help='Количество автобусов на маршрут'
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


@relaunch_on_disconnect
async def send_updates(server_address, receive_channel):
    async with open_websocket_url(server_address) as ws:
        logger.info(f'Установлено соединение с сервером: {server_address}')
        async for bus_info in receive_channel:
            await ws.send_message(json.dumps(bus_info, ensure_ascii=False))
        logger.info(f"Канал для {server_address} закрыт, завершаю воркер.")


async def main():
    args = get_args()

    logging.basicConfig(
        level=logging.DEBUG if args.v else logging.INFO,
        format='{levelname} - {name} - {message}',
        style='{'
    )
    logging.getLogger('trio-websocket').setLevel(logging.INFO)
    logging.getLogger('trio').setLevel(logging.INFO)

    url = 'ws://127.0.0.1:8080'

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
                    logger.info(f'Запущен маршрут {processed_routes}: {route["name"]}')

                await trio.sleep(args.refresh_timeout)

if __name__ == '__main__':
    trio.run(main)
