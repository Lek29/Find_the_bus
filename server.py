import json
from contextlib import suppress
from functools import partial

import trio
import logging

from trio_websocket import serve_websocket, WebSocketRequest, ConnectionClosed


logger = logging.getLogger(__name__)
buses = {}


def is_inside(bounds, lat, lng):
    if not bounds:
        return True

    south = bounds['south_lat']
    north = bounds['north_lat']
    west = bounds['west_lng']
    east = bounds['east_lng']

    return south <= lat <= north and west <= lng <= east


async def listen_browser(ws, bounds):
    while True:
        try:
            raw_message = await ws.get_message()
            browser_event = json.loads(raw_message)

            if browser_event.get('msgType') == 'newBounds':
                new_area = browser_event['data']
                bounds.update(new_area)

                logger.debug(raw_message)

        except ConnectionClosed:
            logger.info("Браузер закрыл соединение")
            break


async def talk_to_browser(request: WebSocketRequest, buses_data: dict):
    ws = await request.accept()
    logging.info('Браузер подключился')

    bounds = {
        "south_lat": 0, "north_lat": 0,
        "west_lng": 0, "east_lng": 0
    }

    try:
        async with trio.open_nursery() as nursery:
            nursery.start_soon(listen_browser, ws, bounds)

            while True:
                visible_buses = [
                    bus_snapshot for bus_snapshot in buses_data.values()
                    if is_inside(bounds, bus_snapshot['lat'] , bus_snapshot['lng'])
                ]

                logger.debug(f"{len(visible_buses)} buses inside bounds")

                buses_response = {
                    'msgType': 'Buses',
                    'buses': visible_buses
                }
                await ws.send_message(json.dumps(buses_response, ensure_ascii=False))

                await trio.sleep(0.1)
    except ConnectionClosed:
        logger.info('Браузер разорвал соединение (ConnectionClosed)')
    except Exception as e:
        logger.error(f'Неожиданная ошибка в работе с браузером: {e}', exc_info=True)


async def gate_for_buses(request: WebSocketRequest, buses_data):
    ws = await request.accept()
    logging.info('Имитатор подключился')

    try:
        while True:
            message = await ws.get_message()
            data = json.loads(message)

            bus_id = data['busId']
            buses_data[bus_id] = data

    except Exception as e:
        logging.error(f"Связь с имитатором потеряна: {e}")


async def main():
    logging.basicConfig(
        level=logging.DEBUG,
        format='{levelname}: {name}: {message}',
        style='{'
    )
    logging.getLogger('trio-websocket').setLevel(logging.INFO)


    with suppress(KeyboardInterrupt):
        async with trio.open_nursery() as nursery:
            handler_buses = partial(gate_for_buses, buses_data=buses)
            nursery.start_soon(serve_websocket, handler_buses, '127.0.0.1', 8080, None)

            handler_browser = partial(talk_to_browser, buses_data=buses)
            nursery.start_soon(serve_websocket, handler_browser, '127.0.0.1', 8000, None)


if __name__ == '__main__':
    trio.run(main)
