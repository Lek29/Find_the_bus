import json

from contextlib import suppress
from functools import partial
from dataclasses import dataclass, asdict

import trio
import logging

from trio_websocket import serve_websocket, WebSocketRequest, ConnectionClosed


logger = logging.getLogger(__name__)
buses = {}


@dataclass
class WindowBounds:
    south_lat: float = 0.0
    north_lat: float = 0.0
    west_lng: float = 0.0
    east_lng: float = 0.0

    def is_inside(self, lat: float, lng: float) -> bool:
        if not any([
            self.south_lat, self.north_lat,
            self.west_lng, self.east_lng
        ]):
            return True

        return (self.south_lat <= lat <= self.north_lat and
                self.west_lng <= lng <= self.east_lng)

    def update(self, new_bounds_dict):
        self.south_lat = new_bounds_dict.get('south_lat', 0)
        self.north_lat = new_bounds_dict.get('north_lat', 0)
        self.west_lng = new_bounds_dict.get('west_lng', 0)
        self.east_lng = new_bounds_dict.get('east_lng', 0)


@dataclass
class Bus:
    busId: str
    lat: float
    lng: float
    route: str


async def send_buses(ws, bounds: WindowBounds, buses_data):
    visible_buses = [
        asdict(bus) for bus in buses_data.values()
        if bounds.is_inside(bus.lat, bus.lng)
    ]

    logger.debug(f"{len(visible_buses)} buses inside bounds")

    buses_response = {
        'msgType': 'Buses',
        'buses': visible_buses
    }
    await ws.send_message(json.dumps(buses_response, ensure_ascii=False))


async def listen_browser(ws, bounds: WindowBounds):
    """
        Слушает сообщения от браузера и обновляет состояние объекта bounds.

        ВНИМАНИЕ: Эта функция мутирует (изменяет) входной аргумент bounds.
        Это сделано намеренно для синхронизации координат между задачами.
        """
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

    bounds = WindowBounds()

    try:
        async with trio.open_nursery() as nursery:
            nursery.start_soon(listen_browser, ws, bounds)

            while True:
                await send_buses(ws, bounds, buses_data)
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
            bus_payload = json.loads(message)

            new_bus = Bus(**bus_payload)
            buses_data[new_bus.busId] = new_bus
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
