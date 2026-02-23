import json
from functools import partial

import trio
import logging

from trio_websocket import serve_websocket, WebSocketRequest


logging.basicConfig(level=logging.INFO)

buses = {}


async def talk_to_browser(request: WebSocketRequest, buses_data):
    ws = await request.accept()
    logging.info('Браузер подключился')
    try:
        while True:
            messages = {
                'msgType': 'Buses',
                'buses': [info for info in buses_data.values()]
            }
            await ws.send_message(json.dumps(messages, ensure_ascii=False))

            await trio.sleep(0.1)
    except Exception as e:
        logging.info(f'Браузер отключился: {e}')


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
    async with trio.open_nursery() as nursery:
        handler_buses = partial(gate_for_buses, buses_data=buses)
        nursery.start_soon(serve_websocket, handler_buses, '127.0.0.1', 8080, None)

        handler_browser = partial(talk_to_browser, buses_data=buses)
        nursery.start_soon(serve_websocket, handler_browser, '127.0.0.1', 8000, None)


if __name__ == '__main__':
    trio.run(main)
