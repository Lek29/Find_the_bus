import json
import trio

from trio_websocket import serve_websocket, WebSocketRequest


async def run_bus(ws):
    with open('156.json', 'r', encoding='utf-8') as file:
        route_data = json.load(file)

    coordinates = route_data['coordinates']

    for lat, lng in coordinates:
        bus_data ={
            'msgType': 'Buses',
            'buses': [
                {
                    'busId': '156-bus',
                    'lat': lat,
                    'lng': lng,
                    'route': '156'
                }
            ]
        }
        await ws.send_message(json.dumps(bus_data))

        await trio.sleep(0.1)

async def bus_handler(request: WebSocketRequest):
    ws = await request.accept()
    print("Автобус №156 вышел на маршрут!")

    try:
        await run_bus(ws)
    except Exception as e:
        print(f"Связь с автобусом потеряна: {e}")

async def main():
    await serve_websocket(bus_handler, '127.0.0.1', 8000,ssl_context=None)

trio.run(main)
