import trio

from trio_websocket import serve_websocket, WebSocketRequest


async def bus_handler(request: WebSocketRequest):
    ws = await request.accept()
    print("Имитатор подключился!")

    while True:
        try:
            message = await ws.get_message()

            print(message)
        except Exception:
            print("Имитатор отключился")
            break


async def main():
    await serve_websocket(bus_handler, '127.0.0.1', 8080,ssl_context=None)

trio.run(main)
