import json

import trio
from trio_websocket import serve_websocket


async def echo_server(request):
    ws = await request.accept()
    print('Новое соединение установлено!')

    while True:
        try:
            message = await ws.get_message()
            print(f'Сообщение получено: {message}')

            data = {"message": "Hello from Trio!"}
            json_string = json.dumps(data)
            await ws.send_message(json_string)
        except Exception as e:
            print(f'Соединение закрыто: {e}')
            break

async def main():
    await serve_websocket(echo_server, '127.0.0.1', 8000,ssl_context=None)

trio.run(main)
