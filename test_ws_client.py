import asyncio
import websockets
import sys

async def test_client(token):
    uri = f"ws://localhost:8000/ws?token={token}"
    async with websockets.connect(uri) as websocket:
        print("Successfully connected to WebSocket Gateway")
        
        # 發送訊息
        message = "你好，請介紹一下你自己"
        await websocket.send(message)
        print(f"Sent: {message}")
        
        # 接收回應
        try:
            while True:
                response = await asyncio.wait_for(websocket.recv(), timeout=5.0)
                print(f"Received: {response}")
                if "回應結束。" in response:
                    break
        except asyncio.TimeoutError:
            print("Timeout waiting for response")

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python test_ws_client.py <token>")
        sys.exit(1)
    
    token = sys.argv[1]
    asyncio.run(test_client(token))
