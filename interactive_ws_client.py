import asyncio
import websockets
import sys
import aioconsole

async def interactive_client(token):
    uri = f"ws://localhost:8000/ws?token={token}"
    try:
        async with websockets.connect(uri) as websocket:
            print(f"--- 已連接至 AI 通訊中台 (UID: user_123) ---")
            print("輸入訊息後按 Enter 發送，輸入 'exit' 退出。")
            
            async def receive_messages():
                try:
                    while True:
                        response = await websocket.recv()
                        print(f"\n[AI]: {response}")
                except websockets.ConnectionClosed:
                    print("\n連線已關閉。")

            # 啟動接收任務
            receiver_task = asyncio.create_task(receive_messages())

            while True:
                # 使用 aioconsole 處理非同步輸入，以利同時接收訊息
                user_input = await aioconsole.ainput("> ")
                if user_input.lower() == 'exit':
                    break
                
                await websocket.send(user_input)
            
            receiver_task.cancel()
    except Exception as e:
        print(f"連線錯誤: {e}")

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("用法: python interactive_ws_client.py <token>")
        sys.exit(1)
    
    token = sys.argv[1]
    asyncio.run(interactive_client(token))
