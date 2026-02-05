import asyncio
import json
import os
import redis.asyncio as redis
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Query
from gateway.auth import verify_token

app = FastAPI()

REDIS_URL = os.getenv("SERVICES_REDIS_URL", "redis://redis:6379/0")
AI_TASK_QUEUE = os.getenv("AI_TASK_QUEUE", "ai_task_queue")

redis_client = redis.from_url(REDIS_URL, decode_responses=True)

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket, token: str = Query(...)):
    try:
        # 1. 身分驗證
        payload = verify_token(token)
        user_id = payload.get("uid")
        if not user_id:
            await websocket.close(code=1008)
            return
    except Exception:
        await websocket.close(code=1008)
        return

    await websocket.accept()

    # 1.5. 提取並推送歷史紀錄
    try:
        history_key = f"chat_history:{user_id}"
        # LRANGE 取出所有紀錄
        history_raw = await redis_client.lrange(history_key, 0, -1)
        
        for msg in history_raw:
            try:
                # 解析 JSON 並提取 "parts" 中的內容
                msg_data = json.loads(msg)
                parts = msg_data.get("parts", [])
                content = parts[0] if parts else ""
                role = msg_data.get("role", "model")
                
                if content:
                    # 改為傳送完整 JSON 結構，讓前端可以判斷是誰發的
                    response_data = {
                        "type": "history",
                        "role": role,
                        "content": content
                    }
                    await websocket.send_text(json.dumps(response_data))
            except Exception as e:
                print(f"Error parsing history msg: {e}")
                continue
    except Exception as e:
        print(f"Failed to fetch history: {e}")
    
    # 2. 訂閱專屬頻道
    pubsub = redis_client.pubsub()
    channel_name = f"user_push:{user_id}"
    await pubsub.subscribe(channel_name)

    async def redis_listener():
        try:
            async for message in pubsub.listen():
                if message["type"] == "message":
                    await websocket.send_text(message["data"])
        except Exception as e:
            print(f"Redis listener error: {e}")
        finally:
            await pubsub.unsubscribe(channel_name)

    # 啟動 Redis 監聽 Task
    listener_task = asyncio.create_task(redis_listener())

    try:
        while True:
            # 3. 接收前端訊息
            data = await websocket.receive_text()
            message_payload = {
                "uid": user_id,
                "content": data,
                "request_id": f"req_{os.urandom(4).hex()}"
            }
            # 4. 丟入 Redis 隊列 (LPUSH)
            await redis_client.lpush(AI_TASK_QUEUE, json.dumps(message_payload))
    except WebSocketDisconnect:
        print(f"Client {user_id} disconnected")
    finally:
        listener_task.cancel()
        await pubsub.unsubscribe(channel_name)
        await websocket.close()
