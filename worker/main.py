import asyncio
import json
import os
import redis.asyncio as redis
import google.generativeai as genai

# 配置 Redis
REDIS_URL = os.getenv("SERVICES_REDIS_URL", "redis://redis:6379/0")
AI_TASK_QUEUE = os.getenv("AI_TASK_QUEUE", "ai_task_queue")

# 配置 Gemini
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()
if not GEMINI_API_KEY or "你的_API_KEY" in GEMINI_API_KEY:
    print("WARNING: GEMINI_API_KEY is not set correctly!")

genai.configure(api_key=GEMINI_API_KEY)
genai.configure(api_key=GEMINI_API_KEY)
model = genai.GenerativeModel('gemini-flash-latest')

async def get_chat_history(redis_client, uid):
    """從 Redis 獲取最近 10 則對話歷史"""
    history_key = f"chat_history:{uid}"
    # LRANGE 返回的是列表
    history_raw = await redis_client.lrange(history_key, 0, -1)
    
    # 轉換成 Gemini 的歷史格式
    formatted_history = []
    for msg in history_raw:
        try:
            msg_data = json.loads(msg)
            formatted_history.append(msg_data)
        except:
            continue
    return formatted_history

async def save_chat_history(redis_client, uid, role, content):
    """保存對話到 Redis，限制保留 20 則訊息 (約 10 次對話)"""
    history_key = f"chat_history:{uid}"
    msg_data = json.dumps({"role": role, "parts": [content]})
    await redis_client.rpush(history_key, msg_data)
    await redis_client.ltrim(history_key, -20, -1)

async def process_ai_logic():
    redis_client = redis.from_url(REDIS_URL, decode_responses=True)
    print("AI Worker (with Gemini) started, waiting for tasks...")

    while True:
        try:
            # 1. 任務消費 (BLPOP)
            task_data = await redis_client.blpop(AI_TASK_QUEUE, timeout=0)
            if not task_data:
                continue
            
            _, payload_str = task_data
            payload = json.loads(payload_str)
            uid = payload.get("uid")
            content = payload.get("content")
            
            print(f"Processing real AI task for user {uid}: {content}")
            channel_name = f"user_push:{uid}"

            # 2. 獲取對話歷史與初始化聊天
            history = await get_chat_history(redis_client, uid)
            chat = model.start_chat(history=history)

            # 3. 呼叫 Gemini 串流回應
            full_response = ""
            try:
                # 將歷史紀錄與當前訊息合併
                messages = history + [{"role": "user", "parts": [content]}]
                
                # 使用 to_thread 執行同步的串流呼叫
                response = await asyncio.to_thread(
                    model.generate_content, 
                    messages,
                    stream=True
                )
                
                for chunk in response:
                    # 確保 chunk 有文字內容且沒被過濾
                    try:
                        if chunk.text:
                            full_response += chunk.text
                            # 4. 即時發布到 Redis Pub/Sub
                            await redis_client.publish(channel_name, chunk.text)
                    except (ValueError, AttributeError):
                        # 處理內容被過濾的情況
                        continue
                
                await redis_client.publish(channel_name, "[DONE]")

            except Exception as api_error:
                error_msg = f"AI Error: {str(api_error)}"
                print(error_msg)
                await redis_client.publish(channel_name, error_msg)
                continue

            # 5. 保存這輪對話到歷史紀錄
            await save_chat_history(redis_client, uid, "user", content)
            await save_chat_history(redis_client, uid, "model", full_response)
                
        except Exception as e:
            print(f"Worker error: {e}")
            await asyncio.sleep(1)

if __name__ == "__main__":
    asyncio.run(process_ai_logic())
