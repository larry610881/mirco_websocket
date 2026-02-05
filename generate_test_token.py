import jwt
import os
from datetime import datetime, timedelta

SECRET_KEY = "supersecretpassword"
ALGORITHM = "HS256"

def create_token(uid: str):
    payload = {
        "uid": uid,
        "exp": datetime.utcnow() + timedelta(days=1),
        "proj_id": "test_project"
    }
    return jwt.encode(payload, SECRET_KEY, algorithm=ALGORITHM)

if __name__ == "__main__":
    token = create_token("user_123")
    print(f"Test Token for user_123:\n{token}")
