import os
import httpx
import jwt
from datetime import datetime, timedelta
from dotenv import load_dotenv

load_dotenv()

BACKEND_URL = os.getenv("BACKEND_URL", "http://127.0.0.1:8000")
SECRET_KEY = os.getenv("SECRET_KEY", "09d25e094faa6ca2556c818166b7a9563b93f7099f6f0f4caa6cf63b88e8d3e7")
ALGORITHM = os.getenv("ALGORITHM", "HS256")
ACCESS_TOKEN_EXPIRE_MINUTES = int(os.getenv("ACCESS_TOKEN_EXPIRE_MINUTES", "30"))

def create_access_token(data: dict, expires_delta: timedelta | None = None):
    to_encode = data.copy()
    if expires_delta:
        expire = datetime.utcnow() + expires_delta
    else:
        expire = datetime.utcnow() + timedelta(minutes=15)
    to_encode.update({"exp": expire, "type": "access"})
    encoded_jwt = jwt.encode(to_encode, SECRET_KEY, algorithm=ALGORITHM)
    return encoded_jwt

def generate_token_for_user(user_id: str) -> str:
    """Generate JWT Token langsung untuk user_id tertentu."""
    access_token_expires = timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES)
    return create_access_token(
        data={"sub": user_id},
        expires_delta=access_token_expires
    )

async def authenticate_whatsapp_user(whatsapp_number: str) -> str | None:
    """
    Menembak internal API backend untuk mengecek apakah nomor ini terdaftar.
    Jika terdaftar, mengembalikan JWT Token untuk user tersebut.
    Jika tidak, mengembalikan None.
    """
    # Bersihkan nomor, pastikan tidak ada suffix seperti :67@s.whatsapp.net
    number = whatsapp_number.split(":")[0].split("@")[0]
    
    try:
        async with httpx.AsyncClient() as client:
            response = await client.get(f"{BACKEND_URL}/users/internal/by-whatsapp/{number}")
            
            if response.status_code == 200:
                user_data = response.json()
                user_id = user_data.get("id")
                
                # Buat JWT Token
                access_token_expires = timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES)
                token = create_access_token(
                    data={"sub": user_id},
                    expires_delta=access_token_expires
                )
                return token
            return None
    except Exception as e:
        print(f"Error authenticating whatsapp user: {e}")
        return None
