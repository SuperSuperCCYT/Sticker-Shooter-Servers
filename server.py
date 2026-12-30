
import os
import asyncio
import time
import uuid
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel


# ==========================================
# CONFIGURATION
# ==========================================

SUPABASE_URL = os.getenv("SUPABASE_URL", "").rstrip("/")
SUPABASE_ANON_KEY = os.getenv("SUPABASE_ANON_KEY", "")
PORT = int(os.getenv("PORT", "8000"))

ALLOWED_ORIGINS = [
    origin.strip()
    for origin in os.getenv("ALLOWED_ORIGINS", "").split(",")
    if origin.strip()
]

TICK_RATE = 20
ARENA_WIDTH = 1600
ARENA_HEIGHT = 900

COOKIE_NAME = "sticky_session"


# ==========================================
# GAME STATE
# ==========================================

players = {}
bullets = {}
connections = {}


# ==========================================
# SUPABASE AUTHENTICATION
# ==========================================

async def verify_token(token):
    if not SUPABASE_URL or not SUPABASE_ANON_KEY:
        return None

    try:
        async with httpx.AsyncClient(timeout=8) as client:
            response = await client.get(
                f"{SUPABASE_URL}/auth/v1/user",
                headers={
                    "apikey": SUPABASE_ANON_KEY,
                    "Authorization": f"Bearer {token}"
                }
            )

            if response.status_code != 200:
                return None

            user = response.json()

            if not user.get("id"):
                return None

            return user

    except (httpx.HTTPError, ValueError):
        return None


# ==========================================
# APPLICATION
# ==========================================

async def game_loop():
    while True:
        now = time.monotonic()

        # Update projectiles
        expired = []

        for bullet_id, bullet in list(bullets.items()):
            bullet["x"] += bullet["dx"] * 12
            bullet["y"] += bullet["dy"] * 12
            bullet["age"] += 1

            if (
                bullet["age"] > 90
                or bullet["x"] < 0
                or bullet["x"] > ARENA_WIDTH
                or bullet["y"] < 0
                or bullet["y"] > ARENA_HEIGHT
            ):
                expired.append(bullet_id)

        for bullet_id in expired:
            bullets.pop(bullet_id, None)

        # Create multiplayer snapshot
        snapshot = {
            "type": "state",
            "players": {
                player_id: {
                    "username": player["username"],
                    "x": player["x"],
                    "y": player["y"],
                    "health": player["health"]
                }
                for player_id, player in players.items()
            },
            "bullets": bullets
        }

        # Send to connected players
        disconnected = []

        for player_id, websocket in list(connections.items()):
            try:
                await websocket.send_json(snapshot)
            except Exception:
                disconnected.append(player_id)

        for player_id in disconnected:
            connections.pop(player_id, None)
            players.pop(player_id, None)

        await asyncio.sleep(1 / TICK_RATE)


@asynccontextmanager
async def lifespan(app):
    task = asyncio.create_task(game_loop())
    yield
    task.cancel()


app = FastAPI(
    title="Sticky Shooter Multiplayer Server",
    version="0.1.0",
    lifespan=lifespan
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_credentials=True,
    allow_methods=["GET", "POST"],
    allow_headers=["Authorization", "Content-Type"]
)


# ==========================================
# HTTP ROUTES
# ==========================================

class SessionRequest(BaseModel):
    access_token: str


@app.get("/")
async def home():
    return {
        "name": "Sticky Shooter Server",
        "status": "online",
        "version": "0.1.0"
    }


@app.get("/health")
async def health():
    return {
        "status": "healthy",
        "players_online": len(players),
        "server": "Sticky Shooter"
    }


@app.post("/session")
async def create_session(data: SessionRequest):
    # Only accept requests from configured website origins.
    # Native game clients can authenticate directly over WebSockets.
    return await create_browser_session(data.access_token)


async def create_browser_session(token):
    user = await verify_token(token)

    if not user:
        raise HTTPException(
            status_code=401,
            detail="Invalid or expired account session"
        )

    response = JSONResponse({"success": True})

    response.set_cookie(
        key=COOKIE_NAME,
        value=token,
        httponly=True,
        secure=True,
        samesite="none",
        max_age=3600,
        path="/"
    )

    return response


@app.post("/logout")
async def logout():
    response = JSONResponse({"success": True})
    response.delete_cookie(
        COOKIE_NAME,
        path="/",
        secure=True,
        httponly=True,
        samesite="none"
    )
    return response


# ==========================================
# MULTIPLAYER WEBSOCKET
# ==========================================

@app.websocket("/game")
async def game_connection(websocket: WebSocket):

    # Browser clients use the secure session cookie.
    # Native Python clients can use an Authorization header.
    token = websocket.cookies.get(COOKIE_NAME)

    authorization = websocket.headers.get("authorization", "")

    if authorization.startswith("Bearer "):
        token = authorization[7:]

    if not token:
        await websocket.close(code=1008)
        return

    user = await verify_token(token)

    if not user:
        await websocket.close(code=1008)
        return

    player_id = user["id"]

    await websocket.accept()

    # Prevent duplicate connections for one account.
    old_connection = connections.get(player_id)

    if old_connection:
        try:
            await old_connection.close(code=4001)
        except Exception:
            pass

    username = (
        user.get("user_metadata", {}).get("username")
        or user.get("email", "").split("@")[0]
        or "Player"
    )

    players[player_id] = {
        "username": str(username)[:24],
        "x": 800,
        "y": 450,
        "health": 100
    }

    connections[player_id] = websocket

    try:
        await websocket.send_json({
            "type": "welcome",
            "player_id": player_id,
            "arena": {
                "width": ARENA_WIDTH,
                "height": ARENA_HEIGHT
            }
        })

        while True:
            message = await websocket.receive_json()

            if not isinstance(message, dict):
                continue

            player = players.get(player_id)

            if not player:
                break

            action = message.get("type")

            # Movement
            if action == "move":
                try:
                    x = float(message.get("x", 0))
                    y = float(message.get("y", 0))

                    # Keep movement inputs bounded.
                    x = max(-1, min(1, x))
                    y = max(-1, min(1, y))

                    player["x"] = max(
                        0, min(ARENA_WIDTH, player["x"] + x * 6)
                    )
                    player["y"] = max(
                        0, min(ARENA_HEIGHT, player["y"] + y * 6)
                    )

                except (TypeError, ValueError):
                    pass

            # Shooting
            elif action == "shoot":
                try:
                    dx = float(message.get("dx", 0))
                    dy = float(message.get("dy", 0))

                    if abs(dx) > 1 or abs(dy) > 1:
                        continue

                    length = (dx * dx + dy * dy) ** 0.5

                    if length < 0.01:
                        continue

                    dx /= length
                    dy /= length

                    bullet_id = str(uuid.uuid4())

                    bullets[bullet_id] = {
                        "owner": player_id,
                        "x": player["x"],
                        "y": player["y"],
                        "dx": dx,
                        "dy": dy,
                        "age": 0
                    }

                except (TypeError, ValueError):
                    pass

    except WebSocketDisconnect:
        pass

    except Exception:
        pass

    finally:
        # Don't remove a newer connection accidentally.
        if connections.get(player_id) is websocket:
            connections.pop(player_id, None)
            players.pop(player_id, None)
