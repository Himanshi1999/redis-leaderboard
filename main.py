import asyncio
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from redis_client import ShardedRedisClient
from db import db
from flush_worker import dirty_queue, flush_worker, restore_from_db

class ScoreEvent(BaseModel):
    player_id: str
    game_id:   str
    delta:     float        # points to ADD, not the total score

class ScoreSet(BaseModel):
    player_id: str
    game_id:   str
    score:     float        # set an absolute score
    
redis_client = ShardedRedisClient()

@asynccontextmanager
async def lifespan(app: FastAPI):
    # STARTUP — runs before first request
    await redis_client.connect()
    await db.connect()
    await restore_from_db(redis_client, "game1")  

    # Start flush worker as background task
    flush_task = asyncio.create_task(flush_worker())
    print("Service ready")

    yield                   # app runs here, serving requests

    # SHUTDOWN — runs when server stops
    flush_task.cancel()
    await redis_client.close()
    await db.close()
    print("Service shut down cleanly")

app = FastAPI(lifespan=lifespan)


@app.post("/score", status_code=202)
async def submit_score(event: ScoreEvent):
    # Update Redis instantly
    new_score = await redis_client.increment_score(
        event.game_id, event.player_id, event.delta
    )
    # Queue for async persistence
    await dirty_queue.put((event.player_id, event.game_id, new_score))

    return {
        "player_id": event.player_id,
        "new_score": new_score,
        "persisted": False      # honest — not in DB yet, queued for flush
    }

@app.get("/leaderboard/{game_id}")
async def get_leaderboard(game_id: str, limit: int = 10):
    if limit > 100:
        raise HTTPException(400, "limit cannot exceed 100")

    top = await redis_client.get_top_n(game_id, limit)
    return {"game_id": game_id, "leaderboard": top}

@app.get("/rank/{game_id}/{player_id}")
async def get_rank(game_id: str, player_id: str):
    rank  = await redis_client.get_rank(game_id, player_id)
    score = await redis_client.get_score(game_id, player_id)

    if rank is None:
        raise HTTPException(404, f"Player '{player_id}' not found")

    return {
        "player_id": player_id,
        "rank":      rank + 1,    # convert 0-indexed to 1-indexed
        "score":     score
    }

@app.get("/around/{game_id}/{player_id}")
async def get_around(game_id: str, player_id: str, window: int = 5):
    rank = await redis_client.get_rank(game_id, player_id)
    if rank is None:
        raise HTTPException(404, f"Player '{player_id}' not found")

    # Get players ranked window above and below
    top_n = await redis_client.get_top_n(game_id, rank + window + 1)
    start = max(0, rank - window)
    neighborhood = top_n[start:]

    return {
        "player_id":    player_id,
        "your_rank":    rank + 1,
        "neighborhood": [
            {**entry, "is_you": entry["player"] == player_id}
            for entry in neighborhood
        ]
    }

@app.delete("/score/{game_id}/{player_id}", status_code=204)
async def remove_player(game_id: str, player_id: str):
    removed = await redis_client.remove_player(game_id, player_id)
    if not removed:
        raise HTTPException(404, f"Player '{player_id}' not found")

    # Delete from DB immediately — don't wait for flush
    async with db.pool.acquire() as conn:
        await conn.execute(
            "DELETE FROM scores WHERE player_id=$1 AND game_id=$2",
            player_id, game_id
        )

@app.get("/health")
async def health():
    return {"status": "ok", "queue_depth": dirty_queue.qsize()}