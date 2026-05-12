import asyncio
from db import db
from redis_client import ShardedRedisClient

dirty_queue: asyncio.Queue = asyncio.Queue()

async def flush_worker():
    print("Flush worker started — flushing every 5 seconds")
    while True:
        await asyncio.sleep(5)          # wait 5 seconds, non-blocking

        # Drain everything currently in the queue
        batch = {}
        while not dirty_queue.empty():
            player_id, game_id, score = dirty_queue.get_nowait()
            # last write wins — if alice scored twice in 5 seconds
            # we only care about her latest score
            batch[(player_id, game_id)] = score

        if not batch:
            continue                    # nothing dirty, go back to sleep

        # Convert to list of tuples for executemany
        entries = [
            (player_id, game_id, score)
            for (player_id, game_id), score in batch.items()
        ]

        try:
            await db.upsert_scores(entries)
        except Exception as e:
            print(f"Flush failed: {e} — will retry next cycle")
            # put failed entries back in queue
            for entry in entries:
                await dirty_queue.put(entry)

async def restore_from_db(redis_client: ShardedRedisClient, game_id: str):
    """
    Called on startup — if Redis is empty (just restarted),
    reload all scores from PostgreSQL back into sorted sets
    """
    print(f"Restoring scores for {game_id} from PostgreSQL...")
    scores = await db.get_all_scores(game_id)

    if not scores:
        print("No scores found in DB — starting fresh")
        return

    for row in scores:
        await redis_client.add_score(game_id, row["player_id"], row["score"])

    print(f"Restored {len(scores)} players into Redis")
    