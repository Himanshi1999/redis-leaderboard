import asyncpg
import os

DB_CONFIG = {
    "host":     os.getenv("DB_HOST"),
    "port":     int(os.getenv("DB_PORT", 5432)),
    "database": os.getenv("DB_NAME"),
    "user":     os.getenv("DB_USER"),
    "password": os.getenv("DB_PASSWORD"),
}

class Database:
    def __init__(self):
        self.pool = None       # asyncpg connection pool, same concept as Redis pool

    async def connect(self):
        self.pool = await asyncpg.create_pool(
            **DB_CONFIG,
            min_size=2,        # keep at least 2 connections open always
            max_size=10        # never open more than 10 simultaneously
        )
        print("Connected to PostgreSQL")
        await self._create_tables()

    async def close(self):
        await self.pool.close()
        
    async def _create_tables(self):
        async with self.pool.acquire() as conn:
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS scores (
                    player_id   VARCHAR(100),
                    game_id     VARCHAR(100) NOT NULL,
                    score       BIGINT       NOT NULL DEFAULT 0,
                    updated_at  TIMESTAMP    DEFAULT NOW(),
                    PRIMARY KEY (player_id, game_id)
                )
            """)
            await conn.execute("""
                CREATE INDEX IF NOT EXISTS idx_scores_game_id 
                ON scores(game_id)
            """)
    
    async def upsert_scores(self, entries: list[tuple[str, str, float]]):
        """
        entries = list of (player_id, game_id, score)
        Uses INSERT ... ON CONFLICT to handle both new and existing players
        """
        if not entries:
            return

        async with self.pool.acquire() as conn:
            await conn.executemany("""
                INSERT INTO scores (player_id, game_id, score, updated_at)
                VALUES ($1, $2, $3, NOW())
                ON CONFLICT (player_id, game_id)
                DO UPDATE SET
                    score      = EXCLUDED.score,
                    updated_at = NOW()
            """, entries)

        print(f"Flushed {len(entries)} scores to PostgreSQL")
    
    async def get_all_scores(self, game_id: str) -> list[dict]:
        """Load all scores from DB back into Redis on startup"""
        async with self.pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT player_id, score
                FROM scores
                WHERE game_id = $1
                ORDER BY score DESC
            """, game_id)
        return [{"player_id": r["player_id"], "score": r["score"]} for r in rows]

    async def get_player_score(self, game_id: str, player_id: str) -> float | None:
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow("""
                SELECT score FROM scores
                WHERE game_id = $1 AND player_id = $2
            """, game_id, player_id)
        return float(row["score"]) if row else None

db = Database()