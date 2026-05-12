import aioredis
from consistent_hash import ConsistentHashRing

# The 3 nodes your ring knows about
NODES = ["redis-0:6379", "redis-1:6379", "redis-2:6379"]

# For local dev, all 3 point to localhost:6379
# In prod, each would be a different host
NODE_URLS = {
    "redis-0:6379": "redis://localhost:6379",
    "redis-1:6379": "redis://localhost:6379",
    "redis-2:6379": "redis://localhost:6379",
}

class ShardedRedisClient:
    def __init__(self):
        self.ring = ConsistentHashRing(NODES, vnodes=150)
        self.pools: dict[str, aioredis.Redis] = {}

    async def connect(self):
        for node, url in NODE_URLS.items():
            self.pools[node] = await aioredis.from_url(url, decode_responses=True)
        print(f"Connected to {len(self.pools)} Redis shards")

    async def close(self):
        for pool in self.pools.values():
            await pool.close()

    def _get_pool(self, player_id: str) -> aioredis.Redis:
        node = self.ring.get_node(player_id)
        return self.pools[node]
    
    async def add_score(self, game_id: str, player_id: str, score: float) -> float:
        pool = self._get_pool(player_id)
        await pool.zadd(f"lb:{game_id}", {player_id: score})
        return score

    async def increment_score(self, game_id: str, player_id: str, delta: float) -> float:
        pool = self._get_pool(player_id)
        new_score = await pool.zincrby(f"lb:{game_id}", delta, player_id)
        return float(new_score)

    async def get_score(self, game_id: str, player_id: str) -> float | None:
        pool = self._get_pool(player_id)
        score = await pool.zscore(f"lb:{game_id}", player_id)
        return float(score) if score is not None else None

    async def get_rank(self, game_id: str, player_id: str) -> int | None:
        pool = self._get_pool(player_id)
        rank = await pool.zrevrank(f"lb:{game_id}", player_id)
        return rank  # 0-indexed, None if not found

    async def remove_player(self, game_id: str, player_id: str) -> bool:
        pool = self._get_pool(player_id)
        removed = await pool.zrem(f"lb:{game_id}", player_id)
        return bool(removed)
    
    async def get_top_n(self, game_id: str, n: int = 10) -> list[dict]:
        # Query all shards in parallel
        import asyncio
        tasks = [
            pool.zrevrange(f"lb:{game_id}", 0, n - 1, withscores=True)
            for pool in self.pools.values()
        ]
        results = await asyncio.gather(*tasks)

        # Merge all shard results into one list
        merged = []
        for shard_result in results:
            for player, score in shard_result:
                merged.append((player, float(score)))

        # Sort merged results and take top N
        merged.sort(key=lambda x: x[1], reverse=True)
        top = merged[:n]

        return [
            {"rank": i + 1, "player": player, "score": score}
            for i, (player, score) in enumerate(top)
        ]