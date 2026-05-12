# Real-Time Game Leaderboard Service

A horizontally scalable leaderboard built with Redis sorted sets, 
consistent hash sharding, and async PostgreSQL persistence.

## Architecture

- **Redis sorted sets** — O(log N) rank queries and score updates
- **Consistent hash sharding** — 3 Redis nodes with 150 virtual nodes each
- **Write-back caching** — sub-ms writes to Redis, async flush to PostgreSQL
- **FastAPI** — async REST API with 5 endpoints

## Tech Stack

- Python 3.10+
- FastAPI + uvicorn
- aioredis
- asyncpg + PostgreSQL
- Consistent hashing (custom implementation)

## Setup

```bash
python3 -m venv venv
source venv/bin/activate
pip install fastapi uvicorn aioredis asyncpg

# Start Redis and PostgreSQL
sudo systemctl start redis
sudo systemctl start postgresql

# Run the service
uvicorn main:app --reload --port 8000
```

## Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | /score | Submit a score delta |
| GET | /leaderboard/{game_id} | Global top N players |
| GET | /rank/{game_id}/{player_id} | Player rank and score |
| GET | /around/{game_id}/{player_id} | Neighborhood view |
| DELETE | /score/{game_id}/{player_id} | Remove a player |

## Key Design Decisions

- **Consistent hashing over modulo sharding** — adding a node remaps ~25% 
  of keys instead of ~75%
- **Write-back over write-through** — accepts 5s data loss window in 
  exchange for sub-millisecond write latency
- **asyncio.gather for global leaderboard** — fans out to all shards 
  in parallel, total time = slowest shard not sum of all