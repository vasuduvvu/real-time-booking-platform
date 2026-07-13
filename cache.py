"""
Cache-aside (lazy loading) caching for slot availability reads, backed by
Redis, with explicit invalidation on writes.
"""

import json
import redis

r = redis.Redis(host="localhost", port=6379, db=1, decode_responses=True)

SAFETY_NET_TTL_SECONDS = 30


def _key(provider_id: int) -> str:
    return f"cache:provider_slots:{provider_id}"


def get_cached_slots(provider_id: int):
    raw = r.get(_key(provider_id))
    if raw is None:
        return None
    return json.loads(raw)


def set_cached_slots(provider_id: int, slots_data: list):
    r.set(_key(provider_id), json.dumps(slots_data, default=str), ex=SAFETY_NET_TTL_SECONDS)


def invalidate_slots_cache(provider_id: int):
    r.delete(_key(provider_id))
