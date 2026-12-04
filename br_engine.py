MAX_CONCURRENT_MATCHES = 4
_bot_state = None
_cache = {}
TEAM_SIZE = 4
TEAM_BOTS = 4
def set_bot_state(st):
    global _bot_state
    _bot_state = st
def cache_get(k): return _cache.get(str(k))
def cache_set(k, v): _cache[str(k)] = v
def cache_invalidate(k): _cache.pop(str(k), None)
async def join_clan(token, clan_id, region_hint="BD", server_url=None): return False, ""
async def process_account_uid_pass(uid, pwd, region_override=None, region_hint=None): return None
async def refresh_account_profile(acc): return None
async def account_loop_guest(uid, pwd, region_override=None, clan_override=None, group_id="default"):
    import asyncio
    while True:
        await asyncio.sleep(30)
