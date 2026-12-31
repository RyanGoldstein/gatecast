-- gatecast topic leadership (docs/LEADERSHIP.md): ONE script, loaded by both
-- runtimes (Rust: `gatecast_core::leadership::LEADERSHIP_LUA`; TypeScript:
-- `leadership.ts`, from the npm package's dist/leadership.lua). It runs the
-- same steps as the pure state machine (`leadership-rules.ts` boardJoin,
-- boardLeave, boardReap, boardRead; Rust `Board`), and the live tests replay
-- test/fixtures/leadership.json against it.
--
-- KEYS[1] members: sorted set, connection id -> join number
-- KEYS[2] details: hash, connection id -> JSON { c, p?, e, i, j, h? }
-- KEYS[3] state:   hash, seq (last join number), term, leader (JSON { c, p? } or "")
-- KEYS[4] topic state: hash, data (base64), covers, term, keep (ms), until (ms, once nobody is left)
-- All four share the `{<topic>}` hash tag, so a cluster keeps them in one slot.
--
-- ARGV[1] the step: join | leave | reap | read | instances | state | getstate
-- ARGV[2] now (ms, the caller's clock: grace and the state's keep)
-- ARGV[3] how long the keys live untouched (ms)
-- join:  ARGV[4] connection id, ARGV[5] principal ("" none), ARGV[6] eligible ("1" | "0"), ARGV[7] instance tag
-- leave: ARGV[4] connection id, ARGV[5] held until (ms, "" none)
-- reap:  ARGV[4..] the tags of instances that are gone
-- state: ARGV[4] connection id, ARGV[5] its term, ARGV[6] covers, ARGV[7] data (base64), ARGV[8] keep (ms)
--
-- join, leave, reap and read answer JSON { changed, term, leader? }; `instances`
-- the JSON list of the instance tags holding members; `state` { ok, term,
-- leader? }; `getstate` { data, covers, term } or null.

local step, now, ttl = ARGV[1], tonumber(ARGV[2]), tonumber(ARGV[3])
local MEMBERS, DETAILS, STATE, TOPIC_STATE = KEYS[1], KEYS[2], KEYS[3], KEYS[4]

local function whole(n)
  return string.format('%.0f', n)
end

-- The topic state after a step: with members it stays (any countdown stops,
-- and it lives at least as long as its keep); with none it is dropped, or kept
-- for its keep from the moment the last one left. A countdown that ran out
-- drops it. Answers how long the leader state must live to outlast it.
local function settle_state()
  if redis.call('EXISTS', TOPIC_STATE) == 0 then return ttl end
  local untilv = tonumber(redis.call('HGET', TOPIC_STATE, 'until') or '')
  if untilv and untilv <= now then
    redis.call('DEL', TOPIC_STATE)
    return ttl
  end
  local keep = tonumber(redis.call('HGET', TOPIC_STATE, 'keep') or '0') or 0
  if redis.call('ZCARD', MEMBERS) > 0 then
    if untilv then redis.call('HDEL', TOPIC_STATE, 'until') end
    redis.call('PEXPIRE', TOPIC_STATE, math.max(ttl, keep))
    return math.max(ttl, keep)
  end
  if keep <= 0 then
    redis.call('DEL', TOPIC_STATE)
    return ttl
  end
  if not untilv then
    untilv = now + keep
    redis.call('HSET', TOPIC_STATE, 'until', whole(untilv))
  end
  local left = math.max(1, untilv - now)
  redis.call('PEXPIRE', TOPIC_STATE, left)
  -- The leader state (its term) outlives a kept state, so terms keep rising.
  return math.max(ttl, left)
end

local function details(id)
  local raw = redis.call('HGET', DETAILS, id)
  if raw then return cjson.decode(raw) end
  return nil
end

local function stored_leader()
  local raw = redis.call('HGET', STATE, 'leader')
  if raw and raw ~= '' then return cjson.decode(raw) end
  return nil
end

local function answer(changed, term, leader)
  local out = { changed = changed, term = term }
  if leader then out.leader = leader end
  return cjson.encode(out)
end

-- Who leads now; bump the term when that changed; keep the keys alive.
local function settle()
  local next = nil
  for _, id in ipairs(redis.call('ZRANGE', MEMBERS, 0, -1)) do
    local m = details(id)
    if m and m.e == true and (m.h == nil or m.h > now) then next = m; break end
  end
  local current = stored_leader()
  local term = tonumber(redis.call('HGET', STATE, 'term') or '0')
  local changed = (next and next.c or nil) ~= (current and current.c or nil)
  if changed then
    term = redis.call('HINCRBY', STATE, 'term', 1)
    if next then
      current = { c = next.c }
      if next.p then current.p = next.p end
      redis.call('HSET', STATE, 'leader', cjson.encode(current))
    else
      current = nil
      redis.call('HSET', STATE, 'leader', '')
    end
  end
  if redis.call('ZCARD', MEMBERS) == 0 then
    redis.call('DEL', MEMBERS, DETAILS)
  else
    redis.call('PEXPIRE', MEMBERS, ttl)
    redis.call('PEXPIRE', DETAILS, ttl)
  end
  redis.call('PEXPIRE', STATE, settle_state())
  return answer(changed, term, current)
end

if step == 'join' then
  local c, p, i = ARGV[4], ARGV[5], ARGV[7]
  local m = { c = c, e = ARGV[6] == '1', i = i }
  if p ~= '' then m.p = p end
  local score = redis.call('ZSCORE', MEMBERS, c)
  if score then
    m.j = tonumber(score)
  else
    if p ~= '' then
      -- Reclaim a held place of the same principal's, the first in order.
      for _, id in ipairs(redis.call('ZRANGE', MEMBERS, 0, -1)) do
        local held = details(id)
        if held and held.h ~= nil and held.h > now and held.p == p then
          m.j = held.j
          redis.call('ZREM', MEMBERS, id)
          redis.call('HDEL', DETAILS, id)
          break
        end
      end
    end
    if m.j == nil then m.j = redis.call('HINCRBY', STATE, 'seq', 1) end
  end
  redis.call('ZADD', MEMBERS, m.j, c)
  redis.call('HSET', DETAILS, c, cjson.encode(m))
  return settle()
elseif step == 'leave' then
  local c, hold = ARGV[4], tonumber(ARGV[5])
  local m = details(c)
  if m then
    local leader = stored_leader()
    if hold and hold > now and leader and leader.c == c and m.p then
      m.h = hold
      redis.call('HSET', DETAILS, c, cjson.encode(m))
    else
      redis.call('ZREM', MEMBERS, c)
      redis.call('HDEL', DETAILS, c)
    end
  end
  return settle()
elseif step == 'reap' then
  local dead = {}
  for k = 4, #ARGV do dead[ARGV[k]] = true end
  for _, id in ipairs(redis.call('ZRANGE', MEMBERS, 0, -1)) do
    local m = details(id)
    if not m or dead[m.i] or (m.h ~= nil and m.h <= now) then
      redis.call('ZREM', MEMBERS, id)
      redis.call('HDEL', DETAILS, id)
    end
  end
  return settle()
elseif step == 'read' then
  return answer(false, tonumber(redis.call('HGET', STATE, 'term') or '0'), stored_leader())
elseif step == 'instances' then
  local seen, list = {}, {}
  for _, id in ipairs(redis.call('ZRANGE', MEMBERS, 0, -1)) do
    local m = details(id)
    if m and not seen[m.i] then seen[m.i] = true; list[#list + 1] = m.i end
  end
  if #list == 0 then return '[]' end
  return cjson.encode(list)
elseif step == 'state' then
  -- Fencing: only the current leader, naming its current term.
  settle_state()
  local c, t = ARGV[4], tonumber(ARGV[5])
  local leader = stored_leader()
  local term = tonumber(redis.call('HGET', STATE, 'term') or '0')
  if not leader or leader.c ~= c or term ~= t then
    local out = { ok = false, term = term }
    if leader then out.leader = leader end
    return cjson.encode(out)
  end
  redis.call('DEL', TOPIC_STATE)
  redis.call('HSET', TOPIC_STATE, 'data', ARGV[7], 'covers', ARGV[6], 'term', whole(term), 'keep', whole(tonumber(ARGV[8]) or 0))
  redis.call('PEXPIRE', STATE, settle_state())
  return cjson.encode({ ok = true, term = term })
elseif step == 'getstate' then
  settle_state()
  if redis.call('EXISTS', TOPIC_STATE) == 0 then return 'null' end
  local got = redis.call('HMGET', TOPIC_STATE, 'data', 'covers', 'term')
  return cjson.encode({ data = got[1], covers = got[2], term = tonumber(got[3]) })
end
return redis.error_reply('gatecast leadership: unknown step ' .. tostring(step))
