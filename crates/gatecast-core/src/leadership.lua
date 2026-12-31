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
-- All three share the `{<topic>}` hash tag, so a cluster keeps them in one slot.
--
-- ARGV[1] the step: join | leave | reap | read | instances
-- ARGV[2] now (ms, the caller's clock: grace only)
-- ARGV[3] how long the keys live untouched (ms)
-- join:  ARGV[4] connection id, ARGV[5] principal ("" none), ARGV[6] eligible ("1" | "0"), ARGV[7] instance tag
-- leave: ARGV[4] connection id, ARGV[5] held until (ms, "" none)
-- reap:  ARGV[4..] the tags of instances that are gone
--
-- Every step but `instances` answers JSON { changed, term, leader? }; `instances`
-- answers the JSON list of the instance tags holding members.

local step, now, ttl = ARGV[1], tonumber(ARGV[2]), tonumber(ARGV[3])
local MEMBERS, DETAILS, STATE = KEYS[1], KEYS[2], KEYS[3]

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
  redis.call('PEXPIRE', STATE, ttl)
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
end
return redis.error_reply('gatecast leadership: unknown step ' .. tostring(step))
