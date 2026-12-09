-- KEYS[1] -> asynq:{<qname>}:pending
-- KEYS[2] -> asynq:{<qname>}:paused
-- KEYS[3] -> asynq:{<qname>}:active
-- KEYS[4] -> asynq:{<qname>}:lease
-- ARGV[1] -> initial lease expiration unix time
-- ARGV[2] -> task key prefix
-- ARGV[3] -> max number of tasks to dequeue
--
-- Returns an array of encoded TaskMessages (empty if paused or empty).
local res = {}
if redis.call("EXISTS", KEYS[2]) == 0 then
	local max = tonumber(ARGV[3])
	for i = 1, max do
		local id = redis.call("RPOPLPUSH", KEYS[1], KEYS[3])
		if not id then
			break
		end
		local key = ARGV[2] .. id
		redis.call("HSET", key, "state", "active")
		redis.call("HDEL", key, "pending_since")
		redis.call("ZADD", KEYS[4], ARGV[1], id)
		local msg = redis.call("HGET", key, "msg")
		if msg then
			table.insert(res, msg)
		end
	end
end
return res
