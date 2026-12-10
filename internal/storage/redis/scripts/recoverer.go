package scripts

// get jobs from ACTIVE for which current_time >= lease_time,
// move them back to READY with their score and remove them from ACTIVE one by one.
const RECOVERER_SCRIPT string = `

local jobs = redis.call("ZRANGEBYSCORE", KEYS[1], "-inf", tonumber(ARGV[1]))

for _, job in ipairs(jobs) do
	local j = cjson.decode(job)
	local score = tonumber(j.priority)
	redis.call("ZADD", KEYS[2], score, job)
	redis.call("ZREM", KEYS[1], job)
end

`
