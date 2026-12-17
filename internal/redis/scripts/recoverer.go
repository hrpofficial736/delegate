package scripts

// get jobs from ACTIVE for which current_time >= lease_time,
// move them back to READY with their score and remove them from ACTIVE one by one.
const RECOVERER_SCRIPT string = `

local jobs = redis.call("ZRANGEBYSCORE", KEYS[4], "-inf", tonumber(ARGV[2]))
local no_of_jobs = 0
local jobsInReady = redis.call('ZCARD', KEYS[1])
local jobsInDelayed = redis.call('ZCARD', KEYS[2])
local jobsInScheduled = redis.call('ZCARD', KEYS[3])
for _, job in ipairs(jobs) do
	
	local count = jobsInReady + jobsInDelayed + jobsInScheduled
	
	if count >= tonumber(ARGV[1]) then return "full" end
	local j = cjson.decode(job)
	local score = tonumber(j.priority)
	redis.call("ZADD", KEYS[1], score, job)
	redis.call("ZREM", KEYS[4], job)
	no_of_jobs = no_of_jobs + 1
end

return no_of_jobs
`
