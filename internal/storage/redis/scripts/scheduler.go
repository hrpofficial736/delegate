package scripts

// get all the jobs from SCHEDULES for which current_time >= scheduled_time, copy them to READY and update the scores of all these jobs in SCHEDULES.
const CRON_JOBS_SCHEDULER_SCRIPT string = `

local jobs = redis.call("ZRANGEBYSCORE", KEYS[1], "-inf", tonumber(ARGV[1]))

for _, job in ipairs(jobs) do
	local j = cjson.decode(job)
	local score = tonumber(j.priority)
	redis.call("ZADD", KEYS[2], score, job)

	local increment = tonumber(j.every)
	redis.call("ZINCRBY", KEYS[1], increment, job)
end

`

// take out all the jobs from DELAYED for which current_time >= scheduled_time and move them to READY with their assigned priority.
const DELAYED_JOBS_SCHEDULER_SCRIPT string = `

local jobs = redis.call("ZRANGEBYSCORE", KEYS[1], "-inf", tonumber(ARGV[1]))

for _, job in ipairs(jobs) do
	local j = cjson.decode(job)
	local score = tonumber(j.priority)
	redis.call("ZADD", KEYS[2], score, job)
	redis.call("ZREM", KEYS[1], job)
end

`
