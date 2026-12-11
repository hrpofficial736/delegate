package scripts

/* take first job out of READY, get its score, and move that job to ACTIVE with a lease score.
KEYS = [TOKEN_BUCKET, "token_count", "last_refill_ms", ACTIVE, READY]
ARGV = [
	token_count,
	current_time,
	window_length,
	concurrent_job_limit,
	count,
	lease_time
]
*/
const WORKER_SCRIPT string = `

if redis.call('EXISTS', KEYS[1]) == 0 then
	redis.call('HSET', KEYS[1], KEYS[2], ARGV[1], KEYS[3], ARGV[2])
end

local token_count = tonumber(redis.call('HGET', KEYS[1], KEYS[2]))
local last_refill = tonumber(redis.call('HGET', KEYS[1], KEYS[3]))

local now = tonumber(ARGV[2])
local interval = tonumber(ARGV[3])

local added = math.floor((now - last_refill) / interval)

if added > 0 then
	token_count = math.min(tonumber(ARGV[1]), token_count + added)
	last_refill = last_refill + added * interval
	redis.call('HSET', KEYS[1], KEYS[2], token_count, KEYS[3], last_refill)
end

local count = redis.call('ZCARD', KEYS[4])

if count >= tonumber(ARGV[4]) then return "active_jobs_full" end

if token_count <= 0 then return "no_tokens_left" end

local popped_pair = redis.call('ZPOPMAX', KEYS[5], tonumber(ARGV[5]))

if #popped_pair == 0 then return nil end


redis.call('HSET', KEYS[1], KEYS[2], token_count - 1)

local job = popped_pair[1]

redis.call('ZADD', KEYS[4], tonumber(ARGV[6]), job)

return job

`

// take the job out of the ACTIVE, and push it back to READY/DLQ based on its retries count.
const WORKER_ERROR_HANDLER_SCRIPT string = `

redis.call('ZREM', KEYS[1], ARGV[1])

redis.call('ZADD', KEYS[2], ARGV[3], ARGV[2])

`
