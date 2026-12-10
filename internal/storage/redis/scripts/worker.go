package scripts

// take first job out of READY, get its score, and move that job to ACTIVE with a lease score.
const WORKER_SCRIPT string = `

local popped_pair = redis.call('ZPOPMAX', KEYS[1], tonumber(ARGV[1]))

if #popped_pair == 0 then return nil end

local job = popped_pair[1]

redis.call('ZADD', KEYS[2], tonumber(ARGV[2]), job)

return job

`

// take the job out of the ACTIVE, and push it back to READY/DLQ based on its retries count.
const WORKER_ERROR_HANDLER_SCRIPT string = `

redis.call('ZREM', KEYS[1], ARGV[1])

redis.call('ZADD', KEYS[2], ARGV[3], ARGV[2])

`
