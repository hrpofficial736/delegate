package scripts

// take first job out of READY, get its score, and move that job to ACTIVE with a lease score.
const WORKER_SCRIPT string = `

local popped_pair = redis.call('ZPOPMAX', KEYS[1], tonumber(ARGV[1]))

if #popped_pair == 0 then return nil end

local job = popped_pair[1]

redis.call('ZADD', KEYS[2], tonumber(ARGV[2]), job)

return job

`
