package scripts

// checks queue length and inserts job into the right queue.
// KEYS = [READY, DELAYED, SCHEDULED, SELECTED_QUEUE]
// ARGV = [QUEUE_LIMIT, SCORE, JOB_METADATA_IN_STRING]
const ENQUEUE_SCRIPT string = `

local jobsInReady = redis.call('ZCARD', KEYS[1])
local jobsInDelayed = redis.call('ZCARD', KEYS[2])
local jobsInScheduled = redis.call('ZCARD', KEYS[3])

local count = jobsInReady + jobsInDelayed + jobsInScheduled

if count >= tonumber(ARGV[1]) then return "full" end

redis.call('ZADD', KEYS[4], ARGV[2], tostring(ARGV[3]))
`