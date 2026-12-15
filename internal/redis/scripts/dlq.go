package scripts

// get the job from DLQ.
const DLQ_SCRIPT string = `

local jobs = redis.call('ZRANGE', KEYS[1], tonumber(ARGV[1]), tonumber(ARGV[2]))

if #jobs == 0 then return nil end

return jobs[1]
`
