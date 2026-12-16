package scripts

const TEST_SCRIPT string = `
redis.call('SET', KEYS[1], ARGV[1])

local value = redis.call('GET', KEYS[1])

return value
`
