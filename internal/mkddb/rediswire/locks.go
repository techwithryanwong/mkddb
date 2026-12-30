package rediswire

import (
	"sort"
	"strings"
)

// Sharded command execution locks: commands that touch one key hash to a
// per-shard lock (64-way striping), while multi-key/global/admin commands lock
// all shards in a fixed order to preserve atomicity and avoid deadlock.
const redisShardLockCount = 64

func redisKeyLockShard(key []byte) int {
	var h uint32 = 2166136261
	for _, b := range key {
		h ^= uint32(b)
		h *= 16777619
	}
	return int(h % redisShardLockCount)
}

func allRedisShards() []int {
	out := make([]int, redisShardLockCount)
	for i := range out {
		out[i] = i
	}
	return out
}

func uniqueShards(keys [][]byte) []int {
	seen := map[int]bool{}
	out := make([]int, 0, len(keys))
	for _, k := range keys {
		s := redisKeyLockShard(k)
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	sort.Ints(out)
	return out
}

func commandLockShards(args [][]byte) []int {
	if len(args) == 0 {
		return allRedisShards()
	}
	cmd := strings.ToUpper(string(args[0]))
	switch cmd {
	case "MGET", "DEL", "UNLINK", "EXISTS", "TOUCH":
		if len(args) <= 1 {
			return allRedisShards()
		}
		return uniqueShards(args[1:])
	case "MSET", "MSETNX":
		var keys [][]byte
		for i := 1; i+1 < len(args); i += 2 {
			keys = append(keys, args[i])
		}
		if len(keys) == 0 {
			return allRedisShards()
		}
		return uniqueShards(keys)
	case "BITOP":
		if len(args) >= 4 {
			return uniqueShards(args[2:])
		}
		return allRedisShards()
	case "PFCOUNT", "PFMERGE":
		if len(args) > 1 {
			return uniqueShards(args[1:])
		}
		return allRedisShards()
	case "RENAME", "RENAMENX", "COPY", "SMOVE", "RPOPLPUSH", "LMOVE":
		if len(args) >= 3 {
			return uniqueShards(args[1:3])
		}
		return allRedisShards()
	case "WATCH":
		if len(args) > 1 {
			return uniqueShards(args[1:])
		}
		return allRedisShards()
	case "CLUSTER":
		return nil
	case "PUBLISH", "SUBSCRIBE", "UNSUBSCRIBE", "PSUBSCRIBE", "PUNSUBSCRIBE",
		"MULTI", "EXEC", "DISCARD", "UNWATCH",
		"EVAL", "EVALSHA", "SCRIPT",
		"KEYS", "SCAN", "RANDOMKEY", "DBSIZE", "FLUSHDB", "FLUSHALL",
		"SAVE", "BGSAVE", "BGREWRITEAOF", "LASTSAVE", "INFO", "CONFIG", "CLIENT", "ACL", "COMMAND",
		"SYNC", "PSYNC", "REPLICAOF", "SLAVEOF", "ROLE", "READONLY", "READWRITE", "REPLCONF",
		"WAIT", "SELECT", "HELLO", "AUTH", "QUIT", "XREAD", "XREADGROUP", "XINFO",
		"SLOWLOG", "MONITOR",
		"BLPOP", "BRPOP", "BLMOVE", "BRPOPLPUSH", "BLMPOP", "BZPOPMIN", "BZPOPMAX", "BZMPOP",
		"LMPOP", "ZMPOP",
		"SUNION", "SINTER", "SDIFF", "SUNIONSTORE", "SINTERSTORE", "SDIFFSTORE",
		"ZUNIONSTORE", "ZINTERSTORE", "ZDIFFSTORE", "PUBSUB", "SINTERCARD",
		"SORT", "SORT_RO", "ZDIFF", "ZINTER", "ZUNION", "ZINTERCARD", "ZLEXCOUNT",
		"GEOSEARCHSTORE", "GEORADIUS", "GEORADIUS_RO", "GEORADIUSBYMEMBER", "GEORADIUSBYMEMBER_RO":
		return allRedisShards()
	case "ZRANGESTORE":
		if len(args) >= 3 {
			return uniqueShards(args[1:3])
		}
		return allRedisShards()
	default:
		if len(args) >= 2 {
			return []int{redisKeyLockShard(args[1])}
		}
		return allRedisShards()
	}
}

func (srv *Server) lockCommand(args [][]byte) func() {
	shards := commandLockShards(args)
	for _, sh := range shards {
		srv.shardLocks[sh].Lock()
	}
	return func() {
		for i := len(shards) - 1; i >= 0; i-- {
			srv.shardLocks[shards[i]].Unlock()
		}
	}
}
