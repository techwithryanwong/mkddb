package kv

// Skiplist-backed sorted set storage with O(log N) insertion, deletion, rank
// and range queries. A hash dictionary provides O(1) member -> score lookups.

const (
	zslMaxLevel = 32
)

type skipLevel struct {
	forward *skipNode
	span    int
}

type skipNode struct {
	member   string
	score    float64
	backward *skipNode
	level    []skipLevel
}

type skiplist struct {
	head    *skipNode
	tail    *skipNode
	length  int
	level   int
	rngSeed uint64
}

func newSkiplist(seed uint64) *skiplist {
	head := &skipNode{level: make([]skipLevel, zslMaxLevel)}
	return &skiplist{head: head, level: 1, rngSeed: seed ^ 0x9e3779b97f4a7c15}
}

func (sl *skiplist) nextRandom() uint64 {
	x := sl.rngSeed
	if x == 0 {
		x = 0x2545f4914f6cdd1d
	}
	x ^= x << 13
	x ^= x >> 7
	x ^= x << 17
	sl.rngSeed = x
	return x
}

func (sl *skiplist) randomLevel() int {
	lvl := 1
	r := sl.nextRandom()
	for (r&3) == 0 && lvl < zslMaxLevel {
		lvl++
		r >>= 2
	}
	return lvl
}

func skipLess(aMember string, aScore float64, bMember string, bScore float64) bool {
	if aScore != bScore {
		return aScore < bScore
	}
	return aMember < bMember
}

func (sl *skiplist) insert(member string, score float64) {
	var update [zslMaxLevel]*skipNode
	var rank [zslMaxLevel]int
	x := sl.head
	for i := sl.level - 1; i >= 0; i-- {
		if i == sl.level-1 {
			rank[i] = 0
		} else {
			rank[i] = rank[i+1]
		}
		for x.level[i].forward != nil && skipLess(x.level[i].forward.member, x.level[i].forward.score, member, score) {
			rank[i] += x.level[i].span
			x = x.level[i].forward
		}
		update[i] = x
	}
	lvl := sl.randomLevel()
	if lvl > sl.level {
		for i := sl.level; i < lvl; i++ {
			rank[i] = 0
			update[i] = sl.head
			update[i].level[i].span = sl.length
			sl.level = lvl
		}
	}
	node := &skipNode{member: member, score: score, level: make([]skipLevel, lvl)}
	for i := 0; i < lvl; i++ {
		node.level[i].forward = update[i].level[i].forward
		update[i].level[i].forward = node
		node.level[i].span = update[i].level[i].span - (rank[0] - rank[i])
		update[i].level[i].span = (rank[0] - rank[i]) + 1
	}
	for i := lvl; i < sl.level; i++ {
		update[i].level[i].span++
	}
	if update[0] != sl.head {
		node.backward = update[0]
	}
	if node.level[0].forward != nil {
		node.level[0].forward.backward = node
	} else {
		sl.tail = node
	}
	sl.length++
}

func (sl *skiplist) delete(member string, score float64) bool {
	var update [zslMaxLevel]*skipNode
	x := sl.head
	for i := sl.level - 1; i >= 0; i-- {
		for x.level[i].forward != nil && skipLess(x.level[i].forward.member, x.level[i].forward.score, member, score) {
			x = x.level[i].forward
		}
		update[i] = x
	}
	x = x.level[0].forward
	if x == nil || x.member != member || x.score != score {
		return false
	}
	for i := 0; i < sl.level; i++ {
		if update[i].level[i].forward == x {
			update[i].level[i].span += x.level[i].span - 1
			update[i].level[i].forward = x.level[i].forward
		} else if update[i].level[i].forward != nil {
			update[i].level[i].span--
		}
	}
	if x.level[0].forward != nil {
		x.level[0].forward.backward = x.backward
	} else {
		sl.tail = x.backward
	}
	for sl.level > 1 && sl.head.level[sl.level-1].forward == nil {
		sl.level--
	}
	sl.length--
	return true
}

func (sl *skiplist) rank(member string, score float64) (int, bool) {
	x := sl.head
	rank := 0
	for i := sl.level - 1; i >= 0; i-- {
		for x.level[i].forward != nil && (x.level[i].forward.score < score || (x.level[i].forward.score == score && x.level[i].forward.member <= member)) {
			rank += x.level[i].span
			x = x.level[i].forward
		}
	}
	if x != sl.head && x.member == member && x.score == score {
		return rank - 1, true
	}
	return 0, false
}

func (sl *skiplist) nodeByRank(rank int) *skipNode {
	if rank < 0 || rank >= sl.length {
		return nil
	}
	target := rank + 1
	x := sl.head
	for i := sl.level - 1; i >= 0; i-- {
		for x.level[i].forward != nil && x.level[i].span <= target {
			target -= x.level[i].span
			x = x.level[i].forward
		}
	}
	if target == 0 {
		return x
	}
	return nil
}

func (sl *skiplist) rangeByRank(start, stop int64, rev bool) []ZItem {
	n := int64(sl.length)
	if start < 0 {
		start += n
	}
	if stop < 0 {
		stop += n
	}
	if start < 0 {
		start = 0
	}
	if stop >= n {
		stop = n - 1
	}
	if start > stop || start >= n || stop < 0 {
		return nil
	}
	count := int(stop - start + 1)
	out := make([]ZItem, 0, count)
	var node *skipNode
	if rev {
		rank := int(n - 1 - start)
		node = sl.nodeByRank(rank)
		for node != nil && len(out) < count {
			out = append(out, ZItem{Member: node.member, Score: node.score})
			node = node.backward
		}
	} else {
		node = sl.nodeByRank(int(start))
		for node != nil && len(out) < count {
			out = append(out, ZItem{Member: node.member, Score: node.score})
			node = node.level[0].forward
		}
	}
	return out
}

func (sl *skiplist) allItems() []ZItem {
	out := make([]ZItem, 0, sl.length)
	for x := sl.head.level[0].forward; x != nil; x = x.level[0].forward {
		out = append(out, ZItem{Member: x.member, Score: x.score})
	}
	return out
}

func (sl *skiplist) countRange(min, max float64) int64 {
	// Seek first node with score >= min by score (member tie irrelevant at lower bound).
	x := sl.head
	for i := sl.level - 1; i >= 0; i-- {
		for x.level[i].forward != nil && x.level[i].forward.score < min {
			x = x.level[i].forward
		}
	}
	x = x.level[0].forward
	var n int64
	for x != nil && x.score <= max {
		if x.score >= min {
			n++
		}
		x = x.level[0].forward
	}
	return n
}

// ZSet is a sorted set stored as a skip list plus a member dictionary.
type ZSet struct {
	dict incHashMap[float64]
	skip *skiplist
}

func newZSet() *ZSet {
	return &ZSet{skip: newSkiplist(1)}
}

func (z *ZSet) Len() int {
	if z == nil {
		return 0
	}
	return z.dict.Len()
}

func (z *ZSet) Get(member string) (float64, bool) {
	if z == nil {
		return 0, false
	}
	return z.dict.Get(member)
}

// Put inserts or updates a member, returning the previous value if it existed.
func (z *ZSet) Put(member string, score float64) (existed bool, old float64) {
	if z.skip == nil {
		z.skip = newSkiplist(uint64(len(member)) + 1)
	}
	old, existed = z.dict.Set(member, score)
	if existed {
		if old == score {
			return true, old
		}
		z.skip.delete(member, old)
	}
	z.skip.insert(member, score)
	return existed, old
}

func (z *ZSet) Delete(member string) bool {
	if z == nil {
		return false
	}
	old, ok := z.dict.Delete(member)
	if !ok {
		return false
	}
	if z.skip != nil {
		z.skip.delete(member, old)
	}
	return true
}

func (z *ZSet) Clone() *ZSet {
	if z == nil {
		return nil
	}
	cp := newZSet()
	if z.skip != nil {
		cp.skip.rngSeed = z.skip.rngSeed
	}
	for x := z.skip.head.level[0].forward; x != nil; x = x.level[0].forward {
		cp.Put(x.member, x.score)
	}
	return cp
}

func (z *ZSet) Items() []ZItem {
	if z == nil || z.skip == nil {
		return nil
	}
	return z.skip.allItems()
}

func (z *ZSet) RangeByRank(start, stop int64, rev bool) []ZItem {
	if z == nil || z.skip == nil {
		return nil
	}
	return z.skip.rangeByRank(start, stop, rev)
}

func (z *ZSet) Rank(member string, rev bool) (int64, bool) {
	if z == nil || z.skip == nil {
		return 0, false
	}
	sc, ok := z.dict.Get(member)
	if !ok {
		return 0, false
	}
	rank, found := z.skip.rank(member, sc)
	if !found {
		return 0, false
	}
	if rev {
		rank = z.Len() - 1 - rank
	}
	return int64(rank), true
}

func (z *ZSet) Count(min, max float64) int64 {
	if z == nil || z.skip == nil {
		return 0
	}
	return z.skip.countRange(min, max)
}

func (z *ZSet) membersUnsorted() []string {
	out := make([]string, 0, z.dict.Len())
	z.dict.ForEach(func(m string, _ float64) bool {
		out = append(out, m)
		return true
	})
	return out
}
