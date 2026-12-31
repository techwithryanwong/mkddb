package index

import (
	"container/heap"
	"math"
	"sort"
)

// hi HNSW: the in-memory graph structure and search primitives for VectorIndex.
// Distances: L2 returns Euclidean distance; cosine returns 1-cosine similarity
// (vectors are normalized at insert); dot returns -dot product. Smaller is
// always closer so the generic min/max heaps order by ascending distance.

type hnswNode struct {
	doc     DocRef
	vec     []float32 // raw (normalized for cosine) when not quantized
	code    []int8    // SQ8 codes when quantized
	scale   float32   // SQ8 per-vector scale
	level   int
	links   [][]int32 // links[l] for level 0..level
	deleted bool
}

type distItem struct {
	idx  int32
	dist float32
}

type minDistHeap []distItem

func (h minDistHeap) Len() int           { return len(h) }
func (h minDistHeap) Less(i, j int) bool { return h[i].dist < h[j].dist }
func (h minDistHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *minDistHeap) Push(x any)        { *h = append(*h, x.(distItem)) }
func (h *minDistHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

type maxDistHeap []distItem

func (h maxDistHeap) Len() int           { return len(h) }
func (h maxDistHeap) Less(i, j int) bool { return h[i].dist > h[j].dist }
func (h maxDistHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *maxDistHeap) Push(x any)        { *h = append(*h, x.(distItem)) }
func (h *maxDistHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

type visitedSet struct {
	gen []uint32
	cur uint32
}

func (s *visitedSet) reset(n int) {
	if len(s.gen) < n {
		s.gen = make([]uint32, n)
		s.cur = 0
	}
	s.cur++
	if s.cur == 0 {
		clear(s.gen)
		s.cur = 1
	}
}

func (s *visitedSet) mark(idx int32) bool {
	if s.gen[idx] == s.cur {
		return false
	}
	s.gen[idx] = s.cur
	return true
}

func normalizeVector(vec []float32) []float32 {
	out := make([]float32, len(vec))
	var sum float64
	for _, v := range vec {
		sum += float64(v) * float64(v)
	}
	if sum == 0 {
		return out
	}
	inv := float32(1 / math.Sqrt(sum))
	for i, v := range vec {
		out[i] = v * inv
	}
	return out
}

func dot8(a, b []float32, dim int) float32 {
	var s0, s1, s2, s3, s4, s5, s6, s7 float32
	i := 0
	for ; i+7 < dim; i += 8 {
		s0 += a[i] * b[i]
		s1 += a[i+1] * b[i+1]
		s2 += a[i+2] * b[i+2]
		s3 += a[i+3] * b[i+3]
		s4 += a[i+4] * b[i+4]
		s5 += a[i+5] * b[i+5]
		s6 += a[i+6] * b[i+6]
		s7 += a[i+7] * b[i+7]
	}
	s := ((s0 + s1) + (s2 + s3)) + ((s4 + s5) + (s6 + s7))
	for ; i < dim; i++ {
		s += a[i] * b[i]
	}
	return s
}

func l2Sq8(a, b []float32, dim int) float32 {
	var s0, s1, s2, s3, s4, s5, s6, s7 float32
	i := 0
	for ; i+7 < dim; i += 8 {
		d0 := a[i] - b[i]
		d1 := a[i+1] - b[i+1]
		d2 := a[i+2] - b[i+2]
		d3 := a[i+3] - b[i+3]
		d4 := a[i+4] - b[i+4]
		d5 := a[i+5] - b[i+5]
		d6 := a[i+6] - b[i+6]
		d7 := a[i+7] - b[i+7]
		s0 += d0 * d0
		s1 += d1 * d1
		s2 += d2 * d2
		s3 += d3 * d3
		s4 += d4 * d4
		s5 += d5 * d5
		s6 += d6 * d6
		s7 += d7 * d7
	}
	s := ((s0 + s1) + (s2 + s3)) + ((s4 + s5) + (s6 + s7))
	for ; i < dim; i++ {
		d := a[i] - b[i]
		s += d * d
	}
	return s
}

// vecVecDistance returns the internal ordering distance. For MetricL2 this is
// the squared Euclidean distance (monotone with Euclidean); Search converts to
// Euclidean at the result boundary.
func vecVecDistance(a, b []float32, metric VectorMetric, dim int) float32 {
	switch metric {
	case MetricL2:
		return l2Sq8(a, b, dim)
	case MetricCosine:
		return 1 - dot8(a, b, dim)
	case MetricDot:
		return -dot8(a, b, dim)
	default:
		return float32(math.Inf(1))
	}
}

func codeVecDistance(code []int8, scale float32, b []float32, metric VectorMetric, dim int) float32 {
	switch metric {
	case MetricL2:
		var sum float32
		for i := 0; i < dim; i++ {
			d := float32(code[i])*scale - b[i]
			sum += d * d
		}
		return sum
	case MetricCosine:
		var dot float32
		for i := 0; i < dim; i++ {
			dot += (float32(code[i]) * scale) * b[i]
		}
		return 1 - dot
	case MetricDot:
		var dot float32
		for i := 0; i < dim; i++ {
			dot += (float32(code[i]) * scale) * b[i]
		}
		return -dot
	default:
		return float32(math.Inf(1))
	}
}

func codeCodeDistance(a []int8, sa float32, b []int8, sb float32, metric VectorMetric, dim int) float32 {
	switch metric {
	case MetricL2:
		var sum float32
		for i := 0; i < dim; i++ {
			d := float32(a[i])*sa - float32(b[i])*sb
			sum += d * d
		}
		return sum
	case MetricCosine:
		var dot float32
		for i := 0; i < dim; i++ {
			dot += (float32(a[i]) * sa) * (float32(b[i]) * sb)
		}
		return 1 - dot
	case MetricDot:
		var dot float32
		for i := 0; i < dim; i++ {
			dot += (float32(a[i]) * sa) * (float32(b[i]) * sb)
		}
		return -dot
	default:
		return float32(math.Inf(1))
	}
}

func splitmix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

// deterministicLevel derives the HNSW level from the document identity so a
// rebuild (or replay in another process) produces the same graph shape.
func deterministicLevel(docID, version uint64, mL float64) int {
	h := splitmix64(docID ^ (version * 0x9e3779b97f4a7c15))
	u := (float64(h>>11) + 1) / float64(uint64(1)<<53)
	level := int(-math.Log(u) * mL)
	if level < 0 {
		return 0
	}
	if level > 32 {
		return 32
	}
	return level
}

func (v *VectorIndex) nodeVecDist(a, b *hnswNode) float32 {
	if v.quant {
		return codeCodeDistance(a.code, a.scale, b.code, b.scale, v.metric, v.dim)
	}
	return vecVecDistance(a.vec, b.vec, v.metric, v.dim)
}

func (v *VectorIndex) queryDistNode(n *hnswNode, q []float32) float32 {
	if v.quant {
		return codeVecDistance(n.code, n.scale, q, v.metric, v.dim)
	}
	return vecVecDistance(n.vec, q, v.metric, v.dim)
}

func (v *VectorIndex) maxLinks(level int) int {
	if level == 0 {
		if 2*v.m < 4 {
			return 4
		}
		return 2 * v.m
	}
	return v.m
}

// searchLayer runs the HNSW best-first search on one layer. allow controls
// which nodes enter the result heap; disallowed nodes are still traversed so
// metadata-filtered searches do not disconnect the graph. The returned slice is
// sorted by ascending distance.
func (v *VectorIndex) searchLayer(ep int32, distTo func(int32) float32, ef int, level int, allow func(int32) bool, vis *visitedSet) []distItem {
	if ep < 0 || int(ep) >= len(v.nodes) || ef <= 0 {
		return nil
	}
	vis.reset(len(v.nodes))
	cands := make(minDistHeap, 0, ef*2)
	results := make(maxDistHeap, 0, ef+1)
	d0 := distTo(ep)
	vis.mark(ep)
	heap.Push(&cands, distItem{idx: ep, dist: d0})
	if allow == nil || allow(ep) {
		heap.Push(&results, distItem{idx: ep, dist: d0})
	}
	for cands.Len() > 0 {
		c := heap.Pop(&cands).(distItem)
		if results.Len() >= ef && c.dist > results[0].dist {
			break
		}
		for _, nb := range v.nodes[c.idx].links[level] {
			if int(nb) < 0 || int(nb) >= len(v.nodes) {
				continue
			}
			if !vis.mark(nb) {
				continue
			}
			d := distTo(nb)
			if results.Len() < ef || d < results[0].dist {
				heap.Push(&cands, distItem{idx: nb, dist: d})
				if allow == nil || allow(nb) {
					heap.Push(&results, distItem{idx: nb, dist: d})
					if results.Len() > ef {
						heap.Pop(&results)
					}
				}
			}
		}
	}
	out := make([]distItem, results.Len())
	for i := len(out) - 1; i >= 0; i-- {
		out[i] = heap.Pop(&results).(distItem)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].dist < out[j].dist })
	return out
}

func (v *VectorIndex) greedyDescendNode(ep int32, target *hnswNode, level int) int32 {
	cur := ep
	curDist := v.nodeVecDist(&v.nodes[cur], target)
	for {
		best := cur
		bestDist := curDist
		for _, nb := range v.nodes[cur].links[level] {
			if int(nb) < 0 || int(nb) >= len(v.nodes) {
				continue
			}
			d := v.nodeVecDist(&v.nodes[nb], target)
			if d < bestDist {
				best = nb
				bestDist = d
			}
		}
		if best == cur {
			return cur
		}
		cur = best
		curDist = bestDist
	}
}

func (v *VectorIndex) greedyDescendQuery(ep int32, q []float32, level int) int32 {
	cur := ep
	curDist := v.queryDistNode(&v.nodes[cur], q)
	for {
		best := cur
		bestDist := curDist
		for _, nb := range v.nodes[cur].links[level] {
			if int(nb) < 0 || int(nb) >= len(v.nodes) {
				continue
			}
			d := v.queryDistNode(&v.nodes[nb], q)
			if d < bestDist {
				best = nb
				bestDist = d
			}
		}
		if best == cur {
			return cur
		}
		cur = best
		curDist = bestDist
	}
}

// selectNeighbors applies the HNSW diversity heuristic over sorted candidates.
func (v *VectorIndex) selectNeighbors(cands []distItem, maxConn int, target *hnswNode) []int32 {
	if maxConn <= 0 || len(cands) == 0 {
		return nil
	}
	if len(cands) <= maxConn {
		out := make([]int32, len(cands))
		for i, c := range cands {
			out[i] = c.idx
		}
		return out
	}
	if limit := 2 * maxConn; len(cands) > limit {
		cands = cands[:limit]
	}
	selected := make([]int32, 0, maxConn)
	for _, c := range cands {
		if len(selected) >= maxConn {
			break
		}
		good := true
		for _, s := range selected {
			if v.nodeVecDist(&v.nodes[c.idx], &v.nodes[s]) < c.dist {
				good = false
				break
			}
		}
		if good {
			selected = append(selected, c.idx)
		}
	}
	if len(selected) < maxConn {
		for _, c := range cands {
			if len(selected) >= maxConn {
				break
			}
			dup := false
			for _, s := range selected {
				if s == c.idx {
					dup = true
					break
				}
			}
			if !dup {
				selected = append(selected, c.idx)
			}
		}
	}
	_ = target
	return selected
}

func (v *VectorIndex) pruneLinksLocked(idx int32, level, maxConn int) {
	node := &v.nodes[idx]
	links := node.links[level]
	// Allow bounded slack before pruning: heuristic pruning costs O(L*M)
	// pairwise distances, so amortizing it over maxConn removals is much
	// cheaper than pruning after every single link addition.
	if len(links) <= 2*maxConn {
		return
	}
	seen := make(map[int32]struct{}, len(links))
	cands := make([]distItem, 0, len(links))
	for _, nb := range links {
		if int(nb) < 0 || int(nb) >= len(v.nodes) || nb == idx {
			continue
		}
		if _, ok := seen[nb]; ok {
			continue
		}
		seen[nb] = struct{}{}
		cands = append(cands, distItem{idx: nb, dist: v.nodeVecDist(node, &v.nodes[nb])})
	}
	sort.SliceStable(cands, func(i, j int) bool { return cands[i].dist < cands[j].dist })
	node.links[level] = v.selectNeighbors(cands, maxConn, node)
}

// insertGraphLocked links node idx into the existing HNSW graph.
func (v *VectorIndex) insertGraphLocked(idx int32) {
	node := &v.nodes[idx]
	if v.entry < 0 {
		v.entry = idx
		v.maxLevel = node.level
		return
	}
	ep := v.entry
	for l := v.maxLevel; l > node.level; l-- {
		ep = v.greedyDescendNode(ep, node, l)
	}
	top := node.level
	if top > v.maxLevel {
		top = v.maxLevel
	}
	for l := top; l >= 0; l-- {
		ef := v.efC
		if ef < 1 {
			ef = 1
		}
		vis := &v.buildVis
		distTo := func(i int32) float32 { return v.nodeVecDist(&v.nodes[i], node) }
		allow := func(i int32) bool { return !v.nodes[i].deleted && i != idx }
		cands := v.searchLayer(ep, distTo, ef, l, allow, vis)
		neighbors := v.selectNeighbors(cands, v.maxLinks(l), node)
		node = &v.nodes[idx]
		if len(node.links[l]) == 0 && len(neighbors) > 0 {
			node.links[l] = make([]int32, 0, v.maxLinks(l))
		}
		node.links[l] = append(node.links[l], neighbors...)
		for _, nb := range neighbors {
			if int(nb) < 0 || int(nb) >= len(v.nodes) || nb == idx {
				continue
			}
			nnode := &v.nodes[nb]
			if levelLen := len(nnode.links); l >= levelLen {
				continue
			}
			nnode.links[l] = append(nnode.links[l], idx)
			if len(nnode.links[l]) > v.maxLinks(l) {
				v.pruneLinksLocked(nb, l, v.maxLinks(l))
			}
		}
		if len(cands) > 0 {
			ep = cands[0].idx
		}
	}
	if node.level > v.maxLevel {
		v.maxLevel = node.level
		v.entry = idx
	}
}

// rebuildLocked compacts tombstones and reconstructs the graph from live
// vectors in deterministic DocID order.
func (v *VectorIndex) rebuildLocked() {
	live := make([]hnswNode, 0, len(v.nodes)-v.tombs)
	for i := range v.nodes {
		if !v.nodes[i].deleted {
			live = append(live, v.nodes[i])
		}
	}
	sort.SliceStable(live, func(i, j int) bool {
		if live[i].doc.DocID != live[j].doc.DocID {
			return live[i].doc.DocID < live[j].doc.DocID
		}
		return live[i].doc.Version < live[j].doc.Version
	})
	v.nodes = live
	v.pos = make(map[uint64]int32, len(live))
	v.entry = -1
	v.maxLevel = 0
	v.tombs = 0
	for i := range v.nodes {
		n := &v.nodes[i]
		n.links = make([][]int32, n.level+1)
		v.pos[n.doc.DocID] = int32(i)
		v.insertGraphLocked(int32(i))
	}
	v.rebuilds++
}
