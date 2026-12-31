package results

import (
	"math"
	"sort"
)

func median(values []float64) float64 {
	n := len(values)
	if n == 0 {
		return math.NaN()
	}
	cp := append([]float64(nil), values...)
	sort.Float64s(cp)
	if n%2 == 1 {
		return cp[n/2]
	}
	return (cp[n/2-1] + cp[n/2]) / 2
}

func pctDelta(baseline, candidate float64) float64 {
	if baseline == 0 {
		if candidate == 0 {
			return 0
		}
		return math.Inf(1)
	}
	return (candidate - baseline) / baseline
}

// mannWhitneyTwoSided returns the Mann-Whitney U statistic for x and a
// two-sided p-value, matching the benchstat significance test used by the
// BENCHMARKS.md §4 regression gate.
func mannWhitneyTwoSided(x, y []float64) (u float64, p float64) {
	n1, n2 := len(x), len(y)
	if n1 == 0 || n2 == 0 {
		return 0, 1
	}
	type ranked struct {
		v     float64
		group int
	}
	all := make([]ranked, 0, n1+n2)
	for _, v := range x {
		all = append(all, ranked{v: v, group: 1})
	}
	for _, v := range y {
		all = append(all, ranked{v: v, group: 2})
	}
	sort.Slice(all, func(i, j int) bool { return all[i].v < all[j].v })

	ranks := make([]float64, len(all))
	ties := false
	for i := 0; i < len(all); {
		j := i + 1
		for j < len(all) && all[j].v == all[i].v {
			j++
		}
		if j-i > 1 {
			ties = true
		}
		avg := float64(i+1+j) / 2
		for k := i; k < j; k++ {
			ranks[k] = avg
		}
		i = j
	}
	var r1 float64
	for i, row := range all {
		if row.group == 1 {
			r1 += ranks[i]
		}
	}
	u = r1 - float64(n1*(n1+1))/2
	if !ties && n1+n2 <= 20 {
		return u, exactMannWhitneyP(n1, n2, u)
	}
	values := make([]float64, len(all))
	for i, row := range all {
		values[i] = row.v
	}
	return u, normalMannWhitneyP(n1, n2, u, rankTieCorrection(values))
}

func rankTieCorrection(sorted []float64) float64 {
	n := len(sorted)
	if n < 2 {
		return 0
	}
	var corr float64
	for i := 0; i < n; {
		j := i + 1
		for j < n && sorted[j] == sorted[i] {
			j++
		}
		t := float64(j - i)
		if t > 1 {
			corr += t*t*t - t
		}
		i = j
	}
	return corr
}

func exactMannWhitneyP(n1, n2 int, uObs float64) float64 {
	total := binom(n1+n2, n1)
	if total == 0 {
		return 1
	}
	target := math.Abs(uObs - float64(n1*n2)/2)
	count := 0
	var rec func(start, left int, rankSum float64)
	rec = func(start, left int, rankSum float64) {
		if left == 0 {
			u := rankSum - float64(n1*(n1+1))/2
			if math.Abs(u-float64(n1*n2)/2)+1e-12 >= target {
				count++
			}
			return
		}
		for r := start; r <= n1+n2-left+1; r++ {
			rec(r+1, left-1, rankSum+float64(r))
		}
	}
	rec(1, n1, 0)
	p := float64(count) / float64(total)
	if p > 1 {
		return 1
	}
	return p
}

func normalMannWhitneyP(n1, n2 int, u, tieCorr float64) float64 {
	mu := float64(n1*n2) / 2
	n := float64(n1 + n2)
	sigma2 := float64(n1*n2) / 12 * ((n + 1) - tieCorr/(n*(n-1)))
	if sigma2 <= 0 {
		return 1
	}
	z := (math.Abs(u-mu) - 0.5) / math.Sqrt(sigma2)
	if z < 0 {
		z = 0
	}
	p := math.Erfc(z / math.Sqrt2)
	if p > 1 {
		return 1
	}
	return p
}

func binom(n, k int) int {
	if k < 0 || k > n {
		return 0
	}
	if k > n-k {
		k = n - k
	}
	res := 1
	for i := 1; i <= k; i++ {
		res = res * (n - k + i) / i
	}
	return res
}
