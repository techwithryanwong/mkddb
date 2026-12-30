package bench

import (
	"bufio"
	"encoding/csv"
	"fmt"
	"math"
	"math/rand"
	"os"
	"strconv"
)

// BenchColumns are the CSV columns for the benchmark users table.
var BenchColumns = []string{"name", "email", "age", "score", "created_at"}

// DatasetInfo describes a generated benchmark dataset.
type DatasetInfo struct {
	Rows        int64 `json:"rows"`
	Seed        int64 `json:"seed"`
	CSVBytes    int64 `json:"csv_bytes"`
	ScoreGtHalf int64 `json:"score_gt_half"`
}

// GenerateCSV writes a deterministic dataset CSV with a header row.
func GenerateCSV(path string, rows int64, seed int64) (DatasetInfo, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return DatasetInfo{}, err
	}
	defer f.Close()
	bw := bufio.NewWriterSize(f, 1<<20)
	cw := csv.NewWriter(bw)
	if err := cw.Write(BenchColumns); err != nil {
		return DatasetInfo{}, err
	}
	rng := rand.New(rand.NewSource(seed))
	info := DatasetInfo{Rows: rows, Seed: seed}
	letters := "abcdefghijklmnopqrstuvwxyz"
	var nameBuf [12]byte
	for i := int64(0); i < rows; i++ {
		n := 6 + rng.Intn(7)
		for j := 0; j < n; j++ {
			nameBuf[j] = letters[rng.Intn(len(letters))]
		}
		name := string(nameBuf[:n])
		email := fmt.Sprintf("user%09d@example.com", i)
		age := 18 + rng.Intn(60)
		scoreVal := rng.Float64()
		scoreVal = math.Round(scoreVal*1e6) / 1e6
		if scoreVal > 0.5 {
			info.ScoreGtHalf++
		}
		score := strconv.FormatFloat(scoreVal, 'f', 6, 64)
		created := 1700000000 + i
		if err := cw.Write([]string{name, email, strconv.Itoa(age), score, strconv.FormatInt(created, 10)}); err != nil {
			return DatasetInfo{}, err
		}
	}
	cw.Flush()
	if err := cw.Error(); err != nil {
		return DatasetInfo{}, err
	}
	if err := bw.Flush(); err != nil {
		return DatasetInfo{}, err
	}
	if err := f.Sync(); err != nil {
		return DatasetInfo{}, err
	}
	st, err := f.Stat()
	if err != nil {
		return DatasetInfo{}, err
	}
	info.CSVBytes = st.Size()
	return info, nil
}
