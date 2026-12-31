package index

import "math"

// Quantization helpers used by the vector index suite (task M6-03).
//
// Scalar int8 (SQ8) is implemented in vector.go as QuantizeSQ8 /
// DequantizeSQ8: per-vector symmetric int8 codes with a float scale, error
// bounded by scale/2 per dimension. This file adds binary quantization
// (one sign bit per dimension) and distance helpers.

// QuantizeBinary packs each dimension's sign bit (x >= 0 -> 1, x < 0 -> 0)
// into a bit-packed byte slice (LSB first) together with a per-vector scale
// equal to the mean absolute magnitude. Reconstructed error is bounded by
// maxAbs + scale per dimension.
func QuantizeBinary(vec []float32) ([]byte, float32) {
	if len(vec) == 0 {
		return nil, 0
	}
	bits := make([]byte, (len(vec)+7)/8)
	var sumAbs float64
	for i, f := range vec {
		if f >= 0 {
			bits[i/8] |= 1 << uint(i%8)
		}
		sumAbs += math.Abs(float64(f))
	}
	scale := float32(sumAbs / float64(len(vec)))
	return bits, scale
}

// DequantizeBinary expands sign bits back into float32 values scaled by scale.
func DequantizeBinary(bits []byte, dim int, scale float32) []float32 {
	out := make([]float32, dim)
	for i := 0; i < dim; i++ {
		if i/8 >= len(bits) {
			break
		}
		if bits[i/8]&(1<<uint(i%8)) != 0 {
			out[i] = scale
		} else {
			out[i] = -scale
		}
	}
	return out
}

// HammingDistance returns the number of differing bits between equal-length
// byte slices.
func HammingDistance(a, b []byte) int {
	n := min(len(a), len(b))
	dist := absInt(len(a)-len(b)) * 8
	for i := 0; i < n; i++ {
		dist += popcount8(a[i] ^ b[i])
	}
	return dist
}

func popcount8(x byte) int {
	x = x - ((x >> 1) & 0x55)
	x = (x & 0x33) + ((x >> 2) & 0x33)
	return int((x + (x >> 4)) & 0x0f)
}

// BinaryCosineSimilarity estimates cosine similarity from the Hamming distance
// between two binary signatures: sim = cos(pi * hamming / dim).
func BinaryCosineSimilarity(a, b []byte, dim int) float32 {
	if dim <= 0 {
		return 0
	}
	return float32(math.Cos(math.Pi * float64(HammingDistance(a, b)) / float64(dim)))
}

// SQ8ErrorBound returns the maximum absolute per-dimension reconstruction error
// for QuantizeSQ8/DequantizeSQ8 with the given scale.
func SQ8ErrorBound(scale float32) float32 {
	return float32(math.Abs(float64(scale))) / 2
}

// BinaryErrorBound returns the maximum absolute per-dimension reconstruction
// error for QuantizeBinary/DequantizeBinary over the input vector.
func BinaryErrorBound(vec []float32, scale float32) float32 {
	var maxAbs float32
	for _, f := range vec {
		if a := float32(math.Abs(float64(f))); a > maxAbs {
			maxAbs = a
		}
	}
	return maxAbs + float32(math.Abs(float64(scale)))
}
