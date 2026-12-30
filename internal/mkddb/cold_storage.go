package mkddb

import (
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"fmt"
	"io"
	"os"
)

// Compressed cold-storage sidecars: persisted fulltext/spatial/B+tree index
// files are stored as a small header followed by a zlib stream. Readers accept
// both the compressed format and legacy raw files.
const coldSidecarMagic = "MKZ1"

func encodeColdSidecar(data []byte) ([]byte, error) {
	var buf bytes.Buffer
	buf.WriteString(coldSidecarMagic)
	var hdr [4]byte
	binary.LittleEndian.PutUint32(hdr[:], uint32(len(data)))
	buf.Write(hdr[:])
	zw, err := zlib.NewWriterLevel(&buf, zlib.DefaultCompression)
	if err != nil {
		return nil, err
	}
	if _, err := zw.Write(data); err != nil {
		_ = zw.Close()
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func decodeColdSidecar(raw []byte) ([]byte, error) {
	if len(raw) < 8 || string(raw[:4]) != coldSidecarMagic {
		return raw, nil
	}
	wantLen := binary.LittleEndian.Uint32(raw[4:8])
	zr, err := zlib.NewReader(bytes.NewReader(raw[8:]))
	if err != nil {
		return nil, fmt.Errorf("decode cold sidecar: %w", err)
	}
	defer zr.Close()
	out, err := io.ReadAll(io.LimitReader(zr, int64(wantLen)+1))
	if err != nil {
		return nil, fmt.Errorf("decode cold sidecar: %w", err)
	}
	if uint32(len(out)) != wantLen {
		return nil, fmt.Errorf("decode cold sidecar: length %d != %d", len(out), wantLen)
	}
	return out, nil
}

func writeColdSidecar(path string, data []byte) error {
	enc, err := encodeColdSidecar(data)
	if err != nil {
		return err
	}
	return atomicWriteRebuildableFile(path, enc)
}

func readColdSidecar(path string) ([]byte, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return decodeColdSidecar(raw)
}
