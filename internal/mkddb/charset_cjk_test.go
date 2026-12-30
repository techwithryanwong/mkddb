package mkddb

import (
	"encoding/hex"
	"testing"
)

func TestCJKCharsetCodecs(t *testing.T) {
	cases := []struct {
		cs   string
		text string
		want string // hex encoded bytes
	}{
		{"gbk", "中文", "d6d0cec4"},
		{"big5", "中文", "a4a4a4e5"},
		{"sjis", "あ", "82a0"},
		{"cp932", "あ", "82a0"},
		{"ujis", "あ", "a4a2"},
		{"euckr", "한", "c7d1"},
		{"gb18030", "中", "d6d0"},
	}
	for _, tc := range cases {
		got, ok := encodeCJKCharset(tc.cs, tc.text)
		if !ok {
			t.Fatalf("encode %s: charset table missing", tc.cs)
		}
		if hex.EncodeToString(got) != tc.want {
			t.Errorf("encode %s %q = %x want %s", tc.cs, tc.text, got, tc.want)
		}
		dec, ok := decodeCJKCharset(tc.cs, got)
		if !ok || dec != tc.text {
			t.Errorf("decode %s %x = %q ok=%v want %q", tc.cs, got, dec, ok, tc.text)
		}
	}
}
