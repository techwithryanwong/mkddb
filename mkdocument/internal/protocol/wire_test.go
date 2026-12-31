package protocol

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func TestWireMessageRoundTripAndTruncation(t *testing.T) {
	doc := WireDoc{5, 0, 0, 0, 0}
	messages := []WireMessage{
		{Header: WireHeader{OpCode: OpMsg, RequestID: 21, ResponseTo: 3}, Msg: &WireMsg{Flags: MsgChecksumPresent | MsgMoreToCome | MsgExhaustAllowed, Body: doc, Sequences: []WireSequence{{Identifier: "documents", Documents: []WireDoc{doc, doc}}}}},
		{Header: WireHeader{OpCode: OpQuery}, Query: &WireQuery{Flags: 4, Collection: "admin.$cmd", Skip: 5, Return: -1, Query: doc, Projection: doc}},
		{Header: WireHeader{OpCode: OpReply}, Reply: &WireReply{CursorID: 1 << 54, StartingFrom: 4, Documents: []WireDoc{doc, doc}}},
		{Header: WireHeader{OpCode: OpCompressed}, Compressed: &WireCompressed{OriginalOpcode: OpMsg, UncompressedSize: 4, CompressorID: 0, Body: []byte{1, 2, 3, 4}}},
	}
	for _, m := range messages {
		encoded, err := EncodeWire(m)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < len(encoded); i++ {
			if _, err := DecodeWire(encoded[:i]); err == nil {
				t.Fatalf("opcode %d truncated at %d", m.Header.OpCode, i)
			}
		}
		decoded, err := ReadWire(bytes.NewReader(encoded))
		if err != nil {
			t.Fatal(err)
		}
		copy, err := EncodeWire(decoded)
		if err != nil || !bytes.Equal(encoded, copy) {
			t.Fatalf("opcode %d round trip %x %v", m.Header.OpCode, copy, err)
		}
		if m.Header.OpCode == OpMsg {
			encoded[len(encoded)-1] ^= 1
			if _, err = DecodeWire(encoded); !core.IsKind(err, core.KindCorrupt) {
				t.Fatalf("checksum error %v", err)
			}
		}
	}
}

func TestWireLimitsBeforeReadingBody(t *testing.T) {
	var header [WireHeaderSize]byte
	binary.LittleEndian.PutUint32(header[:], core.MaxMessageSizeBytes+1)
	binary.LittleEndian.PutUint32(header[12:], uint32(OpMsg))
	r := bytes.NewReader(append(header[:], 5))
	if _, err := ReadWire(r); !core.IsKind(err, core.KindValidation) || r.Len() != 1 {
		t.Fatalf("overlimit frame %v remaining=%d", err, r.Len())
	}
	m := WireMessage{Header: WireHeader{OpCode: OpMsg}, Msg: &WireMsg{Body: WireDoc{5, 0, 0, 0, 0}, Flags: 4}}
	if _, err := EncodeWire(m); !core.IsKind(err, core.KindUnsupported) {
		t.Fatalf("unrecognized required flag %v", err)
	}
}

func FuzzDecodeWire(f *testing.F) {
	f.Add([]byte{})
	message, _ := EncodeWire(WireMessage{Header: WireHeader{OpCode: OpMsg}, Msg: &WireMsg{Body: WireDoc{5, 0, 0, 0, 0}, Flags: MsgChecksumPresent}})
	f.Add(message)
	f.Fuzz(func(t *testing.T, data []byte) {
		m, err := DecodeWire(data)
		if err == nil {
			if _, err = EncodeWire(m); err != nil {
				t.Fatalf("accepted message cannot be encoded: %v", err)
			}
		}
	})
}
