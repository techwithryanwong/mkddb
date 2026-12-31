package wal

import "testing"

func FuzzDecodeFrame(f *testing.F) {
	valid := (&Record{
		LSN: 7, TxnID: 8, CollectionID: 9, HasTxn: true, Type: RecInsert,
		Payload: EncodeInsertPayload(InsertPayload{DocID: 1, Version: 2, Locator: LocatorRef{Tier: 0, ClassBytes: 64, Slot: 3}, Data: []byte("data")}),
	}).EncodeFrame()
	f.Add(valid)
	f.Add([]byte{})
	f.Add([]byte{1, 2, 3, 4})
	f.Add(make([]byte, 64))
	f.Fuzz(func(t *testing.T, b []byte) {
		rec, err := DecodeFrame(b)
		if err == nil && rec != nil {
			// Any successfully decoded record must re-encode and decode stably.
			frame := rec.EncodeFrame()
			if frame == nil {
				t.Fatal("decoded record failed to re-encode")
			}
			rec2, err2 := DecodeFrame(frame)
			if err2 != nil || rec2 == nil {
				t.Fatalf("re-decode failed: %v", err2)
			}
			if _, err := rec.DecodePayload(); err != nil {
				// Payload bodies may be arbitrary bytes for some types; only
				// require no panic, not validity.
				_ = err
			}
		}
	})
}
