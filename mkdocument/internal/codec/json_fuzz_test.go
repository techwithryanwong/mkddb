package codec

import (
	"testing"

	"github.com/techwithryanwong/mkddb/mkdocument/internal/core"
)

func FuzzFromJSON(f *testing.F) {
	f.Add(`{"a":1,"b":[true,null,"x"],"c":{"$oid":"0123456789abcdef01234567"}}`)
	f.Add(`{"d":{"$date":"2023-11-14T22:13:20.123Z"}}`)
	f.Add(`[]`)
	f.Add(``)
	f.Fuzz(func(t *testing.T, s string) {
		doc, err := FromJSON(s)
		if err == nil && doc != nil {
			if _, err := ToExtendedJSON(doc); err != nil {
				t.Fatalf("encode decoded doc failed: %v", err)
			}
		}
		// ensure core error kinds remain typed for malformed input
		if err != nil {
			if _, ok := core.AsError(err); !ok {
				t.Fatalf("non-core error leaked: %v", err)
			}
		}
	})
}
