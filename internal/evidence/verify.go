package evidence

import (
	"fmt"
	"time"
)

// VerifyFresh checks evidence age against maxAge at now.
func VerifyFresh(r Record, now time.Time, maxAge time.Duration) error {
	t, err := time.Parse(time.RFC3339Nano, r.ProducedAt)
	if err != nil {
		t, err = time.Parse(time.RFC3339, r.ProducedAt)
		if err != nil {
			return fmt.Errorf("evidence produced_at unparseable: %w", err)
		}
	}
	if t.After(now.Add(2 * time.Minute)) {
		return fmt.Errorf("evidence timestamp %s is in the future relative to %s", r.ProducedAt, now.UTC().Format(time.RFC3339))
	}
	if now.Sub(t) > maxAge {
		return fmt.Errorf("evidence %s is stale: age %s exceeds %s", r.EvidenceID, now.Sub(t), maxAge)
	}
	return nil
}
