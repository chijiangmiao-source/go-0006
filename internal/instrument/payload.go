package instrument

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
)

func Fingerprint(event RawEvent) string {
	copyEvent := event
	copyEvent.PayloadFingerprint = ""
	payload, _ := json.Marshal(copyEvent)
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

func EnsureFingerprint(event RawEvent) RawEvent {
	if event.PayloadFingerprint == "" {
		event.PayloadFingerprint = Fingerprint(event)
	}
	return event
}

func NaturalSource(instrument, runID, sourceEventID string) string {
	if instrument == "" && runID == "" {
		return sourceEventID
	}
	return fmt.Sprintf("%s/%s/%s", instrument, runID, sourceEventID)
}
