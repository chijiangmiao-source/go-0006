package store

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"

	"seed-lot-release-lineage/internal/domain"
)

func EventHash(event domain.DomainEvent) string {
	stable := fmt.Sprintf("%s|%d|%s|%s|%s|%s|%s|%s",
		event.BatchID,
		event.Sequence,
		event.Type,
		event.FromStatus,
		event.ToStatus,
		event.RuleHash,
		event.TriggerID,
		event.PreviousHash,
	)
	sum := sha256.Sum256([]byte(stable))
	return hex.EncodeToString(sum[:])
}

func eventHash(event domain.DomainEvent) string {
	return EventHash(event)
}
