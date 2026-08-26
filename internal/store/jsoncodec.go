package store

import (
	"encoding/json"
	"fmt"
)

func encodeJSON(value any) ([]byte, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("encode store json: %w", err)
	}
	return data, nil
}

func decodeJSON[T any](data []byte) (T, error) {
	var value T
	if len(data) == 0 {
		return value, nil
	}
	if err := json.Unmarshal(data, &value); err != nil {
		return value, fmt.Errorf("decode store json: %w", err)
	}
	return value, nil
}
