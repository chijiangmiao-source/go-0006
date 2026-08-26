package instrument

import "strings"

func NormalizeUnitToken(unit string) string {
	switch strings.ToLower(strings.TrimSpace(unit)) {
	case "%", "percent", "percentage", "pct":
		return "%"
	case "flag", "enum", "marker":
		return "flag"
	default:
		return strings.TrimSpace(unit)
	}
}

func NormalizeTestCode(code string) string {
	code = strings.ToLower(strings.TrimSpace(code))
	switch code {
	case "germ", "germination_rate":
		return "germination"
	case "pure", "purity_rate":
		return "purity"
	case "water", "water_content":
		return "moisture"
	case "contam":
		return "contamination"
	default:
		return code
	}
}
