package cypher

import (
	"fmt"
	"strings"
	"time"

	"github.com/orneryd/nornicdb/pkg/localization"
)

// temporalFieldNames are the field names of Neo4j's temporal values, lower
// case; a truncation's fields map naming any other is "No such field".
var temporalFieldNames = map[string]bool{
	"year": true, "quarter": true, "month": true, "week": true, "weekyear": true, "dayofquarter": true,
	"dayofweek": true, "ordinalday": true, "day": true, "hour": true, "minute": true, "second": true,
	"millisecond": true, "microsecond": true, "nanosecond": true, "timezone": true, "offset": true,
	"epochseconds": true, "epochmillis": true, "date": true, "time": true, "datetime": true,
}

// truncateTemporalValue is X.truncate(unit, value, fields) for kind X (date,
// datetime, localdatetime, time, localtime), with Neo4j's run-time errors: a
// value without the date or time X needs is a TypeError ("Cannot get the
// date of: 03:04:05Z"), a field no temporal value has an ArgumentError ("No
// such field: a"), and a unit no temporal value has a DatabaseError
// ("Unsupported unit: zz").
func truncateTemporalValue(kind, unit string, value interface{}, fields map[string]interface{}) (interface{}, bool, error) {
	base, zoneID, hasDate, hasClock, zoned := temporalTruncationParts(value)
	needsDate := kind == "date" || kind == "localdatetime" || kind == "datetime"
	needsClock := kind == "localtime" || kind == "time"
	if needsDate && !hasDate {
		return nil, true, temporalMissingComponentError("date", value)
	}
	if needsClock && !hasClock {
		return nil, true, temporalMissingComponentError("time", value)
	}
	for field := range fields {
		if !temporalFieldNames[lowerASCII(field)] {
			return nil, true, localizedStatusError("Neo.ClientError.Statement.ArgumentError", "InvalidArgument",
				localization.CypherCoreTemporalNoSuchField(field))
		}
	}
	if needsDate && !hasClock {
		base = time.Date(base.Year(), base.Month(), base.Day(), 0, 0, 0, 0, base.Location())
		hasClock = true
	}

	location := base.Location()
	if location == nil || (!zoned && (kind == "datetime" || kind == "time")) {
		location = time.UTC
		zoneID = ""
	}
	if timezone, exists := fields["timezone"]; exists && (kind == "datetime" || kind == "time") {
		locationName, valid := timezone.(string)
		if !valid {
			return nil, true, nil
		}
		var locationOK bool
		location, zoneID, locationOK = truncationLocation(locationName)
		if !locationOK {
			return nil, true, nil
		}
	}
	base = time.Date(base.Year(), base.Month(), base.Day(), base.Hour(), base.Minute(), base.Second(), base.Nanosecond(), location)
	truncated, valid := truncateTimeAtUnit(base, lowerASCII(unit))
	if !valid {
		return nil, true, localizedStatusError("Neo.DatabaseError.Statement.ExecutionFailed", "InvalidArgument",
			localization.CypherCoreTemporalUnsupportedUnit(unit))
	}
	if len(fields) != 0 {
		// Validate before time.Date can silently carry an override into another unit.
		if err := temporalRangeError(fields, temporalDateFieldRanges); err != nil {
			return nil, true, err
		}
		if err := temporalRangeError(fields, temporalTimeFieldRanges); err != nil {
			return nil, true, err
		}
		if err := temporalSubsecondError(fields); err != nil {
			return nil, true, err
		}
		if day, ok := temporalOptionalInt(fields, "day"); ok {
			// The day is checked in the month the overrides name, as a date map
			// constructor checks an explicit day.
			year, month := int64(truncated.Year()), int64(truncated.Month())
			if replacement, given := temporalOptionalInt(fields, "year"); given {
				year = replacement
			}
			if replacement, given := temporalOptionalInt(fields, "month"); given {
				month = replacement
			}
			if err := temporalDayInMonthError(year, month, day); err != nil {
				return nil, true, err
			}
		}
		truncated = applyTruncationFields(truncated, fields)
	}

	switch kind {
	case "date":
		return CypherDate{Time: time.Date(truncated.Year(), truncated.Month(), truncated.Day(), 0, 0, 0, 0, time.UTC)}, true, nil
	case "localdatetime":
		return CypherLocalDateTime{Time: time.Date(truncated.Year(), truncated.Month(), truncated.Day(), truncated.Hour(), truncated.Minute(), truncated.Second(), truncated.Nanosecond(), time.UTC)}, true, nil
	case "datetime":
		if zoneID != "" {
			return CypherDateTime{Time: truncated, ZoneID: zoneID}, true, nil
		}
		return CypherDateTime{Time: truncated}, true, nil
	case "localtime":
		return CypherLocalTime{Time: time.Date(1970, 1, 1, truncated.Hour(), truncated.Minute(), truncated.Second(), truncated.Nanosecond(), time.UTC)}, true, nil
	case "time":
		return CypherTime{Time: time.Date(1970, 1, 1, truncated.Hour(), truncated.Minute(), truncated.Second(), truncated.Nanosecond(), location)}, true, nil
	default:
		return nil, false, nil
	}
}

func temporalTruncationParts(value interface{}) (time.Time, string, bool, bool, bool) {
	switch typed := value.(type) {
	case CypherDate:
		return typed.Time, "", true, false, false
	case CypherLocalTime:
		return typed.Time, "", false, true, false
	case CypherTime:
		return typed.Time, "", false, true, true
	case CypherLocalDateTime:
		return typed.Time, "", true, true, false
	case CypherDateTime:
		return typed.Time, typed.ZoneID, true, true, true
	case time.Time:
		zoneID := ""
		if strings.Contains(typed.Location().String(), "/") {
			zoneID = typed.Location().String()
		}
		return typed, zoneID, true, true, true
	case *CypherDate:
		if typed != nil {
			return temporalTruncationParts(*typed)
		}
	case *CypherLocalTime:
		if typed != nil {
			return temporalTruncationParts(*typed)
		}
	case *CypherTime:
		if typed != nil {
			return temporalTruncationParts(*typed)
		}
	case *CypherLocalDateTime:
		if typed != nil {
			return temporalTruncationParts(*typed)
		}
	case *CypherDateTime:
		if typed != nil {
			return temporalTruncationParts(*typed)
		}
	case *time.Time:
		if typed != nil {
			return temporalTruncationParts(*typed)
		}
	}
	return time.Time{}, "", false, false, false
}

func truncationLocation(name string) (*time.Location, string, bool) {
	if offset, ok := parseTemporalOffset(name); ok {
		return time.FixedZone(name, offset), "", true
	}
	location, err := time.LoadLocation(name)
	return location, name, err == nil
}

func truncateTimeAtUnit(value time.Time, unit string) (time.Time, bool) {
	year, month, day := value.Date()
	hour, minute, second, nanos := value.Hour(), value.Minute(), value.Second(), value.Nanosecond()
	switch unit {
	case "millennium":
		year, month, day, hour, minute, second, nanos = year/1_000*1_000, 1, 1, 0, 0, 0, 0
	case "century":
		year, month, day, hour, minute, second, nanos = year/100*100, 1, 1, 0, 0, 0, 0
	case "decade":
		year, month, day, hour, minute, second, nanos = year/10*10, 1, 1, 0, 0, 0, 0
	case "year":
		month, day, hour, minute, second, nanos = 1, 1, 0, 0, 0, 0
	case "weekyear":
		isoYear, _ := value.ISOWeek()
		jan4 := time.Date(isoYear, 1, 4, 0, 0, 0, 0, value.Location())
		return jan4.AddDate(0, 0, -(int(jan4.Weekday())+6)%7), true
	case "quarter":
		month, day, hour, minute, second, nanos = time.Month((int(month)-1)/3*3+1), 1, 0, 0, 0, 0
	case "month":
		day, hour, minute, second, nanos = 1, 0, 0, 0, 0
	case "week":
		weekday := (int(value.Weekday()) + 6) % 7
		return time.Date(year, month, day, 0, 0, 0, 0, value.Location()).AddDate(0, 0, -weekday), true
	case "day":
		hour, minute, second, nanos = 0, 0, 0, 0
	case "hour":
		minute, second, nanos = 0, 0, 0
	case "minute":
		second, nanos = 0, 0
	case "second":
		nanos = 0
	case "millisecond":
		nanos = nanos / 1_000_000 * 1_000_000
	case "microsecond":
		nanos = nanos / 1_000 * 1_000
	case "nanosecond":
	default:
		return time.Time{}, false
	}
	return time.Date(year, month, day, hour, minute, second, nanos, value.Location()), true
}

// applyTruncationFields replaces the components a truncate's fields map names.
// Every field applies: the truncated value is the base date a dayOfWeek or
// dayOfQuarter selects within, as in the temporal map constructors, and a
// sub-second field keeps the components coarser than it.
func applyTruncationFields(value time.Time, fields map[string]interface{}) time.Time {
	dateFields := map[string]interface{}{"date": CypherDate{Time: value}}
	for _, field := range [...]string{"year", "quarter", "month", "week", "dayOfWeek", "ordinalDay", "day", "dayOfQuarter"} {
		if replacement, exists := fields[field]; exists {
			dateFields[field] = replacement
		}
	}
	// The truncated value supplies the year, so the builder always has a date.
	date, _ := buildDateFromFields(dateFields)
	year, month, day := date.Date()
	hour := int(temporalFieldInt(fields, "hour", int64(value.Hour())))
	minute := int(temporalFieldInt(fields, "minute", int64(value.Minute())))
	second := int(temporalFieldInt(fields, "second", int64(value.Second())))
	nanos := value.Nanosecond()
	millisecond := int(temporalFieldInt(fields, "millisecond", int64(nanos/1_000_000)))
	microsecond := int(temporalFieldInt(fields, "microsecond", int64(nanos/1_000%1_000)))
	nanosecond := int(temporalFieldInt(fields, "nanosecond", int64(nanos%1_000)))
	nanos = nanosecond + microsecond*1_000 + millisecond*1_000_000
	return time.Date(year, month, day, hour, minute, second, nanos, value.Location())
}

// temporalMissingComponentError is Neo4j's TypeError for a temporal value
// without the date or time a function needs.
func temporalMissingComponentError(component string, value interface{}) error {
	return localizedStatusError("Neo.ClientError.Statement.TypeError", "InvalidArgument",
		localization.CypherCoreTemporalMissingComponent(component, fmt.Sprint(value)))
}

// isTemporalInstant reports whether value is a date, a time or a datetime
// (temporalTruncationParts), the values truncate and duration.between take.
func isTemporalInstant(value interface{}) bool {
	_, _, hasDate, hasClock, _ := temporalTruncationParts(value)
	return hasDate || hasClock
}

// temporalProcedureCallError is Neo4j's ProcedureCallFailed for a temporal
// function (Truncate, Between, FromEpoch, FromEpochMillis) called with values
// of types it doesn't take.
func temporalProcedureCallError(procedure string, provided ...interface{}) error {
	parts := make([]string, len(provided))
	for index, value := range provided {
		parts[index] = neo4jProvidedValue(value)
	}
	return localizedStatusError("Neo.ClientError.Procedure.ProcedureCallFailed", "InvalidArgument",
		localization.CypherCoreTemporalProcedureCallSignature(procedure, strings.Join(parts, ", ")))
}
