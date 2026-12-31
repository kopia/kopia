package snapshot

import (
	"encoding/json"
	"maps"

	"github.com/kopia/kopia/fs"
)

const (
	attributeTypeTime      = "time"
	attributeNameBirthTime = "btime"
)

// Attributes holds non-core entry metadata keyed by attribute type (such as "time")
// and then by attribute name. Values stay encoded so that types and names unknown
// to this version survive a decode/encode round trip.
type Attributes map[string]map[string]json.RawMessage

func (a Attributes) clone() Attributes {
	if a == nil {
		return nil
	}

	result := make(Attributes, len(a))
	for attrType, values := range a {
		result[attrType] = maps.Clone(values)
	}

	return result
}

// BirthTime returns the birth (creation) time of the entry, if it was captured.
func (e *DirEntry) BirthTime() (fs.UTCTimestamp, bool) {
	raw, ok := e.Attributes[attributeTypeTime][attributeNameBirthTime]
	if !ok {
		return 0, false
	}

	var t fs.UTCTimestamp

	if err := json.Unmarshal(raw, &t); err != nil {
		return 0, false
	}

	return t, true
}

// SetBirthTime records the birth (creation) time of the entry.
func (e *DirEntry) SetBirthTime(t fs.UTCTimestamp) {
	// marshaling a timestamp cannot fail
	raw, _ := json.Marshal(t) //nolint:errchkjson

	if e.Attributes == nil {
		e.Attributes = Attributes{}
	}

	if e.Attributes[attributeTypeTime] == nil {
		e.Attributes[attributeTypeTime] = map[string]json.RawMessage{}
	}

	e.Attributes[attributeTypeTime][attributeNameBirthTime] = raw
}
