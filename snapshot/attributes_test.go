package snapshot_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/fs"
	"github.com/kopia/kopia/snapshot"
)

var testBirthTime = fs.UTCTimestampFromTime(time.Date(2020, 1, 2, 3, 4, 5, 6, time.UTC))

func TestDirEntryBirthTimeIsStoredInAttributes(t *testing.T) {
	e := &snapshot.DirEntry{Name: "f"}
	e.SetBirthTime(testBirthTime)

	b, err := json.Marshal(e)
	require.NoError(t, err)
	require.JSONEq(t, `{"name":"f","obj":"","attributes":{"time":{"btime":"2020-01-02T03:04:05.000000006Z"}}}`, string(b))

	var got snapshot.DirEntry

	require.NoError(t, json.Unmarshal(b, &got))

	btime, ok := got.BirthTime()
	require.True(t, ok)
	require.Equal(t, testBirthTime, btime)
}

func TestDirEntryWithoutAttributes(t *testing.T) {
	e := &snapshot.DirEntry{Name: "f"}

	b, err := json.Marshal(e)
	require.NoError(t, err)
	require.NotContains(t, string(b), "attributes")

	_, ok := e.BirthTime()
	require.False(t, ok)
}

func TestDirEntryMalformedBirthTimeIsIgnored(t *testing.T) {
	var e snapshot.DirEntry

	require.NoError(t, json.Unmarshal([]byte(`{"attributes":{"time":{"btime":"garbage"}}}`), &e))

	_, ok := e.BirthTime()
	require.False(t, ok)
}

func TestDirEntryUnknownAttributesArePreserved(t *testing.T) {
	const src = `{"name":"f","obj":"","attributes":{"xattr":{"user.tag":"YmF6"},"winacl":{"sddl":{"a":1}}}}`

	var e snapshot.DirEntry

	require.NoError(t, json.Unmarshal([]byte(src), &e))
	e.SetBirthTime(testBirthTime)

	b, err := json.Marshal(&e)
	require.NoError(t, err)
	require.Contains(t, string(b), `"xattr":{"user.tag":"YmF6"}`)
	require.Contains(t, string(b), `"winacl":{"sddl":{"a":1}}`)
}

func TestDirEntryCloneDoesNotShareAttributes(t *testing.T) {
	e := &snapshot.DirEntry{}
	e.SetBirthTime(testBirthTime)

	clone := e.Clone()
	clone.SetBirthTime(testBirthTime + 1)

	btime, ok := e.BirthTime()
	require.True(t, ok)
	require.Equal(t, testBirthTime, btime)
}
