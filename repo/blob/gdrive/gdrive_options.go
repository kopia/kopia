//go:build !no_extra_providers

package gdrive

import (
	"encoding/json"

	"github.com/kopia/kopia/repo/blob/throttling"
)

// Options defines options for Google Drive-backed storage.
//
// Credentials may be either a service account key ("type": "service_account") or
// user OAuth credentials ("type": "authorized_user"). Service accounts have no Drive storage
// quota of their own, so they only work with folders in shared drives; personal Google accounts
// need user OAuth credentials. When no credentials are provided, Application Default Credentials are used.
type Options struct {
	// FolderID is Google Drive's ID of a folder where data is stored.
	FolderID string `json:"folderID"`

	// ServiceAccountCredentialsFile specifies the name of the file with Drive credentials,
	// either a service account key or authorized user credentials.
	ServiceAccountCredentialsFile string `json:"credentialsFile,omitempty"`

	// ServiceAccountCredentialJSON specifies the raw JSON credentials,
	// either a service account key or authorized user credentials.
	ServiceAccountCredentialJSON json.RawMessage `json:"credentials,omitempty" kopia:"sensitive"`

	// ReadOnly causes Drive connection to be opened with read-only scope to prevent accidental mutations.
	ReadOnly bool `json:"readOnly,omitempty"`

	throttling.Limits
}
