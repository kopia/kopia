//go:build !no_extra_providers

package gdrive

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"

	"github.com/kopia/kopia/internal/testlogging"
)

const (
	testAuthorizedUserJSON = `{
  "type": "authorized_user",
  "client_id": "test-client-id.apps.googleusercontent.com",
  "client_secret": "test-client-secret",
  "refresh_token": "test-refresh-token"
}`

	testExternalAccountJSON = `{
  "type": "external_account",
  "audience": "//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/p/providers/p",
  "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
  "token_url": "https://sts.googleapis.com/v1/token",
  "credential_source": {"file": "/tmp/token"}
}`
)

func Test_credentialsType_supported(t *testing.T) {
	cases := []struct {
		name string
		json string
		want option.CredentialsType
	}{
		{"service account", `{"type": "service_account", "client_email": "x@y.iam.gserviceaccount.com"}`, option.ServiceAccount},
		{"authorized user", testAuthorizedUserJSON, option.AuthorizedUser},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := credentialsType([]byte(tc.json))
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

func Test_credentialsType_unsupported(t *testing.T) {
	cases := []struct {
		name string
		json string
	}{
		{"external account", testExternalAccountJSON},
		{"impersonated service account", `{"type": "impersonated_service_account"}`},
		{"missing type", `{"client_id": "x"}`},
		{"not json", `not json`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := credentialsType([]byte(tc.json))
			require.Error(t, err)
		})
	}
}

func TestCreateDriveService_authorizedUserCredentials(t *testing.T) {
	ctx := testlogging.Context(t)

	credFile := filepath.Join(t.TempDir(), "credentials.json")
	require.NoError(t, os.WriteFile(credFile, []byte(testAuthorizedUserJSON), 0o600))

	cases := []struct {
		name string
		opt  Options
	}{
		{"embedded JSON", Options{FolderID: "folder", ServiceAccountCredentialJSON: []byte(testAuthorizedUserJSON)}},
		{"credentials file", Options{FolderID: "folder", ServiceAccountCredentialsFile: credFile}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc, err := CreateDriveService(ctx, &tc.opt)
			require.NoError(t, err)
			require.NotNil(t, svc)
		})
	}
}

func TestCreateDriveService_rejectsUnsupportedCredentials(t *testing.T) {
	ctx := testlogging.Context(t)

	_, err := CreateDriveService(ctx, &Options{
		FolderID:                     "folder",
		ServiceAccountCredentialJSON: []byte(testExternalAccountJSON),
	})
	require.ErrorContains(t, err, "unsupported credentials type")
}
