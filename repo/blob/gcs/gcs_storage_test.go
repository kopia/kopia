package gcs_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/internal/blobtesting"
	"github.com/kopia/kopia/internal/providervalidation"
	"github.com/kopia/kopia/internal/testlogging"
	"github.com/kopia/kopia/internal/testutil"
	"github.com/kopia/kopia/repo/blob"
	"github.com/kopia/kopia/repo/blob/gcs"
)

const (
	testBucketEnv                 = "KOPIA_GCS_TEST_BUCKET"
	testBucketProjectID           = "KOPIA_GCS_TEST_PROJECT_ID"
	testBucketCredentialsJSONGzip = "KOPIA_GCS_CREDENTIALS_JSON_GZIP"
	testImmutableBucketEnv        = "KOPIA_GCS_TEST_IMMUTABLE_BUCKET"
)

func TestCleanupOldData(t *testing.T) {
	t.Parallel()
	testutil.ProviderTest(t)
	ctx := testlogging.Context(t)

	st, err := gcs.New(ctx, mustGetOptionsOrSkip(t, ""), false)
	require.NoError(t, err)

	defer st.Close(ctx)

	blobtesting.CleanupOldData(ctx, t, st, blobtesting.MinCleanupAge)
}

func TestGCSStorage(t *testing.T) {
	t.Parallel()
	testutil.ProviderTest(t)

	ctx := testlogging.Context(t)

	// use context that gets canceled after opening storage to ensure it's not used beyond New().
	newctx, cancel := context.WithCancel(ctx)
	st, err := gcs.New(newctx, mustGetOptionsOrSkip(t, uuid.NewString()), false)

	cancel()
	require.NoError(t, err)

	t.Cleanup(func() {
		ctx := testlogging.ContextForCleanup(t)

		blobtesting.CleanupOldData(ctx, t, st, 0)
		st.Close(ctx)
	})

	blobtesting.VerifyStorage(ctx, t, st, blob.PutOptions{})

	blobtesting.AssertConnectionInfoRoundTrips(ctx, t, st)
	require.NoError(t, providervalidation.ValidateProvider(ctx, st, blobtesting.TestValidationOptions))
}

func TestGCSStorageInvalid(t *testing.T) {
	t.Parallel()
	testutil.ProviderTest(t)

	bucket := getEnvVarOrSkip(t, testBucketEnv)

	ctx := testlogging.Context(t)

	_, err := gcs.New(ctx, &gcs.Options{
		BucketName:                   bucket + "-no-such-bucket",
		ServiceAccountCredentialJSON: getCredJSONFromEnv(t),
	}, false)
	require.Error(t, err, "unexpected success connecting to GCS, wanted error")
}

func gunzip(d []byte) ([]byte, error) {
	z, err := gzip.NewReader(bytes.NewReader(d))
	if err != nil {
		return nil, err
	}

	defer z.Close()

	return io.ReadAll(z)
}

func getEnvVarOrSkip(t *testing.T, envVarName string) string {
	t.Helper()

	v := os.Getenv(envVarName)
	if v == "" {
		t.Skipf("%q is not set", envVarName)
	}

	return v
}

func getCredJSONFromEnv(t *testing.T) []byte {
	t.Helper()

	b64Data := getEnvVarOrSkip(t, testBucketCredentialsJSONGzip)

	credDataGZ, err := base64.StdEncoding.DecodeString(b64Data)
	require.NoError(t, err, "GCS credentials env value can't be decoded")

	credJSON, err := gunzip(credDataGZ)
	require.NoError(t, err, "GCS credentials env can't be unzipped")

	return credJSON
}

func mustGetOptionsOrSkip(t *testing.T, prefix string) *gcs.Options {
	t.Helper()

	bucket := getEnvVarOrSkip(t, testBucketEnv)

	return &gcs.Options{
		BucketName:                   bucket,
		ServiceAccountCredentialJSON: getCredJSONFromEnv(t),
		Prefix:                       prefix,
	}
}

func getBlobCount(ctx context.Context, t *testing.T, st blob.Storage, prefix blob.ID) int {
	t.Helper()

	var count int

	err := st.ListBlobs(ctx, prefix, func(bm blob.Metadata) error {
		count++
		return nil
	})
	require.NoError(t, err)

	return count
}

func testServiceAccountJSON(t *testing.T, tokenURI, universeDomain string) json.RawMessage {
	t.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	pkcs8Bytes, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)

	privateKeyPEM := pem.EncodeToMemory(&pem.Block{
		Type:  "PRIVATE KEY",
		Bytes: pkcs8Bytes,
	})

	creds := map[string]string{
		"type":         "service_account",
		"client_email": "test@example.iam.gserviceaccount.com",
		"private_key":  string(privateKeyPEM),
		"token_uri":    tokenURI,
	}

	if universeDomain != "" {
		creds["universe_domain"] = universeDomain
	}

	data, err := json.Marshal(creds)
	require.NoError(t, err)

	return data
}

func TestGCSStorageCustomEndpointAndUniverseDomain(t *testing.T) {
	t.Parallel()

	var listCalls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/token":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"access_token":"test-token","token_type":"Bearer","expires_in":3600}`))
		case r.Method == http.MethodGet && r.URL.Path == "/storage/v1/b/test-bucket/o":
			if !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}

			listCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"items":[]}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)

	endpoint := srv.URL + "/storage/v1/"
	ctx := testlogging.Context(t)

	t.Run("custom endpoint and matching universe domain", func(t *testing.T) {
		before := listCalls.Load()
		credJSON := testServiceAccountJSON(t, srv.URL+"/token", "s3nsapis.fr")

		st, err := gcs.New(ctx, &gcs.Options{
			BucketName:                   "test-bucket",
			Endpoint:                     endpoint,
			UniverseDomain:               "s3nsapis.fr",
			ServiceAccountCredentialJSON: credJSON,
		}, false)
		require.NoError(t, err)
		t.Cleanup(func() {
			_ = st.Close(ctx)
		})

		require.Greater(t, listCalls.Load(), before)

		ci := st.ConnectionInfo()
		gotOpts, ok := ci.Config.(*gcs.Options)
		require.True(t, ok)
		require.Equal(t, endpoint, gotOpts.Endpoint)
		require.Equal(t, "s3nsapis.fr", gotOpts.UniverseDomain)
		blobtesting.AssertConnectionInfoRoundTrips(ctx, t, st)
	})

	t.Run("custom endpoint with default universe domain", func(t *testing.T) {
		before := listCalls.Load()
		credJSON := testServiceAccountJSON(t, srv.URL+"/token", "")

		st, err := gcs.New(ctx, &gcs.Options{
			BucketName:                   "test-bucket",
			Endpoint:                     endpoint,
			ServiceAccountCredentialJSON: credJSON,
		}, false)
		require.NoError(t, err)
		t.Cleanup(func() {
			_ = st.Close(ctx)
		})

		require.Greater(t, listCalls.Load(), before)
	})

	t.Run("mismatched universe domain fails", func(t *testing.T) {
		credJSON := testServiceAccountJSON(t, srv.URL+"/token", "s3nsapis.fr")

		_, err := gcs.New(ctx, &gcs.Options{
			BucketName:                   "test-bucket",
			Endpoint:                     endpoint,
			UniverseDomain:               "other.example",
			ServiceAccountCredentialJSON: credJSON,
		}, false)
		require.Error(t, err)
		require.Contains(t, err.Error(), "universe domain")
	})
}
