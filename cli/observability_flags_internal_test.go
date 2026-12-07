package cli

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/repo"
)

func Test_newTraceResource(t *testing.T) {
	cases := []struct {
		name               string
		serviceName        string
		resourceAttributes string
		want               map[string]string
	}{
		{
			name: "defaults",
			want: map[string]string{
				"service.name":    "kopia",
				"service.version": repo.BuildVersion,
			},
		},
		{
			name:        "OTEL_SERVICE_NAME overrides service name",
			serviceName: "kopia-backup-01",
			want: map[string]string{
				"service.name":    "kopia-backup-01",
				"service.version": repo.BuildVersion,
			},
		},
		{
			name:               "OTEL_RESOURCE_ATTRIBUTES are applied",
			resourceAttributes: "service.name=from-attrs,deployment.environment=prod",
			want: map[string]string{
				"service.name":           "from-attrs",
				"service.version":        repo.BuildVersion,
				"deployment.environment": "prod",
			},
		},
		{
			name:               "OTEL_SERVICE_NAME takes precedence over OTEL_RESOURCE_ATTRIBUTES",
			serviceName:        "from-env",
			resourceAttributes: "service.name=from-attrs",
			want: map[string]string{
				"service.name":    "from-env",
				"service.version": repo.BuildVersion,
			},
		},
		{
			name:               "invalid OTEL_RESOURCE_ATTRIBUTES entries are ignored",
			resourceAttributes: "invalid,deployment.environment=prod",
			want: map[string]string{
				"service.name":           "kopia",
				"service.version":        repo.BuildVersion,
				"deployment.environment": "prod",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("OTEL_SERVICE_NAME", tc.serviceName)
			t.Setenv("OTEL_RESOURCE_ATTRIBUTES", tc.resourceAttributes)

			r, err := newTraceResource(t.Context())
			require.NoError(t, err)

			got := map[string]string{}
			for _, kv := range r.Attributes() {
				got[string(kv.Key)] = kv.Value.Emit()
			}

			require.Equal(t, tc.want, got)
		})
	}
}
