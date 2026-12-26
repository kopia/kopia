package endtoend_test

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/internal/acl"
	"github.com/kopia/kopia/internal/apiclient"
	"github.com/kopia/kopia/internal/servertesting"
	"github.com/kopia/kopia/internal/testlogging"
	"github.com/kopia/kopia/internal/testutil"
	"github.com/kopia/kopia/repo"
	"github.com/kopia/kopia/repo/content"
	"github.com/kopia/kopia/repo/manifest"
	"github.com/kopia/kopia/snapshot"
	"github.com/kopia/kopia/snapshot/policy"
	"github.com/kopia/kopia/tests/testenv"
)

// These tests are end-to-end regression tests for security issue #1:
// repository-server manifest authorization trusts client-supplied
// username/hostname labels and ignores the manifest type (and, in ACL mode,
// the policyType), so an ordinary repository user can write manifests they
// should not be able to write -- e.g. a type=acl entry granting themselves
// full access, or a policyType=global policy that applies to every user.
//
// Both tests assert the secure behavior. On the vulnerable code they fail:
// the attacker's PutManifest succeeds and the victim is affected. Once the
// authorizer restricts own-identity access to the manifest types it is
// meant for (snapshots / own user+path policies), both tests pass.
//
// The official CLI never sends arbitrary label combinations, so the attacks
// are made with a raw PutManifest over the gRPC API, exactly as an attacker
// with repository-user credentials would.

func startManifestAuthorizationServer(t *testing.T, e *testenv.CLITest) (testutil.ServerParameters, func() error, func()) {
	t.Helper()

	tlsCert := filepath.Join(e.ConfigDir, "tls.cert")
	tlsKey := filepath.Join(e.ConfigDir, "tls.key")

	var sp testutil.ServerParameters

	wait, kill := e.RunAndProcessStderr(t, sp.ProcessOutput,
		"server", "start",
		"--address=localhost:0",
		"--grpc",
		"--tls-key-file", tlsKey,
		"--tls-cert-file", tlsCert,
		"--tls-generate-cert",
		"--server-username", uiUsername,
		"--server-password", uiPassword,
		"--server-control-username", controlUsername,
		"--server-control-password", controlPassword)

	t.Logf("detected server parameters %#v", sp)

	controlClient, err := apiclient.NewKopiaAPIClient(apiclient.Options{
		BaseURL:                             sp.BaseURL,
		Username:                            controlUsername,
		Password:                            controlPassword,
		TrustedServerCertificateFingerprint: sp.SHA256Fingerprint,
	})
	require.NoError(t, err)

	waitUntilServerStarted(testlogging.Context(t), t, controlClient)

	return sp, wait, kill
}

// All clients in these tests use hostname "bar" and password "baz".
func connectManifestAuthorizationClient(t *testing.T, ctx context.Context, sp testutil.ServerParameters, username string) repo.Repository {
	t.Helper()

	rep, err := servertesting.ConnectAndOpenAPIServer(t, ctx, &repo.APIServerInfo{
		BaseURL:                             sp.BaseURL,
		TrustedServerCertificateFingerprint: sp.SHA256Fingerprint,
	}, repo.ClientOptions{
		Username: username,
		Hostname: "bar",
	}, content.CachingOptions{}, "baz", &repo.Options{})
	require.NoError(t, err)

	return rep
}

func putManifestViaAPI(ctx context.Context, rep repo.Repository, labels map[string]string, obj any) error {
	return repo.WriteSession(ctx, rep, repo.WriteSessionOptions{}, func(ctx context.Context, w repo.RepositoryWriter) error {
		_, err := w.PutManifest(ctx, labels, obj)
		return err
	})
}

func TestManifestAuthorization_LegacyMode_IgnoresManifestType(t *testing.T) {
	t.Parallel()

	ctx := testlogging.Context(t)

	e := testenv.NewCLITest(t, testenv.RepoFormatNotImportant, testenv.NewInProcRunner(t))
	defer e.RunAndExpectSuccess(t, "repo", "disconnect")

	e.RunAndExpectSuccess(t, "repo", "create", "filesystem", "--path", e.RepoDir, "--override-username", "victim", "--override-hostname", "bar")

	// No "server acl enable": the server falls back to legacy authorization.
	e.RunAndExpectSuccess(t, "server", "users", "add", "victim@bar", "--user-password", "baz")
	e.RunAndExpectSuccess(t, "server", "users", "add", "attacker@bar", "--user-password", "baz")

	sp, wait, kill := startManifestAuthorizationServer(t, e)
	defer wait()
	defer kill()

	// Victim creates a snapshot manifest (own labels, type=snapshot: allowed).
	victimRep := connectManifestAuthorizationClient(t, ctx, sp, "victim")
	defer victimRep.Close(ctx)

	require.NoError(t, putManifestViaAPI(ctx, victimRep, map[string]string{
		manifest.TypeLabelKey:  snapshot.ManifestType,
		snapshot.UsernameLabel: "victim",
		snapshot.HostnameLabel: "bar",
		snapshot.PathLabel:     "/victim-data",
	}, &snapshot.Manifest{}))

	// Baseline: the attacker cannot see the victim's snapshots.
	attackerRep := connectManifestAuthorizationClient(t, ctx, sp, "attacker")
	defer attackerRep.Close(ctx)

	victimSnapshots, err := attackerRep.FindManifests(ctx, map[string]string{
		manifest.TypeLabelKey:  snapshot.ManifestType,
		snapshot.UsernameLabel: "victim",
		snapshot.HostnameLabel: "bar",
	})
	require.NoError(t, err)
	require.Empty(t, victimSnapshots, "attacker should not see victim's snapshots before the attack")

	// Attack: legacy authorization grants FULL to any manifest whose
	// username/hostname labels match the caller, regardless of type. Label
	// a type=acl manifest with the attacker's own identity and the server
	// accepts it -- and acl.LoadEntries then loads it as authoritative.
	attackErr := putManifestViaAPI(ctx, attackerRep, map[string]string{
		manifest.TypeLabelKey:  "acl",
		snapshot.UsernameLabel: "attacker",
		snapshot.HostnameLabel: "bar",
	}, &acl.Entry{
		User:   "*@*",
		Target: acl.TargetRule{manifest.TypeLabelKey: snapshot.ManifestType},
		Access: acl.AccessLevelFull,
	})
	t.Logf("attacker type=acl PutManifest error: %v", attackErr)

	// Refresh the server's ACL cache so the injected entry takes effect,
	// then reconnect as the attacker (authorization is computed per session).
	e.RunAndExpectSuccess(t,
		"server", "refresh",
		"--address", sp.BaseURL,
		"--server-control-username", controlUsername,
		"--server-control-password", controlPassword,
		"--server-cert-fingerprint", sp.SHA256Fingerprint)

	attackerRep2 := connectManifestAuthorizationClient(t, ctx, sp, "attacker")
	defer attackerRep2.Close(ctx)

	victimSnapshotsAfter, err := attackerRep2.FindManifests(ctx, map[string]string{
		manifest.TypeLabelKey:  snapshot.ManifestType,
		snapshot.UsernameLabel: "victim",
		snapshot.HostnameLabel: "bar",
	})
	require.NoError(t, err)

	assert.Empty(t, victimSnapshotsAfter, "BUG #1: injected type=acl manifest gave the attacker access to the victim's snapshots")
	// Require the authorization denial specifically: any other error
	// (transport, storage) must not masquerade as a rejection.
	require.ErrorContains(t, attackErr, "access denied", "BUG #1: attacker was able to write a type=acl manifest labeled with their own identity")

	// Positive control: the same session can still write its own snapshot,
	// so the rejection above is authorization, not a broken connection.
	require.NoError(t, putManifestViaAPI(ctx, attackerRep, map[string]string{
		manifest.TypeLabelKey:  snapshot.ManifestType,
		snapshot.UsernameLabel: "attacker",
		snapshot.HostnameLabel: "bar",
		snapshot.PathLabel:     "/attacker-data",
	}, &snapshot.Manifest{}))
}

func TestManifestAuthorization_DefaultACLs_GlobalPolicyInjection(t *testing.T) {
	t.Parallel()

	ctx := testlogging.Context(t)

	e := testenv.NewCLITest(t, testenv.RepoFormatNotImportant, testenv.NewInProcRunner(t))
	defer e.RunAndExpectSuccess(t, "repo", "disconnect")

	e.RunAndExpectSuccess(t, "repo", "create", "filesystem", "--path", e.RepoDir, "--override-username", "victim", "--override-hostname", "bar")
	e.RunAndExpectSuccess(t, "server", "acl", "enable")

	e.RunAndExpectSuccess(t, "server", "users", "add", "victim@bar", "--user-password", "baz")
	e.RunAndExpectSuccess(t, "server", "users", "add", "attacker@bar", "--user-password", "baz")

	sp, wait, kill := startManifestAuthorizationServer(t, e)
	defer wait()
	defer kill()

	victimSource := snapshot.SourceInfo{UserName: "victim", Host: "bar", Path: "/victim-data"}

	effectiveIgnoreRules := func(rep repo.Repository) []string {
		t.Helper()

		effective, _, _, err := policy.GetEffectivePolicy(ctx, rep, victimSource)
		require.NoError(t, err)

		return effective.FilesPolicy.IgnoreRules
	}

	// Baseline: the seeded global policy sets no ignore rules.
	victimRep := connectManifestAuthorizationClient(t, ctx, sp, "victim")
	defer victimRep.Close(ctx)

	require.Empty(t, effectiveIgnoreRules(victimRep), "unexpected baseline ignore rules")

	// Attack: the default "own policies" ACL grants FULL on type=policy
	// manifests with the caller's own username/hostname, without checking
	// policyType. Label a policyType=global manifest with the attacker's
	// own identity and it is merged into every user's effective policy
	// (global lookup matches only type+policyType). IgnoreRules is unset
	// in the seeded default policy, so the injected rule is not shadowed
	// by merge precedence.
	attackerRep := connectManifestAuthorizationClient(t, ctx, sp, "attacker")
	defer attackerRep.Close(ctx)

	attackErr := putManifestViaAPI(ctx, attackerRep, map[string]string{
		manifest.TypeLabelKey:  policy.ManifestType,
		policy.PolicyTypeLabel: policy.PolicyTypeGlobal,
		policy.UsernameLabel:   "attacker",
		policy.HostnameLabel:   "bar",
	}, &policy.Policy{
		FilesPolicy: policy.FilesPolicy{IgnoreRules: []string{"**/*"}},
	})
	t.Logf("attacker policyType=global PutManifest error: %v", attackErr)

	// Policy lookup is a direct manifest lookup, so a fresh victim
	// connection sees the injected policy immediately.
	victimRep2 := connectManifestAuthorizationClient(t, ctx, sp, "victim")
	defer victimRep2.Close(ctx)

	assert.Empty(t, effectiveIgnoreRules(victimRep2), "BUG #1: attacker-injected global policy changed the victim's effective policy (all files now ignored)")
	// Require the authorization denial specifically: any other error
	// (transport, storage) must not masquerade as a rejection.
	require.ErrorContains(t, attackErr, "access denied", "BUG #1: attacker was able to write a policyType=global manifest labeled with their own identity")

	// Positive control: the same session can still write its own snapshot,
	// so the rejection above is authorization, not a broken connection.
	require.NoError(t, putManifestViaAPI(ctx, attackerRep, map[string]string{
		manifest.TypeLabelKey:  snapshot.ManifestType,
		snapshot.UsernameLabel: "attacker",
		snapshot.HostnameLabel: "bar",
		snapshot.PathLabel:     "/attacker-data",
	}, &snapshot.Manifest{}))
}
