package endtoend_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/internal/auth"
	"github.com/kopia/kopia/internal/testutil"
	"github.com/kopia/kopia/tests/clitestutil"
	"github.com/kopia/kopia/tests/testenv"
)

func TestACL(t *testing.T) {
	t.Parallel()

	serverRunner := testenv.NewInProcRunner(t)
	serverEnvironment := testenv.NewCLITest(t, testenv.RepoFormatNotImportant, serverRunner)

	defer serverEnvironment.RunAndExpectSuccess(t, "repo", "disconnect")

	serverEnvironment.RunAndExpectSuccess(t, "repo", "create", "filesystem", "--path", serverEnvironment.RepoDir, "--override-hostname=foo", "--override-username=foo", "--enable-actions")

	require.Empty(t, serverEnvironment.RunAndExpectSuccess(t, "server", "acl", "list"))

	// enable ACLs - that should insert all the rules.
	serverEnvironment.RunAndExpectSuccess(t, "server", "acl", "enable")

	require.Len(t, serverEnvironment.RunAndExpectSuccess(t, "server", "acl", "list"), len(auth.DefaultACLs))

	// reduce default access to snapshots to APPEND - this will fail because exactly identical rule already exists and grants FULL access.
	serverEnvironment.RunAndExpectFailure(t, "server", "acl", "add", "--user", "*@*", "--target", "type=snapshot,username=OWN_USER,hostname=OWN_HOST", "--access=APPEND")

	// reduce default access to snapshots to APPEND with --overwrite, this will succeed.
	serverEnvironment.RunAndExpectSuccess(t, "server", "acl", "add", "--user", "*@*", "--target", "type=snapshot,username=OWN_USER,hostname=OWN_HOST", "--access=APPEND", "--overwrite")

	// add read access to all snapshots and policies for user foo@bar
	serverEnvironment.RunAndExpectSuccess(t, "server", "acl", "add", "--user", "foo@bar", "--target", "type=snapshot", "--access=READ")
	serverEnvironment.RunAndExpectSuccess(t, "server", "acl", "add", "--user", "foo@bar", "--target", "type=policy", "--access=READ")

	// add append access to all snapshots and read-only access to policies for user another@bar
	serverEnvironment.RunAndExpectSuccess(t, "server", "acl", "add", "--user", "another@bar", "--target", "type=snapshot", "--access=APPEND")
	serverEnvironment.RunAndExpectSuccess(t, "server", "acl", "add", "--user", "another@bar", "--target", "type=policy", "--access=READ")

	// add full access to global policy for all users
	serverEnvironment.RunAndExpectSuccess(t, "server", "acl", "add", "--user", "*@*", "--target", "type=policy,policyType=global", "--access=FULL")

	serverEnvironment.RunAndExpectSuccess(t, "server", "users", "add", "foo@bar", "--user-password", "baz")
	serverEnvironment.RunAndExpectSuccess(t, "server", "users", "add", "another@bar", "--user-password", "baz")
	serverEnvironment.RunAndExpectSuccess(t, "server", "users", "add", "alice@wonderland", "--user-password", "baz")

	const keepLatestSnapshots = 3

	serverEnvironment.RunAndExpectSuccess(t, "policy", "set", "another@bar", fmt.Sprintf("--keep-latest=%v", keepLatestSnapshots))

	var sp testutil.ServerParameters

	wait, kill := serverEnvironment.RunAndProcessStderr(
		t, sp.ProcessOutput,
		"server", "start",
		"--address=localhost:0",
		"--server-control-username=admin-user",
		"--server-control-password=admin-pwd",
		"--tls-generate-cert",
		"--tls-generate-rsa-key-size=2048", // use shorter key size to speed up generation
	)

	t.Logf("detected server parameters %#v", sp)

	defer wait()
	defer kill()

	fooBarRunner := testenv.NewInProcRunner(t)
	foobarClientEnvironment := testenv.NewCLITest(t, testenv.RepoFormatNotImportant, fooBarRunner)

	defer foobarClientEnvironment.RunAndExpectSuccess(t, "repo", "disconnect")

	delete(foobarClientEnvironment.Environment, "KOPIA_PASSWORD")

	// connect as foo@bar with password baz
	foobarClientEnvironment.RunAndExpectSuccess(
		t, "repo", "connect", "server",
		"--url", sp.BaseURL+"/",
		"--server-cert-fingerprint", sp.SHA256Fingerprint,
		"--override-username", "foo",
		"--override-hostname", "bar",
		"--password", "baz",
	)

	anotherBarRunner := testenv.NewInProcRunner(t)
	anotherBarClientEnvironment := testenv.NewCLITest(t, testenv.RepoFormatNotImportant, anotherBarRunner)

	defer anotherBarClientEnvironment.RunAndExpectSuccess(t, "repo", "disconnect")

	delete(anotherBarClientEnvironment.Environment, "KOPIA_PASSWORD")

	// connect as foo@bar with password baz
	anotherBarClientEnvironment.RunAndExpectSuccess(
		t, "repo", "connect", "server",
		"--url", sp.BaseURL+"/",
		"--server-cert-fingerprint", sp.SHA256Fingerprint,
		"--override-username", "another",
		"--override-hostname", "bar",
		"--password", "baz",
	)

	aliceInWonderlandRunner := testenv.NewInProcRunner(t)
	aliceInWonderlandClientEnvironment := testenv.NewCLITest(t, testenv.RepoFormatNotImportant, aliceInWonderlandRunner)

	defer aliceInWonderlandClientEnvironment.RunAndExpectSuccess(t, "repo", "disconnect")

	delete(aliceInWonderlandClientEnvironment.Environment, "KOPIA_PASSWORD")

	// connect as alice@wonderland with password baz
	aliceInWonderlandClientEnvironment.RunAndExpectSuccess(
		t, "repo", "connect", "server",
		"--url", sp.BaseURL+"/",
		"--server-cert-fingerprint", sp.SHA256Fingerprint,
		"--override-username", "alice",
		"--override-hostname", "wonderland",
		"--password", "baz",
	)

	// both alice and foo@bar can see global policy
	foobarClientEnvironment.RunAndExpectSuccess(t, "policy", "get", "--global")
	aliceInWonderlandClientEnvironment.RunAndExpectSuccess(t, "policy", "get", "--global")

	foobarClientEnvironment.RunAndExpectSuccess(t, "snapshot", "create", sharedTestDataDir1)

	// foo@bar sees one snapshot
	snaps := clitestutil.ListSnapshotsAndExpectSuccess(t, foobarClientEnvironment, "-a")
	require.Len(t, snaps, 1, "foo@bar expected to see 1 source (own)")

	// alice@wonderland sees zero snapshot sources
	snaps = clitestutil.ListSnapshotsAndExpectSuccess(t, aliceInWonderlandClientEnvironment, "-a")
	require.Empty(t, snaps, "alice@wonderland expected to see 0 sources (own)")

	// alice@wonderland takes a snapshot now
	aliceInWonderlandClientEnvironment.RunAndExpectSuccess(t, "snapshot", "create", sharedTestDataDir1)

	// foo@bar now can see two snapshot sources (own and alice's)
	snaps = clitestutil.ListSnapshotsAndExpectSuccess(t, foobarClientEnvironment, "-a")
	require.Len(t, snaps, 2, "foo@bar expected to see 2 sources (own and alice's)")

	// alice@wonderland can only see her own
	snaps = clitestutil.ListSnapshotsAndExpectSuccess(t, aliceInWonderlandClientEnvironment, "-a")
	require.Len(t, snaps, 1, "alice@wonderland expected to see 1 source (own)")

	// another@bar can create snapshots but not delete them
	anotherBarClientEnvironment.RunAndExpectSuccess(t, "snapshot", "create", sharedTestDataDir1)
	anotherBarClientEnvironment.RunAndExpectSuccess(t, "snapshot", "create", sharedTestDataDir1)
	anotherBarClientEnvironment.RunAndExpectSuccess(t, "snapshot", "create", sharedTestDataDir1)
	anotherBarClientEnvironment.RunAndExpectSuccess(t, "snapshot", "create", sharedTestDataDir1)
	anotherBarClientEnvironment.RunAndExpectSuccess(t, "snapshot", "create", sharedTestDataDir1)
	anotherBarClientEnvironment.RunAndExpectSuccess(t, "snapshot", "create", sharedTestDataDir1)

	// make sure only `keepLatestSnapshots` snapshots are kept, so retention policy
	// is working.
	snapshots := clitestutil.ListSnapshotsAndExpectSuccess(t, anotherBarClientEnvironment, sharedTestDataDir1)[0].Snapshots
	require.Len(t, snapshots, keepLatestSnapshots)

	// APPEND policy despite being able to maintain retention rules, prevents snapshots from being deleted
	// by the client.
	anotherBarClientEnvironment.RunAndExpectFailure(t, "snapshot", "delete", snapshots[0].SnapshotID, "--delete")

	// alice changes her own password and reconnects
	aliceInWonderlandClientEnvironment.RunAndExpectSuccess(t, "server", "users", "set", "alice@wonderland", "--user-password", "new-password")

	// refresh the auth cache using admin username/password.
	serverEnvironment.RunAndExpectSuccess(
		t, "server", "refresh",
		"--address", sp.BaseURL,
		"--server-username", "admin-user",
		"--server-password", "admin-pwd",
		"--server-cert-fingerprint", sp.SHA256Fingerprint,
	)

	// attempt to use foo@bar's credentials when refreshing, this will fail.
	serverEnvironment.RunAndExpectFailure(
		t, "server", "refresh",
		"--address", sp.BaseURL,
		"--server-username", "foo@bar",
		"--server-password", "baz",
		"--server-cert-fingerprint", sp.SHA256Fingerprint,
	)

	aliceInWonderlandClientEnvironment.RunAndExpectSuccess(t, "repo", "disconnect")
	aliceInWonderlandClientEnvironment.RunAndExpectSuccess(
		t, "repo", "connect", "server",
		"--url", sp.BaseURL+"/",
		"--server-cert-fingerprint", sp.SHA256Fingerprint,
		"--override-username", "alice",
		"--override-hostname", "wonderland",
		"--password", "new-password",
	)
}

// Re-running "server acl enable" on a repository that still carries the
// pre-split legacy "own policies" default rule migrates just that rule to
// the split user/path rules, preserving custom ACL entries, instead of
// refusing with "ACLs already enabled" or requiring --reset.
func TestACLEnable_MigratesLegacyOwnPolicyRule(t *testing.T) {
	t.Parallel()

	env := testenv.NewCLITest(t, testenv.RepoFormatNotImportant, testenv.NewInProcRunner(t))
	defer env.RunAndExpectSuccess(t, "repo", "disconnect")

	env.RunAndExpectSuccess(t, "repo", "create", "filesystem", "--path", env.RepoDir, "--override-hostname=foo", "--override-username=foo")

	// Seed the legacy default rule (no policyType) as installed by older
	// versions, plus a custom entry that must survive the migration.
	env.RunAndExpectSuccess(t, "server", "acl", "add", "--user", "*@*", "--target", "type=policy,username=OWN_USER,hostname=OWN_HOST", "--access=FULL")
	env.RunAndExpectSuccess(t, "server", "acl", "add", "--user", "foo@bar", "--target", "type=snapshot", "--access=READ")
	require.Len(t, env.RunAndExpectSuccess(t, "server", "acl", "list"), 2)

	env.RunAndExpectSuccess(t, "server", "acl", "enable")

	lines := env.RunAndExpectSuccess(t, "server", "acl", "list")
	require.Len(t, lines, 3, "legacy rule must be replaced by two split rules")

	joined := strings.Join(lines, "\n")
	require.Contains(t, joined, "policyType=user")
	require.Contains(t, joined, "policyType=path")
	require.Contains(t, joined, "user:foo@bar access:READ target:type=snapshot")

	// No own-policy rule may remain without a policyType: TargetRule
	// prints map entries in arbitrary order, so check each line rather
	// than matching the legacy rule as a substring.
	for _, line := range lines {
		if strings.Contains(line, "username=OWN_USER") && strings.Contains(line, "hostname=OWN_HOST") {
			require.Contains(t, line, "policyType=", "own-policy rule without policyType (legacy rule) remains: %s", line)
		}
	}

	// Nothing left to migrate: a further enable is refused as before.
	env.RunAndExpectFailure(t, "server", "acl", "enable")
}
