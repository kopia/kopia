package auth_test

import (
	"context"
	"maps"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/internal/acl"
	"github.com/kopia/kopia/internal/auth"
	"github.com/kopia/kopia/internal/repotesting"
	"github.com/kopia/kopia/repo"
	"github.com/kopia/kopia/repo/manifest"
	"github.com/kopia/kopia/snapshot"
	"github.com/kopia/kopia/snapshot/policy"
)

var globalPolicyLabels = map[string]string{
	"type":       "policy",
	"policyType": "global",
}

var fooAtBarPathPolicy = map[string]string{
	"type":       "policy",
	"username":   "foo",
	"hostname":   "bar",
	"path":       "/path",
	"policyType": "path",
}

var fooAtBazPathPolicy = map[string]string{
	"type":       "policy",
	"username":   "foo",
	"hostname":   "baz",
	"path":       "/path",
	"policyType": "path",
}

var fooAtBarSnapshot = map[string]string{
	"type":     "snapshot",
	"username": "foo",
	"hostname": "bar",
	"path":     "/path",
}

var fooAtBazSnapshot = map[string]string{
	"type":     "snapshot",
	"username": "foo",
	"hostname": "baz",
	"path":     "/path",
}

var fooAtBarPolicy = map[string]string{
	"type":       "policy",
	"username":   "foo",
	"hostname":   "bar",
	"policyType": "user",
}

var fooAtBazPolicy = map[string]string{
	"type":       "policy",
	"username":   "foo",
	"hostname":   "baz",
	"policyType": "user",
}

var barPolicy = map[string]string{
	"type":       "policy",
	"hostname":   "bar",
	"policyType": "host",
}

var bazPolicy = map[string]string{
	"type":       "policy",
	"hostname":   "baz",
	"policyType": "host",
}

func TestNoAccess(t *testing.T) {
	na := auth.NoAccess()

	if got, want := na.ContentAccessLevel(), auth.AccessLevelNone; got != want {
		t.Errorf("invalid content access level: %v, want %v", got, want)
	}

	verifyManifestAccessLevel(t, na, globalPolicyLabels, auth.AccessLevelNone)
	verifyManifestAccessLevel(t, na, fooAtBarPathPolicy, auth.AccessLevelNone)
	verifyManifestAccessLevel(t, na, fooAtBazPathPolicy, auth.AccessLevelNone)
	verifyManifestAccessLevel(t, na, fooAtBarPolicy, auth.AccessLevelNone)
	verifyManifestAccessLevel(t, na, fooAtBazPolicy, auth.AccessLevelNone)
	verifyManifestAccessLevel(t, na, barPolicy, auth.AccessLevelNone)
	verifyManifestAccessLevel(t, na, bazPolicy, auth.AccessLevelNone)
	verifyManifestAccessLevel(t, na, fooAtBarSnapshot, auth.AccessLevelNone)
	verifyManifestAccessLevel(t, na, fooAtBazSnapshot, auth.AccessLevelNone)
}

func TestLegacyAuthorizer(t *testing.T) {
	ctx, env := repotesting.NewEnvironment(t, repotesting.FormatNotImportant)

	verifyLegacyAuthorizer(ctx, t, env.Repository, auth.LegacyAuthorizer())
}

// repository with no ACLs.
func TestDefaultAuthorizer_NoACLs(t *testing.T) {
	ctx, env := repotesting.NewEnvironment(t, repotesting.FormatNotImportant)

	verifyLegacyAuthorizer(ctx, t, env.Repository, auth.DefaultAuthorizer())
}

// repository with default ACLs.
func TestDefaultAuthorizer_DefaultACLs(t *testing.T) {
	ctx, env := repotesting.NewEnvironment(t, repotesting.FormatNotImportant)

	for _, e := range auth.DefaultACLs {
		require.NoError(t, acl.AddACL(ctx, env.RepositoryWriter, e, false))
	}

	verifyLegacyAuthorizer(ctx, t, env.Repository, auth.DefaultAuthorizer())
}

//nolint:thelper
func verifyLegacyAuthorizer(ctx context.Context, t *testing.T, rep repo.Repository, authorizer auth.Authorizer) {
	cases := []struct {
		usernameAtHost           string
		globalPolicyAccess       auth.AccessLevel
		fooAtBarPathPolicyAccess auth.AccessLevel
		fooAtBazPathPolicyAccess auth.AccessLevel
		fooAtBarPolicyAccess     auth.AccessLevel
		fooAtBazPolicyAccess     auth.AccessLevel
		barPolicyAccess          auth.AccessLevel
		bazPolicyAccess          auth.AccessLevel
		fooAtBarSnapshotAccess   auth.AccessLevel
		fooAtBazSnapshotAccess   auth.AccessLevel
	}{
		{
			usernameAtHost:           "foo@bar",
			globalPolicyAccess:       auth.AccessLevelRead,
			fooAtBarPathPolicyAccess: auth.AccessLevelFull, // full access to own path policies
			fooAtBazPathPolicyAccess: auth.AccessLevelNone,
			fooAtBarPolicyAccess:     auth.AccessLevelFull, // full access to own user policy
			fooAtBazPolicyAccess:     auth.AccessLevelNone,
			barPolicyAccess:          auth.AccessLevelRead, // read access to own host policy
			bazPolicyAccess:          auth.AccessLevelNone,
			fooAtBarSnapshotAccess:   auth.AccessLevelFull, // full access to own snapshot
			fooAtBazSnapshotAccess:   auth.AccessLevelNone,
		},
		{
			usernameAtHost:           "evil@bar",
			globalPolicyAccess:       auth.AccessLevelRead,
			fooAtBarPathPolicyAccess: auth.AccessLevelNone,
			fooAtBazPathPolicyAccess: auth.AccessLevelNone,
			fooAtBarPolicyAccess:     auth.AccessLevelNone,
			fooAtBazPolicyAccess:     auth.AccessLevelNone,
			barPolicyAccess:          auth.AccessLevelRead,
			bazPolicyAccess:          auth.AccessLevelNone,
			fooAtBarSnapshotAccess:   auth.AccessLevelNone,
			fooAtBazSnapshotAccess:   auth.AccessLevelNone,
		},
		{
			usernameAtHost:           "evil@elsewhere",
			globalPolicyAccess:       auth.AccessLevelRead,
			fooAtBarPathPolicyAccess: auth.AccessLevelNone,
			fooAtBazPathPolicyAccess: auth.AccessLevelNone,
			fooAtBarPolicyAccess:     auth.AccessLevelNone,
			fooAtBazPolicyAccess:     auth.AccessLevelNone,
			barPolicyAccess:          auth.AccessLevelNone,
			bazPolicyAccess:          auth.AccessLevelNone,
			fooAtBarSnapshotAccess:   auth.AccessLevelNone,
			fooAtBazSnapshotAccess:   auth.AccessLevelNone,
		},
	}

	for _, tc := range cases {
		t.Run(tc.usernameAtHost, func(t *testing.T) {
			a := authorizer.Authorize(ctx, rep, tc.usernameAtHost)

			if got, want := a.ContentAccessLevel(), auth.AccessLevelFull; got != want {
				t.Errorf("invalid content access level: %v, want %v", got, want)
			}

			verifyManifestAccessLevel(t, a, globalPolicyLabels, tc.globalPolicyAccess)
			verifyManifestAccessLevel(t, a, fooAtBarPathPolicy, tc.fooAtBarPathPolicyAccess)
			verifyManifestAccessLevel(t, a, fooAtBazPathPolicy, tc.fooAtBazPathPolicyAccess)
			verifyManifestAccessLevel(t, a, fooAtBarPolicy, tc.fooAtBarPolicyAccess)
			verifyManifestAccessLevel(t, a, fooAtBazPolicy, tc.fooAtBazPolicyAccess)
			verifyManifestAccessLevel(t, a, barPolicy, tc.barPolicyAccess)
			verifyManifestAccessLevel(t, a, bazPolicy, tc.bazPolicyAccess)
			verifyManifestAccessLevel(t, a, fooAtBarSnapshot, tc.fooAtBarSnapshotAccess)
			verifyManifestAccessLevel(t, a, fooAtBazSnapshot, tc.fooAtBazSnapshotAccess)
		})
	}
}

// Own username/hostname labels must only grant FULL on snapshots and
// own user/path policies -- never on other manifest types (type=acl,
// type=user) or on policyType=global/host policies. The labels are
// supplied by the client, so a user must not be able to label such a
// manifest with their own identity to gain write access to it.
func TestManifestAuthorization_OwnIdentityLabelsDoNotGrantOtherTypes(t *testing.T) {
	cases := []struct {
		name   string
		labels map[string]string
		want   auth.AccessLevel
	}{
		{"acl labeled as own", map[string]string{"type": "acl", "username": "foo", "hostname": "bar"}, auth.AccessLevelNone},
		{"user labeled as own", map[string]string{"type": "user", "username": "foo", "hostname": "bar"}, auth.AccessLevelNone},
		{"global policy labeled as own", map[string]string{"type": "policy", "policyType": "global", "username": "foo", "hostname": "bar"}, auth.AccessLevelRead},
		{"host policy labeled as own", map[string]string{"type": "policy", "policyType": "host", "username": "foo", "hostname": "bar"}, auth.AccessLevelRead},
		{"own snapshot", fooAtBarSnapshot, auth.AccessLevelFull},
		{"own user policy", fooAtBarPolicy, auth.AccessLevelFull},
		{"own path policy", fooAtBarPathPolicy, auth.AccessLevelFull},
	}

	ctx, env := repotesting.NewEnvironment(t, repotesting.FormatNotImportant)

	check := func(t *testing.T, authorizer auth.Authorizer) {
		t.Helper()

		a := authorizer.Authorize(ctx, env.RepositoryWriter, "foo@bar")

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				verifyManifestAccessLevel(t, a, tc.labels, tc.want)
			})
		}
	}

	t.Run("legacy", func(t *testing.T) {
		check(t, auth.LegacyAuthorizer())
	})

	t.Run("default ACLs", func(t *testing.T) {
		for _, e := range auth.DefaultACLs {
			require.NoError(t, acl.AddACL(ctx, env.RepositoryWriter, e, false))
		}

		check(t, auth.DefaultAuthorizer())
	})
}

// Repositories seeded with the pre-split "own policies" default rule must
// be migrated by MigrateLegacyDefaultACLs: the rule is replaced by the
// split user/path rules, custom entries are preserved, and the migration
// is idempotent.
func TestMigrateLegacyDefaultACLs(t *testing.T) {
	ctx, env := repotesting.NewEnvironment(t, repotesting.FormatNotImportant)

	legacy := &acl.Entry{
		User: "*@*",
		Target: acl.TargetRule{
			manifest.TypeLabelKey: policy.ManifestType,
			policy.UsernameLabel:  acl.OwnUser,
			policy.HostnameLabel:  acl.OwnHost,
		},
		Access: acl.AccessLevelFull,
	}

	custom := &acl.Entry{
		User:   "foo@bar",
		Target: acl.TargetRule{manifest.TypeLabelKey: snapshot.ManifestType},
		Access: acl.AccessLevelRead,
	}

	require.NoError(t, acl.AddACL(ctx, env.RepositoryWriter, legacy, false))
	require.NoError(t, acl.AddACL(ctx, env.RepositoryWriter, custom, false))

	// Authorization already narrows the legacy rule, so the global policy
	// labeled with the caller's identity grants nothing even before
	// migration (see TestDefaultAuthorizer_NarrowsLegacyOwnPolicyRule).
	// Migration is still required to clean up the persisted rule.
	a := auth.DefaultAuthorizer().Authorize(ctx, env.RepositoryWriter, "foo@bar")
	verifyManifestAccessLevel(t, a, map[string]string{
		"type": "policy", "policyType": "global", "username": "foo", "hostname": "bar",
	}, auth.AccessLevelNone)

	migrated, err := auth.MigrateLegacyDefaultACLs(ctx, env.RepositoryWriter)
	require.NoError(t, err)
	require.True(t, migrated)

	entries, err := acl.LoadEntries(ctx, env.RepositoryWriter, nil)
	require.NoError(t, err)
	require.Len(t, entries, 3, "legacy rule must be replaced by two split rules, custom entry preserved")

	for _, e := range entries {
		require.False(t, maps.Equal(e.Target, acl.TargetRule{
			manifest.TypeLabelKey: policy.ManifestType,
			policy.UsernameLabel:  acl.OwnUser,
			policy.HostnameLabel:  acl.OwnHost,
		}), "legacy own-policy rule must be gone")
	}

	// The split rules must be present for both user and path policies.
	for _, pt := range []string{policy.PolicyTypeUser, policy.PolicyTypePath} {
		want := acl.TargetRule{
			manifest.TypeLabelKey:  policy.ManifestType,
			policy.PolicyTypeLabel: pt,
			policy.UsernameLabel:   acl.OwnUser,
			policy.HostnameLabel:   acl.OwnHost,
		}

		found := false

		for _, e := range entries {
			if e.User == "*@*" && e.Access == acl.AccessLevelFull && maps.Equal(e.Target, want) {
				found = true
			}
		}

		require.True(t, found, "split rule for policyType %q missing", pt)
	}

	// Custom entry preserved, and the vulnerability is gone while own
	// user/path policies remain writable. (No global-read default was
	// seeded, so a global policy now grants nothing to foo@bar.)
	a = auth.DefaultAuthorizer().Authorize(ctx, env.RepositoryWriter, "foo@bar")
	verifyManifestAccessLevel(t, a, map[string]string{
		"type": "policy", "policyType": "global", "username": "foo", "hostname": "bar",
	}, auth.AccessLevelNone)
	verifyManifestAccessLevel(t, a, fooAtBarPolicy, auth.AccessLevelFull)
	verifyManifestAccessLevel(t, a, fooAtBarPathPolicy, auth.AccessLevelFull)

	migrated, err = auth.MigrateLegacyDefaultACLs(ctx, env.RepositoryWriter)
	require.NoError(t, err)
	require.False(t, migrated, "migration must be a no-op once the legacy rule is gone")
}

// An unmigrated repository that still carries the legacy own-policy rule
// must be safe at authorization time: the legacy rule is narrowed to the
// split user/path rules when entries are evaluated, so a global policy
// labeled with the caller's identity no longer grants FULL.
func TestDefaultAuthorizer_NarrowsLegacyOwnPolicyRule(t *testing.T) {
	ctx, env := repotesting.NewEnvironment(t, repotesting.FormatNotImportant)

	require.NoError(t, acl.AddACL(ctx, env.RepositoryWriter, &acl.Entry{
		User: "*@*",
		Target: acl.TargetRule{
			manifest.TypeLabelKey: policy.ManifestType,
			policy.UsernameLabel:  acl.OwnUser,
			policy.HostnameLabel:  acl.OwnHost,
		},
		Access: acl.AccessLevelFull,
	}, false))

	a := auth.DefaultAuthorizer().Authorize(ctx, env.RepositoryWriter, "foo@bar")

	verifyManifestAccessLevel(t, a, map[string]string{
		"type": "policy", "policyType": "global", "username": "foo", "hostname": "bar",
	}, auth.AccessLevelNone)
	verifyManifestAccessLevel(t, a, fooAtBarPolicy, auth.AccessLevelFull)
	verifyManifestAccessLevel(t, a, fooAtBarPathPolicy, auth.AccessLevelFull)
}

// Migration must not upgrade a custom weaker rule that shares a split
// target with a default rule: AddACL would delete it in favor of the FULL
// default, so such targets are skipped instead.
func TestMigrateLegacyDefaultACLs_PreservesOverlappingCustomRule(t *testing.T) {
	ctx, env := repotesting.NewEnvironment(t, repotesting.FormatNotImportant)

	require.NoError(t, acl.AddACL(ctx, env.RepositoryWriter, &acl.Entry{
		User: "*@*",
		Target: acl.TargetRule{
			manifest.TypeLabelKey: policy.ManifestType,
			policy.UsernameLabel:  acl.OwnUser,
			policy.HostnameLabel:  acl.OwnHost,
		},
		Access: acl.AccessLevelFull,
	}, false))

	// Custom rule deliberately weaker than the user-policy default.
	require.NoError(t, acl.AddACL(ctx, env.RepositoryWriter, &acl.Entry{
		User: "*@*",
		Target: acl.TargetRule{
			manifest.TypeLabelKey:  policy.ManifestType,
			policy.PolicyTypeLabel: policy.PolicyTypeUser,
			policy.UsernameLabel:   acl.OwnUser,
			policy.HostnameLabel:   acl.OwnHost,
		},
		Access: acl.AccessLevelRead,
	}, false))

	migrated, err := auth.MigrateLegacyDefaultACLs(ctx, env.RepositoryWriter)
	require.NoError(t, err)
	require.True(t, migrated)

	entries, err := acl.LoadEntries(ctx, env.RepositoryWriter, nil)
	require.NoError(t, err)
	require.Len(t, entries, 2, "legacy rule replaced by path rule only; custom user rule preserved")

	for _, e := range entries {
		require.False(t, isLegacyShape(e), "legacy own-policy rule must be gone: %+v", e)
	}

	// Custom user rule still READ, path rule installed as FULL default.
	require.Contains(t, entriesByTarget(entries, policy.PolicyTypeUser), acl.AccessLevelRead)
	require.Contains(t, entriesByTarget(entries, policy.PolicyTypePath), acl.AccessLevelFull)
}

func isLegacyShape(e *acl.Entry) bool {
	return e.User == "*@*" && e.Access == acl.AccessLevelFull && maps.Equal(e.Target, acl.TargetRule{
		manifest.TypeLabelKey: policy.ManifestType,
		policy.UsernameLabel:  acl.OwnUser,
		policy.HostnameLabel:  acl.OwnHost,
	})
}

func entriesByTarget(entries []*acl.Entry, policyType string) []acl.AccessLevel {
	var result []acl.AccessLevel

	for _, e := range entries {
		if e.Target[policy.PolicyTypeLabel] == policyType {
			result = append(result, e.Access)
		}
	}

	return result
}

func verifyManifestAccessLevel(t *testing.T, a auth.AuthorizationInfo, labels map[string]string, wantLevel auth.AccessLevel) {
	t.Helper()

	if got, want := a.ManifestAccessLevel(labels), wantLevel; got != want {
		t.Errorf("invalid access level to %v: %v, want %v", labels, got, want)
	}
}
