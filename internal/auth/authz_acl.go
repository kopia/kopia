package auth

import (
	"context"
	"maps"
	"strings"
	"sync"
	"time"

	"github.com/pkg/errors"

	"github.com/kopia/kopia/internal/acl"
	"github.com/kopia/kopia/internal/clock"
	"github.com/kopia/kopia/internal/user"
	"github.com/kopia/kopia/repo"
	"github.com/kopia/kopia/repo/manifest"
	"github.com/kopia/kopia/snapshot"
	"github.com/kopia/kopia/snapshot/policy"
)

const defaultACLRefreshFrequency = 10 * time.Second

// ContentRule is a special target rule that targets contents instead of manifests.
//
//nolint:gochecknoglobals
var ContentRule = acl.TargetRule{
	manifest.TypeLabelKey: acl.ContentManifestType,
}

// anyUser matches any user at any host.
const anyUser = "*@*"

// DefaultACLs specifies default ACLs.
//
//nolint:gochecknoglobals
var DefaultACLs = []*acl.Entry{
	{
		// everybody can write contents
		User:   anyUser,
		Target: ContentRule,
		Access: acl.AccessLevelAppend,
	},
	{
		// everybody can read global policy.
		User: anyUser,
		Target: acl.TargetRule{
			manifest.TypeLabelKey:  policy.ManifestType,
			policy.PolicyTypeLabel: policy.PolicyTypeGlobal,
		},
		Access: AccessLevelRead,
	},
	{
		// users *@host can read own host's policy.
		User: anyUser,
		Target: acl.TargetRule{
			manifest.TypeLabelKey:  policy.ManifestType,
			policy.PolicyTypeLabel: policy.PolicyTypeHost,
			policy.HostnameLabel:   acl.OwnHost,
		},
		Access: AccessLevelRead,
	},
	{
		// username@hostname has full access to their own user policy.
		// policyType must be part of the rule: without it, a user could
		// label a policyType=global/host policy with their own
		// username/hostname and it would apply to every user.
		User: anyUser,
		Target: acl.TargetRule{
			manifest.TypeLabelKey:  policy.ManifestType,
			policy.PolicyTypeLabel: policy.PolicyTypeUser,
			policy.UsernameLabel:   acl.OwnUser,
			policy.HostnameLabel:   acl.OwnHost,
		},
		Access: acl.AccessLevelFull,
	},
	{
		// username@hostname has full access to their own path policies.
		User: anyUser,
		Target: acl.TargetRule{
			manifest.TypeLabelKey:  policy.ManifestType,
			policy.PolicyTypeLabel: policy.PolicyTypePath,
			policy.UsernameLabel:   acl.OwnUser,
			policy.HostnameLabel:   acl.OwnHost,
		},
		Access: acl.AccessLevelFull,
	},
	{
		// username@hostname has full access to their own snapshots
		User: anyUser,
		Target: acl.TargetRule{
			manifest.TypeLabelKey:  snapshot.ManifestType,
			snapshot.UsernameLabel: acl.OwnUser,
			snapshot.HostnameLabel: acl.OwnHost,
		},
		Access: acl.AccessLevelFull,
	},
	{
		// username@hostname has full access to their user account and can change password
		User: anyUser,
		Target: acl.TargetRule{
			manifest.TypeLabelKey:        user.ManifestType,
			user.UsernameAtHostnameLabel: acl.OwnUser + "@" + acl.OwnHost,
		},
		Access: acl.AccessLevelFull,
	},
}

type aclCache struct {
	aclRefreshFrequency time.Duration // +checklocksignore

	mu sync.Mutex
	// +checklocks:mu
	lastRep repo.Repository
	// +checklocks:mu
	nextRefreshTime time.Time
	// +checklocks:mu
	aclEntries []*acl.Entry
}

// Authorize returns authorization info based on ACLs stored in the repository falling back to legacy authorizer
// if no ACL entries are defined.
func (ac *aclCache) Authorize(ctx context.Context, rep repo.Repository, usernameAtHostname string) AuthorizationInfo {
	ac.mu.Lock()
	defer ac.mu.Unlock()

	parts := strings.Split(usernameAtHostname, "@")
	if len(parts) != 2 { //nolint:mnd
		return NoAccess()
	}

	u := parts[0]
	h := parts[1]

	if rep == ac.lastRep {
		// the server switched to another repository, discard cache.
		ac.aclEntries = nil
		ac.lastRep = rep

		// ensure ACL entries are reloaded below
		ac.nextRefreshTime = time.Time{}
	}

	// see if we're due for a refresh and refresh aclEntries
	if clock.Now().After(ac.nextRefreshTime) {
		ac.nextRefreshTime = clock.Now().Add(ac.aclRefreshFrequency)

		newMap, err := acl.LoadEntries(ctx, rep, ac.aclEntries)
		if err != nil {
			log(ctx).Errorf("unable to load aclEntries: %v", err)
		} else {
			ac.aclEntries = newMap
		}
	}

	if len(ac.aclEntries) == 0 {
		return legacyAuthorizationInfo{usernameAtHostname}
	}

	return aclEntriesAuthorizer{acl.EntriesForUser(narrowLegacyOwnPolicyEntries(ac.aclEntries), u, h), u, h}
}

func (ac *aclCache) Refresh(_ context.Context) error {
	ac.mu.Lock()
	defer ac.mu.Unlock()

	// ensure ACL entries are reloaded
	ac.nextRefreshTime = time.Time{}

	return nil
}

type aclEntriesAuthorizer struct {
	entries  []*acl.Entry
	username string
	hostname string
}

func (a aclEntriesAuthorizer) ContentAccessLevel() AccessLevel {
	return acl.EffectivePermissions(a.username, a.hostname, ContentRule, a.entries)
}

func (a aclEntriesAuthorizer) ManifestAccessLevel(labels map[string]string) AccessLevel {
	return acl.EffectivePermissions(a.username, a.hostname, labels, a.entries)
}

// legacyOwnPolicyTarget is the target of the pre-split "own policies"
// default ACL installed by older versions: type=policy plus the caller's
// own username/hostname, with no policyType. It granted FULL on
// policyType=global/host policies labeled with the caller's identity.
var legacyOwnPolicyTarget = acl.TargetRule{
	manifest.TypeLabelKey: policy.ManifestType,
	policy.UsernameLabel:  acl.OwnUser,
	policy.HostnameLabel:  acl.OwnHost,
}

func isLegacyOwnPolicyEntry(e *acl.Entry) bool {
	return e.User == anyUser && e.Access == acl.AccessLevelFull && maps.Equal(e.Target, legacyOwnPolicyTarget)
}

func existsEntry(entries []*acl.Entry, e *acl.Entry) bool {
	for _, o := range entries {
		if o.User == e.User && maps.Equal(o.Target, e.Target) {
			return true
		}
	}

	return false
}

// narrowLegacyOwnPolicyEntries expands the legacy "own policies" rule into
// the split user/path rules at authorization time. Repositories that have
// not run the migration (see MigrateLegacyDefaultACLs) are therefore safe
// as soon as the server is upgraded: the legacy rule can no longer grant
// FULL on policyType=global/host manifests. This is read-only and does not
// rewrite persisted entries.
func narrowLegacyOwnPolicyEntries(entries []*acl.Entry) []*acl.Entry {
	var result []*acl.Entry

	for _, e := range entries {
		if isLegacyOwnPolicyEntry(e) {
			result = append(result, splitOwnPolicyDefaults()...)
			continue
		}

		result = append(result, e)
	}

	return result
}

// splitOwnPolicyDefaults returns the split user/path own-policy rules from
// DefaultACLs, i.e. the replacements for the legacy own-policy rule.
func splitOwnPolicyDefaults() []*acl.Entry {
	var result []*acl.Entry

	for _, e := range DefaultACLs {
		if e.User != anyUser || e.Access != acl.AccessLevelFull {
			continue
		}

		if e.Target[manifest.TypeLabelKey] != policy.ManifestType ||
			e.Target[policy.UsernameLabel] != acl.OwnUser ||
			e.Target[policy.HostnameLabel] != acl.OwnHost ||
			(e.Target[policy.PolicyTypeLabel] != policy.PolicyTypeUser &&
				e.Target[policy.PolicyTypeLabel] != policy.PolicyTypePath) {
			continue
		}

		result = append(result, e)
	}

	return result
}

// MigrateLegacyDefaultACLs replaces the legacy "own policies" default ACL
// (see legacyOwnPolicyTarget) with the split user/path rules from
// DefaultACLs. Only that exact rule is touched: custom ACL entries and any
// other default entries are left as they are. It returns true if a legacy
// rule was found and replaced.
//
// The split rules are installed before the legacy rule is deleted, so a
// failure partway through leaves the repository in its previous (still
// migratable) state.
func MigrateLegacyDefaultACLs(ctx context.Context, rep repo.RepositoryWriter) (bool, error) {
	entries, err := acl.LoadEntries(ctx, rep, nil)
	if err != nil {
		return false, errors.Wrap(err, "unable to load ACL entries")
	}

	var legacy []*acl.Entry

	for _, e := range entries {
		if isLegacyOwnPolicyEntry(e) {
			legacy = append(legacy, e)
		}
	}

	if len(legacy) == 0 {
		return false, nil
	}

	// Install the split rules, skipping targets that already exist: a
	// custom entry for the same user/target (e.g. READ instead of FULL)
	// must be preserved, and AddACL would otherwise delete it in favor of
	// the FULL default. Skipping also makes a previous partial migration
	// safe to retry.
	for _, e := range splitOwnPolicyDefaults() {
		if existsEntry(entries, e) {
			continue
		}

		if err := acl.AddACL(ctx, rep, e, false); err != nil {
			return false, errors.Wrap(err, "unable to install split own-policy ACL")
		}
	}

	for _, e := range legacy {
		if err := rep.DeleteManifest(ctx, e.ManifestID); err != nil {
			return false, errors.Wrap(err, "unable to delete legacy own-policy ACL")
		}
	}

	return true, nil
}

// DefaultAuthorizer returns Authorizer that will fetch ACLs from the repository
// and evaluate them in the context of current user to determine their permission levels.
// It will fall back to legacy authorizer if no ACL entries are defined in the repository.
func DefaultAuthorizer() Authorizer {
	return &aclCache{
		aclRefreshFrequency: defaultACLRefreshFrequency,
	}
}
