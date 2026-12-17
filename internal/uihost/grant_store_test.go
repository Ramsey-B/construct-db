package uihost

import "testing"

func TestGrantVocabularyAndOwnerBoundary(t *testing.T) {
	identity := Identity{TenantID: "tenant-a", UserID: "owner-a"}
	valid := []Grant{
		{PrincipalType: "tenant", PrincipalID: "tenant-a", Role: "viewer"},
		{PrincipalType: "user", PrincipalID: "user-b", Role: "editor"},
		{PrincipalType: "group", PrincipalID: "operators", Role: "viewer"},
	}
	for _, grant := range valid {
		if !validGrant(identity, identity.UserID, grant) {
			t.Fatalf("valid grant rejected: %#v", grant)
		}
	}
	for _, grant := range []Grant{
		{PrincipalType: "tenant", PrincipalID: "tenant-b", Role: "viewer"},
		{PrincipalType: "user", PrincipalID: "owner-a", Role: "editor"},
		{PrincipalType: "user", PrincipalID: "user-b", Role: "owner"},
		{PrincipalType: "unknown", PrincipalID: "user-b", Role: "viewer"},
	} {
		if validGrant(identity, identity.UserID, grant) {
			t.Fatalf("invalid grant accepted: %#v", grant)
		}
	}
}
