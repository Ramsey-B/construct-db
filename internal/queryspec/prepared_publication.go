package queryspec

// PreparedPublication is trusted host evidence, not a plan option. Admission
// supplies it only after checking the complete immutable publication and while
// execution will hold its reclamation protection. Field compatibility alone
// does not establish source scope, population, uniqueness or ownership.
// Private value fields prevent a request/cursor from serializing authority.
type PreparedPublication struct {
	artifact           ScalarArtifact
	tenant, collection string
}

func NewPreparedPublication(a ScalarArtifact, layout []Projection, tenant, collection string) (*PreparedPublication, error) {
	if tenant == "" || collection == "" || !ValidProjectionLayout(layout) || !a.ValidFor(a.TableUUID, a.SnapshotID, layout) {
		return nil, ErrPlan
	}
	return &PreparedPublication{artifact: a, tenant: tenant, collection: collection}, nil
}

func (p *PreparedPublication) Covers(a ScalarArtifact, tenant, collection string) bool {
	return p != nil && p.tenant != "" && p.tenant == tenant && p.collection == collection && p.artifact == a
}
