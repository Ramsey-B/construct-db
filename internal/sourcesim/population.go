package sourcesim

func (w *World) fillCounts() {
	s := w.Scenario
	w.counts = map[string]int64{
		collectionUsers:            countWhere(s.People, inEntraUser) + s.onlyEntraUsers(),
		collectionOkta:             countWhere(s.People, inOkta) + s.onlyOktaUsers(),
		collectionWorkspace:        countWhere(s.People, inWorkspace) + s.onlyWorkspaceUsers(),
		collectionDevices:          countWhere(s.Devices, inEntraDevice),
		collectionIntune:           countWhere(s.Devices, inIntune) + s.onlyIntune(),
		collectionDefender:         countWhere(s.Devices, inDefender) + s.onlyDefender(),
		collectionCrowdStrike:      countWhere(s.Devices, inCrowdStrike) + s.onlyCrowdStrike(),
		collectionChromeOS:         s.chromeOSDevices(),
		collectionDetectedApps:     int64(len(softwareCatalog) * 2),
		collectionDefenderSoftware: int64(len(softwareCatalog) * 2),
		collectionVulns:            int64(len(vulnCatalog)),
		collectionCrowdVulns:       countWhere(s.Devices, crowdVuln) + modHits(s.onlyCrowdStrike(), 3),
		collectionPolicies:         policies,
		collectionPolicyAssign:     policies * departments / 2,
		collectionGroups:           departments,
		collectionRoleAssignments:  countWhere(s.People, roleHolder),
		collectionEC2:              awsInstanceCount,
		collectionVPC:              awsVPCCount,
		collectionSubnets:          awsSubnetCount,
		collectionIAMUsers:         countWhere(s.People, iamUser),
		collectionGCPInstances:     gcpInstanceCount,
		collectionGCPNetworks:      gcpProjects,
		collectionGCPSubnets:       gcpSubnetCount,
		collectionGCPIAM:           countWhere(s.People, gcpBinding),
	}
}

func (w *World) span(collection string) int64 {
	s := w.Scenario
	switch collection {
	case collectionUsers:
		return s.People + s.onlyEntraUsers()
	case collectionOkta:
		return s.People + s.onlyOktaUsers()
	case collectionWorkspace:
		return s.People + s.onlyWorkspaceUsers()
	case collectionDevices:
		return s.Devices
	case collectionIntune:
		return s.Devices + s.onlyIntune()
	case collectionDefender:
		return s.Devices + s.onlyDefender()
	case collectionCrowdStrike:
		return s.Devices + s.onlyCrowdStrike()
	case collectionChromeOS:
		return s.chromeOSDevices()
	case collectionDetectedApps, collectionDefenderSoftware:
		return int64(len(softwareCatalog) * 2)
	case collectionVulns:
		return int64(len(vulnCatalog))
	case collectionCrowdVulns:
		return s.Devices + s.onlyCrowdStrike()
	case collectionPolicies:
		return policies
	case collectionPolicyAssign:
		return policies * departments
	case collectionGroups:
		return departments
	case collectionRoleAssignments, collectionIAMUsers, collectionGCPIAM:
		return s.People
	case collectionEC2:
		return awsInstanceCount
	case collectionVPC:
		return awsVPCCount
	case collectionSubnets:
		return awsSubnetCount
	case collectionGCPInstances:
		return gcpInstanceCount
	case collectionGCPNetworks:
		return gcpProjects
	case collectionGCPSubnets:
		return gcpSubnetCount
	default:
		return 0
	}
}

func roleHolder(p int64) bool { return inEntraUser(p) && p%40 == 0 }
func iamUser(p int64) bool    { return inEntraUser(p) && p%10 == 1 }
func gcpBinding(p int64) bool { return inWorkspace(p) && p%10 == 0 }
func crowdVuln(d int64) bool  { return inCrowdStrike(d) && d%3 == 0 }

func modHits(n, mod int64) int64 {
	if n <= 0 {
		return 0
	}
	return (n-1)/mod + 1
}
