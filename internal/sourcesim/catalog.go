package sourcesim

import "strings"

// Software, vulnerabilities and Intune policies. A device installs six catalog
// products. Intune detected apps carry a version. Defender's software inventory
// does not, so those rows join on product name, and a CVE joins both to Spotlight.

type software struct {
	Name, Vendor string
	Versions     [2]string
}

type vulnerability struct {
	CVE, Name, Severity string
	Score               float64
	Product             int
}

var softwareCatalog = []software{
	{"Google Chrome", "Google LLC", [2]string{"131.0.6778.85", "130.0.6723.116"}},
	{"Microsoft Edge", "Microsoft Corporation", [2]string{"131.0.2903.63", "130.0.2849.80"}},
	{"Microsoft 365 Apps", "Microsoft Corporation", [2]string{"16.0.17928.20216", "16.0.17830.20166"}},
	{"Zoom Workplace", "Zoom Communications, Inc.", [2]string{"6.2.6", "6.1.11"}},
	{"Slack", "Slack Technologies LLC", [2]string{"4.41.105", "4.40.126"}},
	{"Visual Studio Code", "Microsoft Corporation", [2]string{"1.95.3", "1.94.2"}},
	{"1Password", "AgileBits", [2]string{"8.10.56", "8.10.48"}},
	{"CrowdStrike Falcon Sensor", "CrowdStrike", [2]string{"7.19.19507", "7.18.19108"}},
	{"Microsoft Defender", "Microsoft Corporation", [2]string{"4.18.24090.11", "4.18.24080.9"}},
	{"Adobe Acrobat", "Adobe", [2]string{"24.004.20219", "24.003.20112"}},
	{"Python", "Python Software Foundation", [2]string{"3.12.7", "3.11.9"}},
	{"OpenSSL", "OpenSSL Software Foundation", [2]string{"3.0.15", "3.0.14"}},
}

var vulnCatalog = []vulnerability{
	{"CVE-2024-4947", "Chrome type confusion", "High", 8.8, 0},
	{"CVE-2024-21412", "Internet shortcut security feature bypass", "High", 8.1, 1},
	{"CVE-2024-21413", "Outlook Moniker Link", "Critical", 9.8, 2},
	{"CVE-2024-38200", "Office spoofing", "Medium", 6.5, 2},
	{"CVE-2025-27425", "Zoom denial of service", "Medium", 5.3, 3},
	{"CVE-2024-49039", "Windows task scheduler elevation", "High", 8.8, 8},
	{"CVE-2024-4741", "OpenSSL use after free", "High", 7.5, 11},
	{"CVE-2023-4863", "libwebp heap buffer overflow", "Critical", 8.8, 0},
}

type DetectedApp struct {
	ID          string `json:"id"`
	DisplayName string `json:"displayName"`
	Version     string `json:"version"`
	Publisher   string `json:"publisher"`
	SizeInByte  int64  `json:"sizeInByte"`
	DeviceCount int64  `json:"deviceCount"`
	Platform    string `json:"platform"`
}

type DefenderSoftware struct {
	ID              string  `json:"id"`
	Name            string  `json:"name"`
	Vendor          string  `json:"vendor"`
	Weaknesses      int     `json:"weaknesses"`
	PublicExploit   bool    `json:"publicExploit"`
	ActiveAlert     bool    `json:"activeAlert"`
	ExposedMachines int64   `json:"exposedMachines"`
	ImpactScore     float64 `json:"impactScore"`
}

type DefenderVuln struct {
	ID              string   `json:"id"`
	Name            string   `json:"name"`
	Description     string   `json:"description"`
	Severity        string   `json:"severity"`
	CVSSV3          float64  `json:"cvssV3"`
	ExposedMachines int64    `json:"exposedMachines"`
	PublishedOn     string   `json:"publishedOn"`
	UpdatedOn       string   `json:"updatedOn"`
	PublicExploit   bool     `json:"publicExploit"`
	ExploitVerified bool     `json:"exploitVerified"`
	ExploitInKit    bool     `json:"exploitInKit"`
	ExploitTypes    []string `json:"exploitTypes"`
	ExploitUris     []string `json:"exploitUris"`
}

type IntunePolicy struct {
	ODataType   string `json:"@odata.type"`
	ID          string `json:"id"`
	DisplayName string `json:"displayName"`
	Description string `json:"description"`
	Version     int    `json:"version"`
}

type PolicyAssignment struct {
	ID     string `json:"id"`
	Source string `json:"source"`
	Target struct {
		ODataType string `json:"@odata.type"`
		GroupID   string `json:"groupId"`
	} `json:"target"`
}

type CrowdStrikeDevice struct {
	DeviceID           string `json:"device_id"`
	CID                string `json:"cid"`
	SerialNumber       string `json:"serial_number"`
	Hostname           string `json:"hostname"`
	PlatformName       string `json:"platform_name"`
	OSVersion          string `json:"os_version"`
	OSProductName      string `json:"os_product_name"`
	OSBuild            string `json:"os_build"`
	SystemManufacturer string `json:"system_manufacturer"`
	SystemProductName  string `json:"system_product_name"`
	ProductTypeDesc    string `json:"product_type_desc"`
	Status             string `json:"status"`
	AgentVersion       string `json:"agent_version"`
	ExternalIP         string `json:"external_ip"`
	LocalIP            string `json:"local_ip"`
	MACAddress         string `json:"mac_address"`
	FirstSeen          string `json:"first_seen"`
	LastSeen           string `json:"last_seen"`
}

type SpotlightVuln struct {
	ID              string `json:"id"`
	CID             string `json:"cid"`
	AID             string `json:"aid"`
	VulnerabilityID string `json:"vulnerability_id"`
	Status          string `json:"status"`
	Created         string `json:"created_timestamp"`
	Updated         string `json:"updated_timestamp"`
	HostInfo        struct {
		Hostname string `json:"hostname"`
		LocalIP  string `json:"local_ip"`
		Platform string `json:"platform"`
		OS       string `json:"os_version"`
	} `json:"host_info"`
}

func (w *World) recordCatalog(collection string, index int64) (any, bool) {
	switch collection {
	case collectionDetectedApps:
		return w.detectedApp(index), true
	case collectionDefenderSoftware:
		return w.defenderSoftware(index), true
	case collectionVulns:
		return w.defenderVuln(index), true
	case collectionCrowdVulns:
		return w.spotlight(index)
	case collectionPolicies:
		return w.policy(index), true
	case collectionPolicyAssign:
		return w.policyAssignment(index)
	case collectionGroups:
		return w.graphGroup(index), true
	case collectionRoleAssignments:
		if !roleHolder(index) {
			return nil, false
		}
		return w.roleAssignment(index), true
	case collectionEC2:
		return w.ec2Instance(index), true
	case collectionVPC:
		return w.vpc(index), true
	case collectionSubnets:
		return w.subnet(index), true
	case collectionIAMUsers:
		if !iamUser(index) {
			return nil, false
		}
		return w.iamUser(index), true
	case collectionGCPInstances:
		return w.gcpInstance(index), true
	case collectionGCPNetworks:
		return w.gcpNetwork(index), true
	case collectionGCPSubnets:
		return w.gcpSubnet(index), true
	case collectionGCPIAM:
		if !gcpBinding(index) {
			return nil, false
		}
		return w.gcpBinding(index), true
	default:
		return nil, false
	}
}

func (w *World) detectedApp(index int64) DetectedApp {
	product, version := catalogEntry(index)
	return DetectedApp{
		ID: guid(w.Scenario.Seed, "detected-app", index), DisplayName: product.Name, Version: version,
		Publisher: product.Vendor, SizeInByte: 50_000_000, Platform: detectedPlatform(index), DeviceCount: w.installCount(index),
	}
}

func (w *World) defenderSoftware(index int64) DefenderSoftware {
	product, version := catalogEntry(index)
	weaknesses := 0
	for _, vuln := range vulnCatalog {
		if vuln.Product == int(index/2) {
			weaknesses++
		}
	}
	return DefenderSoftware{
		ID: softwareID(product.Vendor, product.Name, version), Name: product.Name, Vendor: product.Vendor,
		Weaknesses: weaknesses, PublicExploit: weaknesses > 0, ExposedMachines: w.installCount(index),
		ImpactScore: float64(weaknesses) + 0.4,
	}
}

func osBuild(version string) string {
	if strings.HasPrefix(version, "10.0.") {
		return "26100"
	}
	return ""
}

func softwareID(vendor, name, version string) string {
	return token(vendor) + "-_-" + token(name) + "-" + token(version)
}

func token(value string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(value) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		}
	}
	if b.Len() == 0 {
		return "item"
	}
	return b.String()
}

func (w *World) defenderVuln(index int64) DefenderVuln {
	vuln := vulnCatalog[int(index)]
	return DefenderVuln{
		ID: vuln.CVE, Name: vuln.Name, Description: vuln.Name, Severity: vuln.Severity, CVSSV3: vuln.Score,
		ExposedMachines: w.exposed(vuln.Product), PublishedOn: "2024-01-15T00:00:00Z", UpdatedOn: "2024-06-01T00:00:00Z",
		PublicExploit: weaknessesPublic(vuln.CVE), ExploitTypes: []string{}, ExploitUris: []string{},
	}
}

func weaknessesPublic(cve string) bool {
	return strings.HasPrefix(cve, "CVE-")
}

func (w *World) policy(index int64) IntunePolicy {
	names := []string{"Windows compliance", "macOS compliance", "Disk encryption", "Defender antivirus", "Screen lock", "Firewall", "Browser baseline", "Application control"}
	return IntunePolicy{
		ODataType: "#microsoft.graph.windows10CompliancePolicy", ID: guid(w.Scenario.Seed, "intune-policy", index),
		DisplayName: names[int(index)], Description: names[int(index)] + " baseline", Version: 1,
	}
}

func (w *World) policyAssignment(index int64) (PolicyAssignment, bool) {
	policy, group := index/departments, index%departments
	if policy%2 != group%2 {
		return PolicyAssignment{}, false
	}
	assignment := PolicyAssignment{ID: guid(w.Scenario.Seed, "policy-assignment", index), Source: "direct"}
	assignment.Target.ODataType = "#microsoft.graph.groupAssignmentTarget"
	assignment.Target.GroupID = guid(w.Scenario.Seed, "entra-group", group)
	return assignment, true
}

func (w *World) crowdStrikeDevice(index int64) CrowdStrikeDevice {
	osName, version := deviceOS(index)
	device := CrowdStrikeDevice{
		DeviceID: crowdID(w.Scenario.Seed, index), CID: digest(w.Scenario.Seed, "falcon-cid", 0)[:32],
		Hostname: hostname(index), PlatformName: falconPlatform(osName), OSVersion: version,
		OSProductName: osName, OSBuild: osBuild(version), SystemManufacturer: manufacturer(osName, index), SystemProductName: model(osName, index),
		ProductTypeDesc: "Workstation", Status: "normal", AgentVersion: "7.19.19507",
		ExternalIP: "192.0.2.10", LocalIP: "10.24.0.10", MACAddress: "00-11-22-33-44-55",
		FirstSeen: stamp(w.Scenario.clock(), 160+index%800), LastSeen: stamp(w.Scenario.clock(), index%40),
	}
	if index < w.Scenario.Devices {
		device.SerialNumber = serialNumber(index)
	} else {
		local := index - w.Scenario.Devices
		device.Hostname = "CS-" + pad(local)
		device.SerialNumber = "CS" + pad(local)
		device.PlatformName = "Windows"
	}
	return device
}

func (w *World) spotlight(index int64) (SpotlightVuln, bool) {
	local := index
	inTail := index >= w.Scenario.Devices
	if inTail {
		local = index - w.Scenario.Devices
		if local >= w.Scenario.onlyCrowdStrike() || local%3 != 0 {
			return SpotlightVuln{}, false
		}
	} else if !crowdVuln(index) {
		return SpotlightVuln{}, false
	}
	host := w.crowdStrikeDevice(index)
	vuln := vulnCatalog[int(index)%len(vulnCatalog)]
	item := SpotlightVuln{
		ID: digest(w.Scenario.Seed, "spotlight", index)[:32], CID: host.CID, AID: host.DeviceID,
		VulnerabilityID: vuln.CVE, Status: "open", Created: stamp(w.Scenario.clock(), 3),
		Updated: stamp(w.Scenario.clock(), 1),
	}
	item.HostInfo.Hostname = host.Hostname
	item.HostInfo.LocalIP = host.LocalIP
	item.HostInfo.Platform = host.PlatformName
	item.HostInfo.OS = host.OSVersion
	return item, true
}

func catalogEntry(index int64) (software, string) {
	product := softwareCatalog[int(index/2)]
	return product, product.Versions[int(index%2)]
}

func deviceInstalls(index, appIndex int64) bool {
	if int(index%2) != int(appIndex%2) {
		return false
	}
	product := int(appIndex / 2)
	base := int(index % int64(len(softwareCatalog)))
	for slot := 0; slot < appsPerDevice; slot++ {
		if (base+slot)%len(softwareCatalog) == product {
			return true
		}
	}
	return false
}

func (w *World) installCount(appIndex int64) int64 {
	shared := countWhere(w.Scenario.Devices, func(d int64) bool {
		return inIntune(d) && deviceInstalls(d, appIndex)
	})
	var tail int64
	for i := w.Scenario.Devices; i < w.Scenario.Devices+w.Scenario.onlyIntune(); i++ {
		if deviceInstalls(i, appIndex) {
			tail++
		}
	}
	return shared + tail
}

func (w *World) exposed(product int) int64 {
	return countWhere(w.Scenario.Devices, func(d int64) bool {
		return inDefender(d) && deviceInstalls(d, int64(product*2))
	})
}

func detectedPlatform(index int64) string {
	switch index % 10 {
	case 6, 7:
		return "macOS"
	case 8:
		return "ios"
	case 9:
		return "androidWorkProfile"
	default:
		return "windows"
	}
}

func falconPlatform(osName string) string {
	if osName == "macOS" {
		return "Mac"
	}
	return "Windows"
}

func crowdID(seed uint64, index int64) string {
	return digest(seed, "crowd-device", index)[:32]
}
