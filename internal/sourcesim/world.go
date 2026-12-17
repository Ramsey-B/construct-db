// Package sourcesim is the seeded vendor API used while real APIs are unavailable.
// Records are a function of the scenario seed and an index, so a page costs one
// page of memory however large the population is.
package sourcesim

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"sync"
	"time"
)

// Reference is the fixed clock for every timestamp. Moving it would change
// every response, so scenarios that need another instant set it explicitly.
var Reference = time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)

const (
	collectionUsers            = "users"
	collectionOkta             = "oktaUsers"
	collectionWorkspace        = "workspaceUsers"
	collectionDevices          = "devices"
	collectionIntune           = "managedDevices"
	collectionDefender         = "machines"
	collectionCrowdStrike      = "crowdStrikeDevices"
	collectionChromeOS         = "chromeosDevices"
	collectionDetectedApps     = "detectedApps"
	collectionDefenderSoftware = "defenderSoftware"
	collectionVulns            = "vulnerabilities"
	collectionCrowdVulns       = "crowdStrikeVulns"
	collectionPolicies         = "deviceConfigurations"
	collectionPolicyAssign     = "policyAssignments"
	collectionGroups           = "groups"
	collectionRoleAssignments  = "roleAssignments"
	collectionEC2              = "ec2Instances"
	collectionVPC              = "vpcs"
	collectionSubnets          = "subnets"
	collectionIAMUsers         = "iamUsers"
	collectionGCPInstances     = "gcpInstances"
	collectionGCPNetworks      = "gcpNetworks"
	collectionGCPSubnets       = "gcpSubnetworks"
	collectionGCPIAM           = "gcpIamBindings"

	departments   = 6
	policies      = 8
	appsPerDevice = 6
)

// Scenario is the whole input to a world. Equal scenarios produce equal bytes.
type Scenario struct {
	Seed    uint64
	People  int64
	Devices int64
	// Token is the secret a client must present. Bearer works for every vendor.
	// Okta also accepts SSWS, AWS accepts an AWS4 Credential of this access key,
	// and the token endpoints issue it as an access_token. Empty disables the check.
	Token string
	// Generation 0 is the stable world. A later generation drops a slice of
	// records and moves timestamps forward by that many hours.
	Generation int64
	// CursorTTL makes opaque cursors expire. Zero cursors stay valid.
	CursorTTL time.Duration
	Faults    Faults
	Now       time.Time
}

// Faults are decided from the seed and the request, so repeating a request
// repeats the failure.
type Faults struct {
	// OutagePercent is the share of distinct requests that receive 503.
	OutagePercent int
	// RateLimitPercent is the share that receive 429, among those not in outage.
	RateLimitPercent int
	RetryAfter       int
}

func (s Scenario) validate() error {
	if s.People < 0 || s.Devices < 0 {
		return fmt.Errorf("populations must be zero or positive")
	}
	if s.Devices > 0 && s.People == 0 {
		return fmt.Errorf("devices need at least one person to own them")
	}
	if s.Faults.OutagePercent < 0 || s.Faults.OutagePercent > 100 || s.Faults.RateLimitPercent < 0 || s.Faults.RateLimitPercent > 100 {
		return fmt.Errorf("fault percents must be between 0 and 100")
	}
	return nil
}

func (s Scenario) clock() time.Time {
	base := Reference
	if !s.Now.IsZero() {
		base = s.Now.UTC()
	}
	if s.Generation > 0 {
		base = base.Add(time.Duration(s.Generation) * time.Hour)
	}
	return base
}

// World is a scenario plus the counts derived from its membership rules.
type World struct {
	mu       sync.RWMutex
	Scenario Scenario
	counts   map[string]int64
}

func New(s Scenario) (*World, error) {
	if err := s.validate(); err != nil {
		return nil, err
	}
	w := &World{Scenario: s}
	w.rebuildCounts()
	return w, nil
}

// SetGeneration moves the world. Generation 0 restores the stable population.
func (w *World) SetGeneration(n int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.Scenario.Generation = n
	w.rebuildCounts()
}

func (w *World) rebuildCounts() {
	w.fillCounts()
	if w.Scenario.Generation <= 0 {
		return
	}
	for name := range w.counts {
		var n int64
		for i := int64(0); i < w.span(name); i++ {
			if _, ok := w.record(name, i); ok {
				n++
			}
		}
		w.counts[name] = n
	}
}

func (w *World) removed(index int64) bool {
	g := w.Scenario.Generation
	return g > 0 && index%17 == (g-1)%17
}

// Membership is periodic in the index, so the count of a large population is
// one period of predicate checks rather than a scan. The period is the least
// common multiple of the moduli the predicates use.
func countWhere(n int64, pred func(int64) bool) int64 {
	const period int64 = 3 * 4 * 5 * 2 * 13 // lcm of 3, 4, 5, 10 and 13
	if n <= 0 {
		return 0
	}
	var inPeriod int64
	for i := int64(0); i < period; i++ {
		if pred(i) {
			inPeriod++
		}
	}
	full, rem := n/period, int64(0)
	for i := full * period; i < n; i++ {
		if pred(i) {
			rem++
		}
	}
	return full*inPeriod + rem
}

// Shared people are the directory population. Each product keeps a periodic
// subset and a private tail, so most people appear in more than one product
// and some appear in only one.
func inEntraUser(p int64) bool { return p%5 != 0 }
func inOkta(p int64) bool      { return p%4 != 0 }
func inWorkspace(p int64) bool { return p%3 != 0 }

// Shared devices are the endpoint population. Cloud resources are a separate
// world. Desktop devices (Windows and macOS) are the ones Defender and
// CrowdStrike can both see.
func inIntune(d int64) bool      { return d%5 != 0 }
func inEntraDevice(d int64) bool { return d%4 != 0 }
func desktop(d int64) bool       { return d%10 <= 7 }
func inDefender(d int64) bool    { return desktop(d) && d%3 != 0 }
func inCrowdStrike(d int64) bool { return desktop(d) && d%4 != 0 }

func (s Scenario) onlyEntraUsers() int64 {
	if s.People < 10 {
		return 0
	}
	return s.People / 10
}
func (s Scenario) onlyOktaUsers() int64 {
	if s.People < 8 {
		return 0
	}
	return s.People / 8
}
func (s Scenario) onlyWorkspaceUsers() int64 {
	if s.People < 12 {
		return 0
	}
	return s.People / 12
}
func (s Scenario) onlyIntune() int64 {
	if s.Devices < 16 {
		return 0
	}
	return s.Devices / 16
}
func (s Scenario) onlyDefender() int64 {
	if s.Devices < 30 {
		return 0
	}
	return s.Devices / 30
}
func (s Scenario) onlyCrowdStrike() int64 {
	if s.Devices < 20 {
		return 0
	}
	return s.Devices / 20
}
func (s Scenario) chromeOSDevices() int64 {
	if s.Devices < 16 {
		return 0
	}
	return s.Devices / 16
}

// Counts reports the oracle population of each collection.
func (w *World) Counts() map[string]int64 {
	w.mu.RLock()
	defer w.mu.RUnlock()
	out := make(map[string]int64, len(w.counts))
	for k, v := range w.counts {
		out[k] = v
	}
	return out
}

func (w *World) count(collection string) (int64, bool) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	n, ok := w.counts[collection]
	return n, ok
}

// Page is one vendor page. Next is the index the following page starts at,
// and More reports whether that page exists.
type Page struct {
	Value []any
	Next  int64
	More  bool
	Total int64
}

func (w *World) Page(collection string, start, limit int64) (Page, error) {
	total, ok := w.count(collection)
	if !ok {
		return Page{}, fmt.Errorf("unknown collection %q", collection)
	}
	if start < 0 || limit < 1 {
		return Page{}, fmt.Errorf("page start and limit must be positive")
	}
	span := w.span(collection)
	page := Page{Total: total}
	var index int64
	for index = start; index < span && int64(len(page.Value)) < limit; index++ {
		item, keep := w.record(collection, index)
		if keep {
			page.Value = append(page.Value, item)
		}
	}
	page.Next = index
	page.More = index < span && w.anyAfter(collection, index)
	if page.Value == nil {
		page.Value = []any{}
	}
	return page, nil
}

// anyAfter reports whether a later index belongs to the collection, without
// walking the tail: the periodic predicates repeat, so one period suffices.
func (w *World) anyAfter(collection string, index int64) bool {
	span := w.span(collection)
	end := span
	if end-index > 780 {
		end = index + 780
	}
	for i := index; i < end; i++ {
		if _, keep := w.record(collection, i); keep {
			return true
		}
	}
	return false
}

// Record returns the vendor document for one index, or false when that index
// is outside the collection.
func (w *World) Record(collection string, index int64) (any, bool) {
	return w.record(collection, index)
}

func (w *World) record(collection string, index int64) (any, bool) {
	if w.removed(index) {
		return nil, false
	}
	return w.materialize(collection, index)
}

func (w *World) materialize(collection string, index int64) (any, bool) {
	if index < 0 || index >= w.span(collection) {
		return nil, false
	}
	switch collection {
	case collectionUsers:
		if index < w.Scenario.People && !inEntraUser(index) {
			return nil, false
		}
		return w.user(index), true
	case collectionOkta:
		if index < w.Scenario.People && !inOkta(index) {
			return nil, false
		}
		return w.oktaUser(index), true
	case collectionWorkspace:
		if index < w.Scenario.People && !inWorkspace(index) {
			return nil, false
		}
		return w.workspaceUser(index), true
	case collectionDevices:
		if index >= w.Scenario.Devices || !inEntraDevice(index) {
			return nil, false
		}
		return w.entraDevice(index), true
	case collectionIntune:
		if index < w.Scenario.Devices && !inIntune(index) {
			return nil, false
		}
		return w.intuneDevice(index), true
	case collectionDefender:
		if index < w.Scenario.Devices && !inDefender(index) {
			return nil, false
		}
		return w.defenderMachine(index), true
	case collectionCrowdStrike:
		if index < w.Scenario.Devices && !inCrowdStrike(index) {
			return nil, false
		}
		return w.crowdStrikeDevice(index), true
	case collectionChromeOS:
		return w.chromeOSDevice(index), true
	default:
		return w.recordCatalog(collection, index)
	}
}

func (w *World) user(index int64) GraphUser {
	given, family, name := personName(index)
	titles := []string{"Engineer", "Analyst", "Account Executive", "Operations Specialist", "People Partner", "Security Analyst"}
	offices := []string{"Boise", "London", "Remote"}
	login := w.login(index, entraOnlyPrefix(w, index))
	user := GraphUser{
		ID: guid(w.Scenario.Seed, "entra-user", index), DisplayName: name, GivenName: given, Surname: family,
		UserPrincipalName: login, AccountEnabled: index%29 != 0, JobTitle: titles[index%int64(len(titles))],
		OfficeLocation: offices[index%int64(len(offices))], PreferredLanguage: "en-US", UserType: "Member",
		CreatedDateTime: stamp(w.Scenario.clock(), 120+index%400), BusinessPhones: []string{},
	}
	if index%29 != 0 {
		user.Mail = &login
	}
	if index%31 != 0 {
		department := departmentName(index)
		user.Department = &department
	}
	return user
}

func (w *World) entraDevice(index int64) GraphDevice {
	osName, version := deviceOS(index)
	device := GraphDevice{
		ID: guid(w.Scenario.Seed, "entra-device-object", index), DeviceID: registrationID(w.Scenario.Seed, index),
		DisplayName: hostname(index), AccountEnabled: index%23 != 0, OperatingSystem: osName,
		OperatingSystemVersion: version, IsManaged: inIntune(index), TrustType: trustType(osName),
		RegistrationDateTime: stamp(w.Scenario.clock(), 180+index%800),
	}
	compliant := index%9 != 0
	device.IsCompliant = &compliant
	seen := stamp(w.Scenario.clock(), index%40)
	device.ApproximateLastSignIn = &seen
	return device
}

func (w *World) intuneDevice(index int64) IntuneDevice {
	osName, version := deviceOS(index)
	unowned := index%13 == 0
	device := IntuneDevice{
		ID: guid(w.Scenario.Seed, "intune-managed-device", index), DeviceName: hostname(index),
		ManagedDeviceOwnerType: ownerType(osName), EnrolledDateTime: stamp(w.Scenario.clock(), 180+index%800),
		LastSyncDateTime: stamp(w.Scenario.clock(), index%40), OperatingSystem: osName, OSVersion: version,
		ComplianceState: compliance(index), AzureADRegistered: index < w.Scenario.Devices && inEntraDevice(index),
		DeviceRegistrationState: "registered", ManagementAgent: "mdm",
		Manufacturer: manufacturer(osName, index), Model: model(osName, index),
		IsEncrypted: index%8 != 0, JailBroken: jailBroken(osName),
		DeviceEnrollmentType: enrollmentType(osName), DeviceCategoryDisplayName: "Corporate",
		TotalStorageSpaceInBytes: 256 * 1024 * 1024 * 1024, FreeStorageSpaceInBytes: 140 * 1024 * 1024 * 1024,
		EasDeviceID: guid(w.Scenario.Seed, "eas-device", index), EasActivated: osName == "iOS" || osName == "Android",
		IsSupervised: osName == "iOS",
	}
	if index < w.Scenario.Devices && inEntraDevice(index) {
		device.AzureADDeviceID = registrationID(w.Scenario.Seed, index)
	}
	if index < w.Scenario.Devices {
		if serial := serialNumber(index); serial != "" {
			device.SerialNumber = serial
		}
	}
	if index >= w.Scenario.Devices {
		local := index - w.Scenario.Devices
		device.DeviceName = fmt.Sprintf("INT-%08d", local)
		device.SerialNumber = fmt.Sprintf("IO%012d", local)
		device.AzureADDeviceID = ""
		device.AzureADRegistered = false
	}
	if !unowned && w.Scenario.People > 0 {
		owner := index % w.Scenario.People
		if index >= w.Scenario.Devices || !inEntraUser(owner) {
			return device
		}
		person := w.user(owner)
		device.UserID = person.ID
		device.EmailAddress = person.UserPrincipalName
		device.UserPrincipalName = person.UserPrincipalName
		device.UserDisplayName = person.DisplayName
	}
	return device
}

func (w *World) defenderMachine(index int64) DefenderMachine {
	_, version := deviceOS(index)
	localIP := fmt.Sprintf("10.%d.%d.%d", (index/65536)%256, (index/256)%256, index%256)
	machine := DefenderMachine{
		ID: digest(w.Scenario.Seed, "defender-machine", index)[:40], ComputerDNSName: hostname(index) + ".contoso.example.test",
		FirstSeen: stamp(w.Scenario.clock(), 160+index%800), LastSeen: stamp(w.Scenario.clock(), index%40),
		OSPlatform: defenderPlatform(index), Version: version, OSProcessor: "x64", OSArchitecture: "64-bit",
		HealthStatus: health(index), OnboardingStatus: "onboarded", DeviceValue: "Normal",
		RbacGroupID: 1, RbacGroupName: "Workstations", RiskScore: "Low", ExposureLevel: "Medium",
		MachineTags:           []string{"Workforce"},
		LastIPAddress:         localIP,
		LastExternalIPAddress: fmt.Sprintf("192.0.2.%d", index%200+1),
		IPAddresses:           []DefenderIP{{IPAddress: localIP, MacAddress: "8CEC4B897E73", OperationalStatus: "Up"}},
	}
	if strings.HasPrefix(version, "10.0.") {
		build := 26100
		machine.OSBuild = &build
		machine.Version = "24H2"
	}
	if index < w.Scenario.Devices && inEntraDevice(index) {
		id := registrationID(w.Scenario.Seed, index)
		machine.AADDeviceID = &id
		machine.IsAADJoined = true
	}
	if index >= w.Scenario.Devices {
		local := index - w.Scenario.Devices
		machine.ComputerDNSName = fmt.Sprintf("def-%08d.contoso.example.test", local)
		machine.AADDeviceID = nil
	}
	return machine
}

func entraOnlyPrefix(w *World, index int64) string {
	if index >= w.Scenario.People {
		return "entraonly"
	}
	return ""
}

func (w *World) login(index int64, onlyPrefix string) string {
	if onlyPrefix == "" {
		return fmt.Sprintf("user%08d@contoso.example.test", index)
	}
	local := index
	if index >= w.Scenario.People {
		local = index - w.Scenario.People
	}
	return fmt.Sprintf("%s%08d@contoso.example.test", onlyPrefix, local)
}

func personName(index int64) (first, last, full string) {
	firsts := []string{"Maya", "Jonah", "Sofia", "Elias", "Amara", "Noah", "Mei", "Luca", "Nadia", "Theo"}
	lasts := []string{"Patel", "Rivera", "Chen", "Mensah", "Novak", "Santos"}
	first = firsts[index%int64(len(firsts))]
	last = lasts[(index/10)%int64(len(lasts))]
	return first, last, first + " " + last
}

func departmentName(index int64) string {
	names := []string{"Engineering", "Finance", "Sales", "Operations", "People", "Security"}
	return names[index%int64(len(names))]
}

func registrationID(seed uint64, index int64) string {
	return guid(seed, "device-registration", index)
}

func hostname(index int64) string {
	kind := "LT"
	switch index % 10 {
	case 8, 9:
		kind = "MOB"
	}
	return fmt.Sprintf("%s-%08d", kind, index)
}

func deviceOS(index int64) (name, version string) {
	switch index % 10 {
	case 6, 7:
		return "macOS", "15.2"
	case 8:
		return "iOS", "18.2"
	case 9:
		return "Android", "15"
	default:
		return "Windows", "10.0.26100.2605"
	}
}

func defenderPlatform(index int64) string {
	if index%10 >= 6 {
		return "MacOS"
	}
	return "Windows11"
}

func trustType(osName string) string {
	if osName == "Windows" {
		return "AzureAd"
	}
	return "Workplace"
}

func ownerType(osName string) string {
	if osName == "iOS" || osName == "Android" {
		return "personal"
	}
	return "company"
}

func manufacturer(osName string, index int64) string {
	switch osName {
	case "macOS", "iOS":
		return "Apple"
	case "Android":
		return "Google"
	default:
		if index%2 == 0 {
			return "Dell"
		}
		return "Lenovo"
	}
}

func model(osName string, index int64) string {
	switch osName {
	case "macOS":
		return "MacBook Pro 14"
	case "iOS":
		return "iPhone 15"
	case "Android":
		return "Pixel 8"
	default:
		if index%2 == 0 {
			return "Latitude 7450"
		}
		return "ThinkPad T14"
	}
}

func compliance(index int64) string {
	switch {
	case index%9 == 0:
		return "noncompliant"
	case index%17 == 0:
		return "inGracePeriod"
	case index%19 == 0:
		return "unknown"
	default:
		return "compliant"
	}
}

func enrollmentType(osName string) string {
	switch osName {
	case "Windows":
		return "windowsAzureADJoin"
	case "macOS", "iOS":
		return "appleUserEnrollment"
	default:
		return "userEnrollment"
	}
}

func jailBroken(osName string) string {
	if osName == "Windows" {
		return "Unknown"
	}
	return "False"
}

func serialNumber(index int64) string {
	if index%29 == 0 {
		return ""
	}
	return fmt.Sprintf("SN%012d", index)
}

func health(index int64) string {
	switch {
	case index%40 > 30:
		return "Inactive"
	case index%17 == 0:
		return "ImpairedCommunication"
	default:
		return "Active"
	}
}

func stamp(now time.Time, daysAgo int64) string {
	return now.Add(-time.Duration(daysAgo) * 24 * time.Hour).Format("2006-01-02T15:04:05Z")
}

func guid(seed uint64, kind string, index int64) string {
	b := digestBytes(seed, kind, index)
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func digest(seed uint64, kind string, index int64) string {
	return hex.EncodeToString(digestBytes(seed, kind, index)[:])
}

func digestBytes(seed uint64, kind string, index int64) []byte {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%016x/%s/%020d", seed, kind, index)))
	return sum[:]
}
