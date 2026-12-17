package volumeworld

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"time"
)

const tenantCount = int64(3)

type DeviceFact struct {
	Tenant, DeviceID, EntraID, UserID, Hostname, FQDN, Serial, MAC, OS string
	Index, UserIndex, GroupIndex                                       int64
	Compliant                                                          bool
}

type UserFact struct {
	Tenant, UserID, UPN, DisplayName, Department string
	Index                                        int64
	Enabled                                      bool
}

type SoftwareFact struct {
	Tenant, DeviceID, Name, Version, Publisher, CPE string
	Index, DeviceIndex                              int64
	Approved                                        bool
}

func digestBytes(seed uint64, kind string, index int64) [32]byte {
	return sha256.Sum256([]byte(fmt.Sprintf("%016x/%s/%020d", seed, kind, index)))
}

func guid(seed uint64, kind string, index int64) string {
	b := digestBytes(seed, kind, index)
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func tenant(index int64) string { return fmt.Sprintf("tenant-%02d", index%tenantCount) }

func localIndex(index int64) int64 { return index / tenantCount }

func Device(c Config, index int64) DeviceFact {
	local := localIndex(index)
	userCount := max(int64(1), (c.DeviceCount*55+99)/100)
	userIndex := index % userCount
	if index%10 == 0 { // deliberate hot owner key
		userIndex = index % min(userCount, 7)
	}
	osNames := []string{"Windows 11", "Windows 10", "macOS 15", "Ubuntu 24.04", "iOS 18", "Android 15"}
	host := fmt.Sprintf("ATP-%08d", local)
	b := digestBytes(c.Seed, "mac", local)
	return DeviceFact{
		Tenant: tenant(index), Index: index,
		DeviceID:  guid(c.Seed, "canonical-device", local),
		EntraID:   guid(c.Seed, "entra-device", local),
		UserIndex: userIndex, UserID: guid(c.Seed, "entra-user", localIndex(userIndex)),
		GroupIndex: index % max(int64(1), (c.DeviceCount*3+99)/100),
		Hostname:   host, FQDN: strings.ToLower(host) + ".example.test",
		Serial: fmt.Sprintf("SN-%012d", local),
		MAC:    fmt.Sprintf("%02x:%02x:%02x:%02x:%02x:%02x", b[0]&0xfc, b[1], b[2], b[3], b[4], b[5]),
		OS:     osNames[index%int64(len(osNames))], Compliant: index%11 != 0,
	}
}

func User(c Config, index int64) UserFact {
	local := localIndex(index)
	first := []string{"Ramsey", "Alex", "Saoirse", "José", "Mina", "Zhang", "Noor"}
	last := []string{"Bland", "Rivera", "O'Neil", "山田", "Okafor", "Kowalski", "Nguyen"}
	f, l := first[index%int64(len(first))], last[(index/7)%int64(len(last))]
	departments := []string{"Engineering", "Finance", "Operations", "Security", "People", "Sales"}
	return UserFact{
		Tenant: tenant(index), Index: index, UserID: guid(c.Seed, "entra-user", local),
		UPN:         fmt.Sprintf("user%08d@%s.example.test", local, tenant(index)),
		DisplayName: f + " " + l, Department: departments[index%int64(len(departments))],
		Enabled: index%29 != 0,
	}
}

func Software(c Config, index int64) SoftwareFact {
	deviceIndex := index % c.DeviceCount
	d := Device(c, deviceIndex)
	// The installation slots repeat observations for a device, while the device
	// deterministically owns one product family. This gives the oracle exact
	// constructed device totals without scanning the rendered corpus.
	variant := deviceIndex % 8
	names := []string{"Notepad++", "Microsoft Edge", "7-Zip", "Visual Studio Code", "OpenSSL", "Google Chrome", "Docker Desktop", "Acme Agent"}
	versions := []string{"8.6.2", "126.0.2592.87", "24.08", "1.95.3", "3.0.13", "125.0.6422.142", "4.34.2", "2026.10.1"}
	vendor := []string{"notepad-plus-plus", "microsoft", "7-zip", "microsoft", "openssl", "google", "docker", "acme"}
	product := []string{"notepad_plus_plus", "edge", "7-zip", "visual_studio_code", "openssl", "chrome", "docker_desktop", "agent"}
	name, version := names[variant], versions[variant]
	if variant == 0 && deviceIndex%17 == 0 {
		version = "8.5.8"
	}
	return SoftwareFact{
		Tenant: d.Tenant, Index: index, DeviceIndex: deviceIndex, DeviceID: d.DeviceID,
		Name: name, Version: version, Publisher: vendor[variant], Approved: variant != 7,
		CPE: fmt.Sprintf("cpe:2.3:a:%s:%s:%s:*:*:*:*:*:*:*", vendor[variant], product[variant], version),
	}
}

func observedTime(index int64, step int) string {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	return base.Add(time.Duration(step)*24*time.Hour + time.Duration(index%86400)*time.Second).Format(time.RFC3339)
}

func stableHex(seed uint64, kind string, index int64, n int) string {
	b := digestBytes(seed, kind, index)
	s := hex.EncodeToString(b[:])
	for len(s) < n {
		x := sha256.Sum256([]byte(s))
		s += hex.EncodeToString(x[:])
	}
	return s[:n]
}

func padding(seed uint64, source string, index int64, n int) string {
	if n == 0 {
		return ""
	}
	var b strings.Builder
	b.Grow(n)
	for block := int64(0); b.Len() < n; block++ {
		s := stableHex(seed, source+"/padding", index*1_000_003+block, 64)
		b.WriteString(s)
	}
	return b.String()[:n]
}
