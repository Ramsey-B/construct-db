package volumeworld

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"sort"
	"strings"
)

type RenderedRecord struct {
	RecordID string
	Raw      []byte
}

// Render is pure with respect to (config, source, index, step). It never consults
// another generated record, which is what lets shards be generated independently.
func Render(c Config, source string, index int64, step int) (RenderedRecord, error) {
	if step < 0 || step > c.ChangeSteps {
		return RenderedRecord{}, fmt.Errorf("step %d outside [0,%d]", step, c.ChangeSteps)
	}
	if index < 0 || index >= c.SourceCount(source) {
		return RenderedRecord{}, fmt.Errorf("index %d outside source %s", index, source)
	}
	record, id, err := renderObject(c, source, index, step)
	if err != nil {
		return RenderedRecord{}, err
	}
	if c.PaddingBytes > 0 {
		payloadBytes := recordPayloadBytes(c, source, index)
		events := make([]any, 0, payloadBytes/45)
		for i := 0; i < payloadBytes/45; i++ {
			events = append(events, map[string]any{
				"category": []string{"inventory", "health", "configuration", "security"}[i%4],
				"code":     fmt.Sprintf("event-%02d", i%23), "sequence": i,
				"state":      []string{"observed", "unchanged", "observed", "healthy"}[i%4],
				"observedAt": observedTime(index+int64(i), step),
			})
		}
		record["additionalData"] = map[string]any{
			"opaqueEvidence":   padding(c.Seed, source, index, payloadBytes),
			"largeCounter":     int64(9_007_199_254_740_993) + index,
			"diagnosticEvents": events,
		}
	}
	// Drift is deterministic and sparse: newer steps add fields without rewriting
	// the older view. Nulls, deep objects and wide records are all intentional.
	if index%37 == 0 {
		record["optionalOwner"] = nil
	}
	if index%97 == 0 {
		wide := make(map[string]any, 96)
		for i := 0; i < 96; i++ {
			wide[fmt.Sprintf("extension_%03d", i)] = fmt.Sprintf("v-%d-%d", index%13, i)
		}
		record["extensions"] = map[string]any{"provider": map[string]any{"custom": wide}}
	}
	if step >= 1 && index%13 == 0 {
		record["riskLevel"] = []string{"low", "medium", "high"}[index%3]
	}
	if step >= 2 && index%29 == 0 {
		record["schemaVersion"] = 2
	}
	body, err := marshalTopLevel(record, step > 0 && index%7 == 0)
	if err != nil {
		return RenderedRecord{}, err
	}
	return RenderedRecord{RecordID: importRecordID(source, index, id), Raw: body}, nil
}

// Source API IDs are commonly unique only inside an integration account or
// directory. ConstructDB's caller-owned record ID must include that namespace;
// otherwise copied tenants in one collection silently become replacements.
// The raw provider ID remains untouched and available for relationships.
func importRecordID(source string, index int64, sourceID string) string {
	scope := tenant(index)
	if strings.HasPrefix(source, "aws_") {
		scope = awsAccount(index)
	} else if strings.HasPrefix(source, "azure_") {
		scope = azureSubscription(index)
	} else if source == "cves" {
		scope = "global"
	}
	return scope + "/" + sourceID
}

func marshalTopLevel(record map[string]any, reverse bool) ([]byte, error) {
	if !reverse {
		return json.Marshal(record)
	}
	keys := make([]string, 0, len(record))
	for key := range record {
		keys = append(keys, key)
	}
	sort.Sort(sort.Reverse(sort.StringSlice(keys)))
	var out bytes.Buffer
	out.WriteByte('{')
	for i, key := range keys {
		if i > 0 {
			out.WriteByte(',')
		}
		encodedKey, _ := json.Marshal(key)
		encodedValue, err := json.Marshal(record[key])
		if err != nil {
			return nil, err
		}
		out.Write(encodedKey)
		out.WriteByte(':')
		out.Write(encodedValue)
	}
	out.WriteByte('}')
	return out.Bytes(), nil
}

// recordPayloadBytes gives the corpus a fixed, heavy-tailed object-size
// distribution. The average is close to PaddingBytes while 1% of records are
// deliberately much larger. It is hash-based so every shard remains independent.
func recordPayloadBytes(c Config, source string, index int64) int {
	bucket := int(digestBytes(c.Seed, source+"/size", index)[0]) * 100 / 256
	switch {
	case bucket < 60:
		return max(1, c.PaddingBytes/2)
	case bucket < 90:
		return max(1, c.PaddingBytes*5/4)
	case bucket < 99:
		return max(1, c.PaddingBytes*3)
	default:
		return max(1, c.PaddingBytes*10)
	}
}

func renderObject(c Config, source string, index int64, step int) (map[string]any, string, error) {
	d := Device(c, index%c.DeviceCount)
	userCount := max(int64(1), c.SourceCount("entra_users"))
	u := User(c, index%userCount)
	softwareCount := max(int64(1), c.SourceCount("intune_detected_apps"))
	sw := Software(c, index%softwareCount)
	seen := observedTime(index, step)
	common := func() map[string]any {
		return map[string]any{"tenantId": d.Tenant, "lastSeen": seen, "status": []string{"active", "active", "active", "inactive"}[index%4]}
	}
	switch source {
	case "entra_users":
		m := map[string]any{"@odata.type": "#microsoft.graph.user", "id": u.UserID, "userPrincipalName": u.UPN, "displayName": u.DisplayName, "department": u.Department, "accountEnabled": u.Enabled, "createdDateTime": observedTime(index, 0)}
		return m, u.UserID, nil
	case "okta_users":
		id := "00u" + stableHex(c.Seed, "okta-user", localIndex(index), 17)
		m := map[string]any{"id": id, "status": map[bool]string{true: "ACTIVE", false: "SUSPENDED"}[u.Enabled], "profile": map[string]any{"login": strings.ToUpper(u.UPN), "email": u.UPN, "displayName": u.DisplayName, "department": u.Department}, "lastUpdated": seen}
		return m, id, nil
	case "entra_devices":
		m := map[string]any{"@odata.type": "#microsoft.graph.device", "id": d.EntraID, "deviceId": d.DeviceID, "displayName": d.Hostname, "accountEnabled": index%31 != 0, "operatingSystem": d.OS, "registeredOwners": []any{map[string]any{"id": d.UserID}}, "approximateLastSignInDateTime": seen}
		return m, d.EntraID, nil
	case "intune_devices":
		id := guid(c.Seed, "intune-device", localIndex(index))
		ownerID := d.UserID
		if index%23 == 0 {
			ownerID = guid(c.Seed, "orphan-user", index)
		}
		m := map[string]any{"@odata.type": "#microsoft.graph.managedDevice", "id": id, "azureADDeviceId": "{" + strings.ToUpper(d.DeviceID) + "}", "deviceName": d.Hostname, "userId": ownerID, "userPrincipalName": User(c, d.UserIndex).UPN, "serialNumber": d.Serial, "wiFiMacAddress": strings.ReplaceAll(d.MAC, ":", "-"), "operatingSystem": d.OS, "complianceState": map[bool]string{true: "compliant", false: "noncompliant"}[d.Compliant], "lastSyncDateTime": seen}
		return m, id, nil
	case "defender_machines":
		id := stableHex(c.Seed, "defender-machine", localIndex(index), 40)
		users := []any{map[string]any{"accountName": strings.Split(User(c, d.UserIndex).UPN, "@")[0], "accountDomain": strings.ToUpper(d.Tenant), "entraObjectId": d.UserID}}
		if index%9 == 0 {
			users = append(users, map[string]any{"accountName": "shared-admin", "accountDomain": "OPS"})
		}
		m := common()
		m["id"], m["aadDeviceId"], m["computerDnsName"], m["osPlatform"], m["lastLoggedOnUsers"] = id, strings.ToUpper(d.DeviceID), d.FQDN, strings.ReplaceAll(d.OS, " ", ""), users
		return m, id, nil
	case "crowdstrike_devices":
		id := stableHex(c.Seed, "crowdstrike-aid", localIndex(index), 32)
		m := common()
		m["device_id"], m["hostname"], m["machine_domain"], m["mac_address"], m["serial_number"], m["last_login_user"] = id, strings.ToLower(d.Hostname), d.Tenant+".example.test", strings.ReplaceAll(d.MAC, ":", ""), d.Serial, strings.ToUpper(d.Tenant)+`\`+strings.Split(User(c, d.UserIndex).UPN, "@")[0]
		return m, id, nil
	case "armis_devices":
		id := fmt.Sprintf("%d", 10_000_000_000+localIndex(index))
		m := common()
		m["id"], m["name"], m["ipAddress"], m["macAddress"], m["serialNumber"], m["operatingSystem"] = id, d.Hostname, deviceIP(index), strings.ToUpper(strings.ReplaceAll(d.MAC, ":", ".")), d.Serial, d.OS
		return m, id, nil
	case "intune_detected_apps":
		id := guid(c.Seed, "intune-app", index)
		managedDeviceID := guid(c.Seed, "intune-device", localIndex(sw.DeviceIndex))
		if index%31 == 0 {
			managedDeviceID = guid(c.Seed, "orphan-intune-device", index)
		}
		m := map[string]any{"@odata.type": "#microsoft.graph.detectedApp", "id": id, "managedDeviceId": managedDeviceID, "displayName": sw.Name, "version": sw.Version, "publisher": sw.Publisher, "deviceCount": 1, "observedDateTime": seen}
		return m, id, nil
	case "defender_software":
		id := stableHex(c.Seed, "defender-software", index, 40)
		m := map[string]any{"id": id, "deviceId": stableHex(c.Seed, "defender-machine", localIndex(sw.DeviceIndex), 40), "deviceName": Device(c, sw.DeviceIndex).FQDN, "softwareVendor": sw.Publisher, "softwareName": strings.ToLower(strings.ReplaceAll(sw.Name, " ", "_")), "softwareVersion": sw.Version, "cpe": sw.CPE, "endOfSupportStatus": "None", "lastSeenTimestamp": seen}
		return m, id, nil
	case "cves":
		cveNumber := 20_000 + int(index)
		id := fmt.Sprintf("CVE-2025-%05d", cveNumber)
		variant := index % 8
		products := []string{"notepad_plus_plus", "edge", "7-zip", "visual_studio_code", "openssl", "chrome", "docker_desktop", "agent"}
		vendors := []string{"notepad-plus-plus", "microsoft", "7-zip", "microsoft", "openssl", "google", "docker", "acme"}
		m := map[string]any{"id": id, "published": observedTime(index, 0), "severity": []string{"LOW", "MEDIUM", "HIGH", "CRITICAL"}[index%4], "configurations": []any{map[string]any{"criteria": fmt.Sprintf("cpe:2.3:a:%s:%s:*:*:*:*:*:*:*:*", vendors[variant], products[variant]), "versionStartIncluding": "0", "versionEndExcluding": []string{"8.6.3", "127.0", "25", "2.0", "3.0.14", "126", "4.35", "2026.11"}[variant]}}}
		return m, id, nil
	case "defender_vulnerabilities":
		id := stableHex(c.Seed, "defender-vulnerability", index, 40)
		m := map[string]any{"id": id, "deviceId": stableHex(c.Seed, "defender-machine", localIndex(sw.DeviceIndex), 40), "deviceName": Device(c, sw.DeviceIndex).FQDN, "softwareVendor": sw.Publisher, "softwareName": strings.ToLower(strings.ReplaceAll(sw.Name, " ", "_")), "softwareVersion": sw.Version, "cveId": fmt.Sprintf("CVE-2025-%05d", 20_000+int(index%max(int64(1), c.SourceCount("cves")))), "vulnerabilitySeverityLevel": []string{"Low", "Medium", "High", "Critical"}[index%4], "fixingKbId": nil, "lastSeenTimestamp": seen}
		return m, id, nil
	case "crowdstrike_vulnerabilities":
		id := stableHex(c.Seed, "crowdstrike-vulnerability", index, 32)
		m := map[string]any{"id": id, "aid": stableHex(c.Seed, "crowdstrike-aid", localIndex(sw.DeviceIndex), 32), "cve": map[string]any{"id": fmt.Sprintf("CVE-2025-%05d", 20_000+int(index%max(int64(1), c.SourceCount("cves")))), "severity": []string{"LOW", "MEDIUM", "HIGH", "CRITICAL"}[index%4]}, "apps": []any{map[string]any{"product_name_version": sw.Name + " " + sw.Version}}, "updated_timestamp": seen}
		return m, id, nil
	case "entra_groups":
		id := guid(c.Seed, "entra-group", localIndex(index))
		members := make([]any, 0, 8)
		for j := int64(0); j < 8; j++ {
			member := Device(c, (index*8+j)%c.DeviceCount)
			members = append(members, map[string]any{"@odata.type": "#microsoft.graph.device", "id": member.EntraID, "deviceId": member.DeviceID})
		}
		m := map[string]any{"@odata.type": "#microsoft.graph.group", "id": id, "displayName": fmt.Sprintf("ATP-Devices-%04d", localIndex(index)), "securityEnabled": true, "members": members, "renewedDateTime": seen}
		return m, id, nil
	case "intune_compliance_policies", "intune_configuration_policies":
		id := guid(c.Seed, source, localIndex(index))
		group := guid(c.Seed, "entra-group", localIndex(index)%max(int64(1), c.SourceCount("entra_groups")))
		m := map[string]any{"@odata.type": "#microsoft.graph.deviceManagementPolicy", "id": id, "displayName": fmt.Sprintf("%s-%04d", source, localIndex(index)), "assignments": []any{map[string]any{"target": map[string]any{"@odata.type": "#microsoft.graph.groupAssignmentTarget", "groupId": group}}}, "settings": []any{map[string]any{"name": "requireEncryption", "value": index%3 != 0}}, "lastModifiedDateTime": seen}
		return m, id, nil
	case "entra_conditional_access_policies":
		id := guid(c.Seed, source, localIndex(index))
		groupCount := max(int64(1), c.SourceCount("entra_groups"))
		m := map[string]any{"id": id, "displayName": fmt.Sprintf("Protect-%04d", localIndex(index)), "state": "enabled", "conditions": map[string]any{"users": map[string]any{"includeGroups": []string{guid(c.Seed, "entra-group", localIndex(index)%groupCount)}, "excludeGroups": []string{guid(c.Seed, "entra-group", (localIndex(index)+1)%groupCount)}}, "locations": map[string]any{"includeLocations": []string{"All"}}}, "modifiedDateTime": seen}
		return m, id, nil
	case "aws_iam_principals":
		account := awsAccount(index)
		id := "AIDA" + strings.ToUpper(stableHex(c.Seed, "aws-principal", localIndex(index), 16))
		m := map[string]any{"Path": "/", "UserName": fmt.Sprintf("user-%08d", localIndex(index)), "UserId": id, "Arn": fmt.Sprintf("arn:aws:iam::%s:user/user-%08d", account, localIndex(index)), "CreateDate": observedTime(index, 0), "Account": account, "Tags": []any{map[string]any{"Key": "Department", "Value": u.Department}}}
		return m, id, nil
	case "aws_iam_policies":
		account := awsAccount(index)
		id := "ANPA" + strings.ToUpper(stableHex(c.Seed, "aws-policy", localIndex(index), 16))
		m := map[string]any{"PolicyId": id, "PolicyName": fmt.Sprintf("workload-%06d", localIndex(index)), "Arn": fmt.Sprintf("arn:aws:iam::%s:policy/workload-%06d", account, localIndex(index)), "DefaultVersionId": "v1", "Document": map[string]any{"Version": "2012-10-17", "Statement": []any{map[string]any{"Effect": "Allow", "Action": []string{"s3:GetObject", "ec2:Describe*"}, "Resource": []string{fmt.Sprintf("arn:aws:s3:::tenant-%d-*", index%tenantCount)}}}}}
		return m, id, nil
	case "aws_vpcs":
		id := "vpc-" + stableHex(c.Seed, "aws-vpc", localIndex(index), 17)
		m := map[string]any{"VpcId": id, "OwnerId": awsAccount(index), "CidrBlock": fmt.Sprintf("10.%d.0.0/16", index%200), "State": "available", "IsDefault": index%11 == 0, "Tags": []any{map[string]any{"Key": "Name", "Value": fmt.Sprintf("prod-%d", index%17)}}}
		return m, id, nil
	case "aws_subnets":
		id := "subnet-" + stableHex(c.Seed, "aws-subnet", localIndex(index), 17)
		vpcIndex := index % max(int64(1), c.SourceCount("aws_vpcs"))
		m := map[string]any{"SubnetId": id, "VpcId": "vpc-" + stableHex(c.Seed, "aws-vpc", localIndex(vpcIndex), 17), "OwnerId": awsAccount(index), "CidrBlock": fmt.Sprintf("10.%d.%d.0/24", vpcIndex%200, index%250), "AvailabilityZone": fmt.Sprintf("us-west-2%c", 'a'+rune(index%3)), "AvailableIpAddressCount": 251 - index%40}
		return m, id, nil
	case "aws_security_groups":
		id := "sg-" + stableHex(c.Seed, "aws-sg", localIndex(index), 17)
		vpcIndex := index % max(int64(1), c.SourceCount("aws_vpcs"))
		m := map[string]any{"GroupId": id, "GroupName": fmt.Sprintf("app-%d", index%41), "VpcId": "vpc-" + stableHex(c.Seed, "aws-vpc", localIndex(vpcIndex), 17), "OwnerId": awsAccount(index), "IpPermissions": []any{map[string]any{"IpProtocol": "tcp", "FromPort": 443, "ToPort": 443, "IpRanges": []any{map[string]any{"CidrIp": "10.0.0.0/8"}}}}}
		return m, id, nil
	case "aws_ec2_instances":
		id := "i-" + stableHex(c.Seed, "aws-ec2", localIndex(index), 17)
		vpcIndex := index % max(int64(1), c.SourceCount("aws_vpcs"))
		subnetIndex := index % max(int64(1), c.SourceCount("aws_subnets"))
		sgCount := max(int64(1), c.SourceCount("aws_security_groups"))
		m := map[string]any{"InstanceId": id, "ImageId": "ami-" + stableHex(c.Seed, "ami", index%23, 17), "InstanceType": []string{"t4g.small", "m7g.large", "c7i.xlarge"}[index%3], "VpcId": "vpc-" + stableHex(c.Seed, "aws-vpc", localIndex(vpcIndex), 17), "SubnetId": "subnet-" + stableHex(c.Seed, "aws-subnet", localIndex(subnetIndex), 17), "SecurityGroups": []any{map[string]any{"GroupId": "sg-" + stableHex(c.Seed, "aws-sg", localIndex(index%sgCount), 17)}, map[string]any{"GroupId": "sg-" + stableHex(c.Seed, "aws-sg", localIndex((index+1)%sgCount), 17)}}, "PrivateIpAddress": deviceIP(index), "State": map[string]any{"Name": "running", "Code": 16}, "AccountId": awsAccount(index), "LaunchTime": observedTime(index, 0)}
		return m, id, nil
	case "azure_vnets":
		id := azureResourceID(index, "virtualNetworks", fmt.Sprintf("vnet-%06d", localIndex(index)))
		m := map[string]any{"id": id, "name": fmt.Sprintf("vnet-%06d", localIndex(index)), "type": "Microsoft.Network/virtualNetworks", "location": "westus2", "properties": map[string]any{"addressSpace": map[string]any{"addressPrefixes": []string{fmt.Sprintf("10.%d.0.0/16", index%200)}}, "provisioningState": "Succeeded"}}
		return m, id, nil
	case "azure_subnets":
		vnetIndex := index % max(int64(1), c.SourceCount("azure_vnets"))
		parent := azureResourceID(vnetIndex, "virtualNetworks", fmt.Sprintf("vnet-%06d", localIndex(vnetIndex)))
		id := parent + fmt.Sprintf("/subnets/subnet-%02d", index%32)
		m := map[string]any{"id": id, "name": fmt.Sprintf("subnet-%02d", index%32), "type": "Microsoft.Network/virtualNetworks/subnets", "properties": map[string]any{"addressPrefix": fmt.Sprintf("10.%d.%d.0/24", vnetIndex%200, index%250), "provisioningState": "Succeeded"}}
		return m, id, nil
	case "azure_vms":
		id := azureResourceID(index, "virtualMachines", fmt.Sprintf("vm-%08d", localIndex(index)))
		subnetIndex := index % max(int64(1), c.SourceCount("azure_subnets"))
		vnetIndex := subnetIndex % max(int64(1), c.SourceCount("azure_vnets"))
		subnetID := azureResourceID(vnetIndex, "virtualNetworks", fmt.Sprintf("vnet-%06d", localIndex(vnetIndex))) + fmt.Sprintf("/subnets/subnet-%02d", subnetIndex%32)
		nicID := azureScope(index) + fmt.Sprintf("/providers/Microsoft.Network/networkInterfaces/nic-%08d", localIndex(index))
		m := map[string]any{"id": id, "name": fmt.Sprintf("vm-%08d", localIndex(index)), "type": "Microsoft.Compute/virtualMachines", "location": "westus2", "properties": map[string]any{"hardwareProfile": map[string]any{"vmSize": "Standard_D2s_v5"}, "networkProfile": map[string]any{"networkInterfaces": []any{map[string]any{"id": nicID, "properties": map[string]any{"subnet": map[string]any{"id": subnetID}}}}}, "provisioningState": "Succeeded"}}
		return m, id, nil
	case "azure_role_assignments":
		id := azureResourceID(index, "roleAssignments", guid(c.Seed, "role-assignment", localIndex(index)))
		principal := User(c, index%userCount)
		m := map[string]any{"id": id, "name": guid(c.Seed, "role-assignment", localIndex(index)), "type": "Microsoft.Authorization/roleAssignments", "properties": map[string]any{"principalId": principal.UserID, "principalType": "User", "roleDefinitionId": azureResourceID(index, "roleDefinitions", guid(c.Seed, "role", index%7)), "scope": azureScope(index), "createdOn": observedTime(index, 0)}}
		return m, id, nil
	case "defender_alerts", "crowdstrike_detections", "armis_alerts":
		id := stableHex(c.Seed, source, index, 32)
		evidence := []any{map[string]any{"entityType": "Machine", "deviceId": d.DeviceID, "machineId": stableHex(c.Seed, "defender-machine", localIndex(index%c.DeviceCount), 40), "hostname": d.Hostname}, map[string]any{"entityType": "User", "userId": d.UserID}}
		m := map[string]any{"id": id, "title": []string{"Suspicious process", "Credential access", "Unusual network connection"}[index%3], "severity": []string{"low", "medium", "high"}[index%3], "status": "new", "createdDateTime": seen, "evidence": evidence, "deviceIds": []string{d.DeviceID}}
		return m, id, nil
	default:
		return nil, "", fmt.Errorf("unsupported source %q", source)
	}
}

func deviceIP(index int64) string {
	return net.IPv4(10, byte((index/65025)%250), byte((index/255)%255), byte(index%254+1)).String()
}

func awsAccount(index int64) string { return fmt.Sprintf("%012d", 100_000_000_000+index%tenantCount) }

func azureSubscription(index int64) string {
	return guid(0x617a757265, "subscription", index%tenantCount)
}

func azureScope(index int64) string {
	return fmt.Sprintf("/subscriptions/%s/resourceGroups/rg-%02d", azureSubscription(index), index%17)
}

func azureResourceID(index int64, kind, name string) string {
	provider := "Microsoft.Compute"
	if kind == "virtualNetworks" {
		provider = "Microsoft.Network"
	} else if kind == "roleAssignments" || kind == "roleDefinitions" {
		provider = "Microsoft.Authorization"
	}
	return azureScope(index) + "/providers/" + provider + "/" + kind + "/" + name
}

// RoundTripCheck validates the canonical relationship anchors in one rendered
// record. It intentionally does not require every provider field to have a world
// column; volatile and decorative fields are renderer-only realism.
func RoundTripCheck(c Config, source string, index int64, raw []byte) error {
	var got map[string]any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&got); err != nil {
		return err
	}
	d := Device(c, index%c.DeviceCount)
	u := User(c, index%max(int64(1), c.SourceCount("entra_users")))
	contains := func(want string) bool { return bytes.Contains(raw, []byte(want)) }
	switch source {
	case "entra_users", "okta_users":
		if !contains(u.UPN) && !contains(strings.ToUpper(u.UPN)) {
			return fmt.Errorf("%s lost user UPN", source)
		}
	case "entra_devices", "intune_devices", "defender_machines", "crowdstrike_devices", "armis_devices":
		if !contains(d.Hostname) && !contains(strings.ToLower(d.Hostname)) && !contains(d.FQDN) {
			return fmt.Errorf("%s lost device identity", source)
		}
	case "intune_detected_apps", "defender_software", "defender_vulnerabilities", "crowdstrike_vulnerabilities":
		name := Software(c, index%max(int64(1), c.SourceCount("intune_detected_apps"))).Name
		if !contains(name) && !contains(strings.ToLower(strings.ReplaceAll(name, " ", "_"))) {
			return fmt.Errorf("%s lost software identity", source)
		}
	default:
		if len(got) == 0 {
			return fmt.Errorf("%s rendered empty object", source)
		}
	}
	return nil
}
