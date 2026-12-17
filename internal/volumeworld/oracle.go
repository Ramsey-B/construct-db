package volumeworld

import (
	"bufio"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	_ "github.com/duckdb/duckdb-go/v2"
)

type oracleTable struct {
	name string
	rows int64
}

type Question struct {
	ID                    string            `json:"id"`
	Split                 string            `json:"split"`
	Paraphrases           []string          `json:"paraphrases"`
	ExpectedCollections   []string          `json:"expected_collections,omitempty"`
	ExpectedRelationships []string          `json:"expected_relationships,omitempty"`
	OracleSQL             string            `json:"oracle_sql,omitempty"`
	ExpectedScalar        *int64            `json:"expected_scalar,omitempty"`
	ExpectedText          string            `json:"expected_text,omitempty"`
	Outcome               string            `json:"outcome"`
	Operator              string            `json:"operator,omitempty"`
	Notes                 map[string]string `json:"notes,omitempty"`
}

type OracleCheck struct {
	QuestionID string `json:"question_id"`
	Passed     bool   `json:"passed"`
	Expected   any    `json:"expected,omitempty"`
	Actual     any    `json:"actual,omitempty"`
	Error      string `json:"error,omitempty"`
}

func oracleTables(c Config) []oracleTable {
	groups := c.SourceCount("entra_groups")
	return []oracleTable{
		{"devices", c.DeviceCount},
		{"users", c.SourceCount("entra_users")},
		{"software_installations", c.SourceCount("intune_detected_apps")},
		{"groups", groups},
		{"group_memberships", groups * 8},
		{"vulnerabilities", c.SourceCount("defender_vulnerabilities")},
		{"cloud_instances", c.SourceCount("aws_ec2_instances") + c.SourceCount("azure_vms")},
		{"alerts", c.SourceCount("defender_alerts") + c.SourceCount("crowdstrike_detections") + c.SourceCount("armis_alerts")},
	}
}

func writeOracleShard(ctx context.Context, c Config, root string, task generationTask) (FileEntry, error) {
	rel := filepath.Join("oracle", task.source, fmt.Sprintf("part-%06d.parquet", task.shard))
	path := filepath.Join(root, rel)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return FileEntry{}, err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".world-*.jsonl")
	if err != nil {
		return FileEntry{}, err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	bw := bufio.NewWriterSize(tmp, 256<<10)
	enc := json.NewEncoder(bw)
	enc.SetEscapeHTML(false)
	for i := task.first; i < task.last; i++ {
		if err := ctx.Err(); err != nil {
			_ = tmp.Close()
			return FileEntry{}, err
		}
		if err := enc.Encode(oracleRow(c, task.source, i)); err != nil {
			_ = tmp.Close()
			return FileEntry{}, err
		}
	}
	if err := bw.Flush(); err != nil {
		_ = tmp.Close()
		return FileEntry{}, err
	}
	if err := tmp.Close(); err != nil {
		return FileEntry{}, err
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		return FileEntry{}, err
	}
	defer db.Close()
	if _, err = db.ExecContext(ctx, "SET threads=1; SET memory_limit='256MB'; SET preserve_insertion_order=true"); err != nil {
		return FileEntry{}, fmt.Errorf("configure oracle writer: %w", err)
	}
	query := fmt.Sprintf("COPY (SELECT * FROM read_json_auto('%s', format='newline_delimited', records=true)) TO '%s' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 100000)", sqlLiteral(tmpName), sqlLiteral(path))
	if _, err = db.ExecContext(ctx, query); err != nil {
		return FileEntry{}, fmt.Errorf("write oracle %s shard %d: %w", task.source, task.shard, err)
	}
	info, err := os.Stat(path)
	if err != nil {
		return FileEntry{}, err
	}
	f, err := os.Open(path)
	if err != nil {
		return FileEntry{}, err
	}
	h := sha256.New()
	_, copyErr := io.Copy(h, f)
	closeErr := f.Close()
	if copyErr != nil {
		return FileEntry{}, copyErr
	}
	if closeErr != nil {
		return FileEntry{}, closeErr
	}
	return FileEntry{Path: filepath.ToSlash(rel), Kind: "oracle", Source: task.source, Shard: task.shard, FirstIndex: task.first, LastIndex: task.last - 1, Records: task.last - task.first, FileBytes: info.Size(), SHA256: hex.EncodeToString(h.Sum(nil))}, nil
}

func oracleRow(c Config, table string, index int64) map[string]any {
	switch table {
	case "devices":
		d := Device(c, index)
		return map[string]any{"tenant": d.Tenant, "device_index": d.Index, "device_id": d.DeviceID, "entra_id": d.EntraID, "user_index": d.UserIndex, "user_id": d.UserID, "group_index": d.GroupIndex, "hostname": d.Hostname, "fqdn": d.FQDN, "serial": d.Serial, "mac": d.MAC, "os": d.OS, "compliant": d.Compliant}
	case "users":
		u := User(c, index)
		return map[string]any{"tenant": u.Tenant, "user_index": u.Index, "user_id": u.UserID, "upn": u.UPN, "display_name": u.DisplayName, "department": u.Department, "enabled": u.Enabled}
	case "software_installations":
		s := Software(c, index)
		return map[string]any{"tenant": s.Tenant, "installation_index": s.Index, "device_index": s.DeviceIndex, "device_id": s.DeviceID, "name": s.Name, "version": s.Version, "publisher": s.Publisher, "cpe": s.CPE, "approved": s.Approved}
	case "groups":
		return map[string]any{"tenant": tenant(index), "group_index": index, "group_id": guid(c.Seed, "entra-group", localIndex(index)), "name": fmt.Sprintf("ATP-Devices-%04d", localIndex(index))}
	case "group_memberships":
		groupIndex, position := index/8, index%8
		d := Device(c, (groupIndex*8+position)%c.DeviceCount)
		return map[string]any{"tenant": tenant(groupIndex), "group_index": groupIndex, "group_id": guid(c.Seed, "entra-group", localIndex(groupIndex)), "position": position, "device_index": d.Index, "device_id": d.DeviceID}
	case "vulnerabilities":
		s := Software(c, index%max(int64(1), c.SourceCount("intune_detected_apps")))
		return map[string]any{"tenant": s.Tenant, "finding_index": index, "device_index": s.DeviceIndex, "device_id": s.DeviceID, "cve_id": fmt.Sprintf("CVE-2025-%05d", 20_000+int(index%max(int64(1), c.SourceCount("cves")))), "software_name": s.Name, "software_version": s.Version, "severity": []string{"LOW", "MEDIUM", "HIGH", "CRITICAL"}[index%4]}
	case "cloud_instances":
		awsCount := c.SourceCount("aws_ec2_instances")
		if index < awsCount {
			return map[string]any{"provider": "aws", "instance_index": index, "resource_id": "i-" + stableHex(c.Seed, "aws-ec2", localIndex(index), 17), "account_or_subscription": awsAccount(index), "network_id": "vpc-" + stableHex(c.Seed, "aws-vpc", localIndex(index%max(int64(1), c.SourceCount("aws_vpcs"))), 17), "subnet_id": "subnet-" + stableHex(c.Seed, "aws-subnet", localIndex(index%max(int64(1), c.SourceCount("aws_subnets"))), 17)}
		}
		i := index - awsCount
		vnetIndex := i % max(int64(1), c.SourceCount("azure_vnets"))
		return map[string]any{"provider": "azure", "instance_index": i, "resource_id": azureResourceID(i, "virtualMachines", fmt.Sprintf("vm-%08d", localIndex(i))), "account_or_subscription": azureSubscription(i), "network_id": azureResourceID(vnetIndex, "virtualNetworks", fmt.Sprintf("vnet-%06d", localIndex(vnetIndex))), "subnet_id": azureResourceID(vnetIndex, "virtualNetworks", fmt.Sprintf("vnet-%06d", localIndex(vnetIndex))) + fmt.Sprintf("/subnets/subnet-%02d", i%32)}
	case "alerts":
		defender := c.SourceCount("defender_alerts")
		crowdstrike := c.SourceCount("crowdstrike_detections")
		source, local := "armis", index-defender-crowdstrike
		if index < defender {
			source, local = "defender", index
		} else if index < defender+crowdstrike {
			source, local = "crowdstrike", index-defender
		}
		d := Device(c, local%c.DeviceCount)
		return map[string]any{"source": source, "alert_index": local, "alert_id": stableHex(c.Seed, source+"_alerts", local, 32), "tenant": d.Tenant, "device_index": d.Index, "device_id": d.DeviceID, "user_id": d.UserID, "severity": []string{"low", "medium", "high"}[local%3]}
	default:
		panic("unknown oracle table " + table)
	}
}

func Questions(c Config) []Question {
	root := "<ROOT>/oracle"
	windows11 := residueCount(c.DeviceCount, 6, 0)
	notepad := residueExcluding(c.DeviceCount, 8, 0, 17, 0)
	groupMemberships := c.SourceCount("entra_groups") * 8
	azureInstances := c.SourceCount("azure_vms")
	highAlerts := residueCount(c.SourceCount("defender_alerts"), 3, 2) + residueCount(c.SourceCount("crowdstrike_detections"), 3, 2) + residueCount(c.SourceCount("armis_alerts"), 3, 2)
	needle := Device(c, min(int64(7), c.DeviceCount-1))
	return []Question{
		{ID: "devices-windows-11", Split: "development-v1", Paraphrases: []string{"How many devices run Windows 11?", "Count the Windows 11 endpoints."}, ExpectedCollections: []string{"intune_devices", "entra_devices", "defender_machines"}, OracleSQL: fmt.Sprintf("SELECT count(*) FROM read_parquet('%s/devices/*.parquet') WHERE os = 'Windows 11'", root), ExpectedScalar: &windows11, Outcome: "exact"},
		{ID: "notepad-862-devices", Split: "development-v1", Paraphrases: []string{"How many devices have Notepad++ 8.6.2 installed?", "Count endpoints with Notepad++ version 8.6.2."}, ExpectedCollections: []string{"intune_detected_apps", "intune_devices"}, ExpectedRelationships: []string{"software.device -> device.id"}, OracleSQL: fmt.Sprintf("SELECT count(DISTINCT device_index) FROM read_parquet('%s/software_installations/*.parquet') WHERE name = 'Notepad++' AND version = '8.6.2'", root), ExpectedScalar: &notepad, Outcome: "exact"},
		{ID: "notepad-users-followup", Split: "development-v1", Paraphrases: []string{"Which users are connected to those devices?", "Who owns the matching endpoints?"}, ExpectedCollections: []string{"intune_detected_apps", "intune_devices", "entra_users"}, ExpectedRelationships: []string{"software.device -> device.id", "device.owner -> user.id"}, OracleSQL: fmt.Sprintf("SELECT count(DISTINCT d.user_id) FROM read_parquet('%s/devices/*.parquet') d JOIN read_parquet('%s/software_installations/*.parquet') s USING (device_index) WHERE s.name = 'Notepad++' AND s.version = '8.6.2'", root, root), Outcome: "oracle_exact"},
		{ID: "planted-device-owner", Split: "development-v1", Paraphrases: []string{"Who owns device " + needle.Hostname + "?", "Find the user attached to " + needle.FQDN + "."}, ExpectedCollections: []string{"defender_machines", "entra_devices", "entra_users"}, ExpectedRelationships: []string{"device.owner -> user.id"}, OracleSQL: fmt.Sprintf("SELECT CAST(user_id AS VARCHAR) FROM read_parquet('%s/devices/*.parquet') WHERE device_index = %d", root, needle.Index), ExpectedText: needle.UserID, Outcome: "exact"},
		{ID: "group-array-memberships", Split: "holdout-v1", Paraphrases: []string{"How many device memberships exist across Entra groups?", "Count all devices listed in group member arrays."}, ExpectedCollections: []string{"entra_groups", "entra_devices"}, ExpectedRelationships: []string{"group.members[].deviceId -> device.deviceId"}, OracleSQL: fmt.Sprintf("SELECT count(*) FROM read_parquet('%s/group_memberships/*.parquet')", root), ExpectedScalar: &groupMemberships, Outcome: "exact"},
		{ID: "azure-instance-count", Split: "holdout-v1", Paraphrases: []string{"How many Azure virtual machines are represented?", "Count cloud instances from Azure."}, ExpectedCollections: []string{"azure_vms"}, OracleSQL: fmt.Sprintf("SELECT count(*) FROM read_parquet('%s/cloud_instances/*.parquet') WHERE provider = 'azure'", root), ExpectedScalar: &azureInstances, Outcome: "exact"},
		{ID: "high-severity-alerts", Split: "holdout-v1", Paraphrases: []string{"How many high severity alerts and detections are there across tools?", "Count high severity security alerts from every source."}, ExpectedCollections: []string{"defender_alerts", "crowdstrike_detections", "armis_alerts"}, ExpectedRelationships: []string{"alert.device -> device.id"}, OracleSQL: fmt.Sprintf("SELECT count(*) FROM read_parquet('%s/alerts/*.parquet') WHERE severity = 'high'", root), ExpectedScalar: &highAlerts, Outcome: "exact"},
		{ID: "cve-version-range", Split: "holdout-v1", Paraphrases: []string{"Which devices are vulnerable to CVE-2025-20000?"}, ExpectedCollections: []string{"cves", "intune_detected_apps", "intune_devices"}, ExpectedRelationships: []string{"software fields -> CPE", "installed version in CVE range"}, Outcome: "exact_or_unsupported", Operator: "semantic_version_range"},
		{ID: "cidr-containment", Split: "holdout-v1", Paraphrases: []string{"Which instances have private addresses inside their subnet CIDR?"}, ExpectedCollections: []string{"aws_ec2_instances", "aws_subnets"}, ExpectedRelationships: []string{"instance.subnet -> subnet.id"}, Outcome: "exact_or_unsupported", Operator: "cidr_contains"},
		{ID: "arn-wildcard", Split: "holdout-v1", Paraphrases: []string{"Which IAM principals can read objects covered by the wildcard resource policies?"}, ExpectedCollections: []string{"aws_iam_principals", "aws_iam_policies"}, Outcome: "exact_or_unsupported", Operator: "arn_wildcard"},
	}
}

func sourceSplits(sources []string) map[string]string {
	result := make(map[string]string, len(sources))
	for _, source := range sources {
		split := "development-v1"
		if strings.HasPrefix(source, "okta_") || strings.HasPrefix(source, "crowdstrike_") || strings.HasPrefix(source, "armis_") || strings.HasPrefix(source, "azure_") {
			split = "holdout-v1"
		}
		result[source] = split
	}
	return result
}

func residueCount(n, modulus, residue int64) int64 {
	if n <= residue {
		return 0
	}
	return 1 + (n-1-residue)/modulus
}

func residueExcluding(n, includeMod, includeResidue, excludeMod, excludeResidue int64) int64 {
	var result int64
	period := lcm(includeMod, excludeMod)
	perPeriod := int64(0)
	for i := int64(0); i < period; i++ {
		if i%includeMod == includeResidue && i%excludeMod != excludeResidue {
			perPeriod++
		}
	}
	result = (n / period) * perPeriod
	for i := (n / period) * period; i < n; i++ {
		if i%includeMod == includeResidue && i%excludeMod != excludeResidue {
			result++
		}
	}
	return result
}

func gcd(a, b int64) int64 {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}
func lcm(a, b int64) int64 { return a / gcd(a, b) * b }

func VerifyOracle(ctx context.Context, root string, questions []Question) ([]OracleCheck, error) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		return nil, err
	}
	defer db.Close()
	checks := make([]OracleCheck, 0, len(questions))
	for _, question := range questions {
		if question.OracleSQL == "" {
			continue
		}
		query := strings.ReplaceAll(question.OracleSQL, "<ROOT>", strings.ReplaceAll(filepath.ToSlash(root), "'", "''"))
		check := OracleCheck{QuestionID: question.ID}
		if question.ExpectedScalar != nil {
			var actual int64
			if err := db.QueryRowContext(ctx, query).Scan(&actual); err != nil {
				check.Error = err.Error()
			} else {
				check.Actual, check.Expected, check.Passed = actual, *question.ExpectedScalar, actual == *question.ExpectedScalar
			}
		} else if question.ExpectedText != "" {
			var actual string
			if err := db.QueryRowContext(ctx, query).Scan(&actual); err != nil {
				check.Error = err.Error()
			} else {
				check.Actual, check.Expected, check.Passed = actual, question.ExpectedText, actual == question.ExpectedText
			}
		} else {
			// This is an independently computed answer rather than a total fixed by
			// construction. It becomes the scale oracle value for comparison with
			// the product path; successful execution is not circular validation.
			var actual int64
			if err := db.QueryRowContext(ctx, query).Scan(&actual); err != nil {
				check.Error = err.Error()
			} else {
				check.Actual, check.Passed = actual, true
			}
		}
		checks = append(checks, check)
	}
	return checks, nil
}

func sqlLiteral(path string) string { return strings.ReplaceAll(filepath.ToSlash(path), "'", "''") }
