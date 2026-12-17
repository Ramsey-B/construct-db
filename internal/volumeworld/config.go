package volumeworld

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"sort"
)

const GeneratorVersion = "constructdb-volume-world-v1.3.0"

// Config is the complete, content-addressed input to one generated world. Output
// location and worker count deliberately are not part of it: neither may change
// the bytes in the dataset.
type Config struct {
	Version       string   `json:"version"`
	Seed          uint64   `json:"seed"`
	DeviceCount   int64    `json:"device_count"`
	ShardRecords  int64    `json:"shard_records"`
	ChangeSteps   int      `json:"change_steps"`
	PaddingBytes  int      `json:"padding_bytes"`
	Sources       []string `json:"sources"`
	QuestionSuite string   `json:"question_suite"`
}

type RunOptions struct {
	Root        string
	Workers     int
	VerifyCache bool
	Progress    func(Progress)
}

type Progress struct {
	Completed int
	Total     int
	Records   int64
	FileBytes int64
}

type sourceSpec struct {
	Name        string
	Numerator   int64
	Denominator int64
}

var sourceSpecs = []sourceSpec{
	{"entra_users", 55, 100},
	{"okta_users", 45, 100},
	{"entra_devices", 100, 100},
	{"intune_devices", 95, 100},
	{"defender_machines", 85, 100},
	{"crowdstrike_devices", 75, 100},
	{"armis_devices", 60, 100},
	{"intune_detected_apps", 280, 100},
	{"defender_software", 240, 100},
	{"cves", 30, 100},
	{"defender_vulnerabilities", 150, 100},
	{"crowdstrike_vulnerabilities", 110, 100},
	{"entra_groups", 3, 100},
	{"intune_compliance_policies", 1, 100},
	{"intune_configuration_policies", 1, 100},
	{"entra_conditional_access_policies", 1, 100},
	{"aws_iam_principals", 8, 100},
	{"aws_iam_policies", 4, 100},
	{"aws_ec2_instances", 20, 100},
	{"aws_vpcs", 1, 100},
	{"aws_subnets", 3, 100},
	{"aws_security_groups", 5, 100},
	{"azure_role_assignments", 8, 100},
	{"azure_vms", 20, 100},
	{"azure_vnets", 1, 100},
	{"azure_subnets", 3, 100},
	{"defender_alerts", 12, 100},
	{"crowdstrike_detections", 10, 100},
	{"armis_alerts", 8, 100},
}

func SourceNames() []string {
	result := make([]string, len(sourceSpecs))
	for i := range sourceSpecs {
		result[i] = sourceSpecs[i].Name
	}
	return result
}

// Profile returns a practical local fixture or a declared scale rung. Large
// profiles are opt-in and are expected to be retained and reused.
func Profile(name string) (Config, error) {
	c := Config{
		Version: GeneratorVersion, Seed: 0x6a736f6e73746f72,
		ShardRecords: 100_000, ChangeSteps: 2, PaddingBytes: 2400,
		Sources: SourceNames(), QuestionSuite: "frozen-v1",
	}
	switch name {
	case "tiny":
		c.DeviceCount, c.ShardRecords, c.PaddingBytes = 24, 64, 96
	case "smoke":
		c.DeviceCount, c.ShardRecords, c.PaddingBytes = 1_000, 2_000, 384
	case "v0-50gb":
		// 2.35M canonical devices render about 33.6M vendor objects. At the
		// reference 1.6-KiB compressed/object this is approximately 50 GiB.
		c.DeviceCount = 2_350_000
	case "reference-1.2tb":
		// The fixed source ratios render approximately 751M objects.
		c.DeviceCount = 52_520_000
	case "5tb":
		c.DeviceCount = 218_530_000
	case "10tb":
		c.DeviceCount = 437_060_000
	default:
		return Config{}, fmt.Errorf("unknown volume-world profile %q", name)
	}
	return c, c.Validate()
}

func (c Config) Validate() error {
	if c.Version != GeneratorVersion {
		return fmt.Errorf("unsupported generator version %q", c.Version)
	}
	if c.DeviceCount < 1 || c.ShardRecords < 1 || c.ShardRecords > 5_000_000 {
		return errors.New("device_count and shard_records must be positive and shard_records <= 5000000")
	}
	if c.ChangeSteps < 0 || c.ChangeSteps > 32 || c.PaddingBytes < 0 || c.PaddingBytes > 1<<20 {
		return errors.New("change_steps or padding_bytes exceeds generator bounds")
	}
	if c.QuestionSuite != "frozen-v1" {
		return errors.New("question_suite must be frozen-v1")
	}
	known := map[string]bool{}
	for _, spec := range sourceSpecs {
		known[spec.Name] = true
	}
	seen := map[string]bool{}
	for _, source := range c.Sources {
		if !known[source] || seen[source] {
			return fmt.Errorf("unknown or duplicate source %q", source)
		}
		seen[source] = true
	}
	if len(c.Sources) == 0 {
		return errors.New("at least one source is required")
	}
	return nil
}

func (c Config) canonical() Config {
	c.Sources = append([]string(nil), c.Sources...)
	sort.Strings(c.Sources)
	return c
}

func (c Config) Digest() (string, error) {
	if err := c.Validate(); err != nil {
		return "", err
	}
	body, err := json.Marshal(c.canonical())
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:]), nil
}

func (c Config) SourceCount(source string) int64 {
	for _, spec := range sourceSpecs {
		if spec.Name == source {
			return (c.DeviceCount*spec.Numerator + spec.Denominator - 1) / spec.Denominator
		}
	}
	return 0
}

func (c Config) ObjectCount() int64 {
	var total int64
	for _, source := range c.Sources {
		total += c.SourceCount(source)
	}
	return total
}

func NormalizeRunOptions(o RunOptions) (RunOptions, error) {
	if o.Root == "" {
		return RunOptions{}, errors.New("output root is required")
	}
	if o.Workers == 0 {
		o.Workers = min(runtime.GOMAXPROCS(0), 8)
	}
	if o.Workers < 1 || o.Workers > 128 {
		return RunOptions{}, errors.New("workers must be between 1 and 128")
	}
	return o, nil
}
