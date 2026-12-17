package sourcesim

import (
	"fmt"
	"strconv"
	"strings"
)

// AWS and GCP resources are their own world: accounts, networks and instances,
// sized like a small organization rather than like the endpoint fleet. IAM users
// and bindings reuse directory logins, which is how those relationships form.

const (
	awsAccounts        = 6
	awsRegions         = 2
	vpcsPerRegion      = 2
	subnetsPerVPC      = 2
	instancesPerSubnet = 4
	awsVPCCount        = awsAccounts * awsRegions * vpcsPerRegion
	awsSubnetCount     = awsVPCCount * subnetsPerVPC
	awsInstanceCount   = awsSubnetCount * instancesPerSubnet

	gcpProjects      = 4
	gcpRegions       = 2
	gcpSubnetsPer    = 2
	gcpInstancesPer  = 3
	gcpSubnetCount   = gcpProjects * gcpRegions * gcpSubnetsPer
	gcpInstanceCount = gcpSubnetCount * gcpInstancesPer
)

var awsRegionNames = [awsRegions]string{"us-east-1", "us-west-2"}
var gcpZones = [gcpRegions]string{"us-central1-a", "europe-west1-b"}
var gcpProjectNames = [gcpProjects]string{"contoso-prod", "contoso-dev", "contoso-security", "contoso-sandbox"}

type EC2Instance struct {
	InstanceID       string `json:"InstanceId"`
	InstanceType     string `json:"InstanceType"`
	ImageID          string `json:"ImageId"`
	VpcID            string `json:"VpcId"`
	SubnetID         string `json:"SubnetId"`
	PrivateIPAddress string `json:"PrivateIpAddress"`
	State            struct {
		Name string `json:"Name"`
		Code int    `json:"Code"`
	} `json:"State"`
	Placement struct {
		AvailabilityZone string `json:"AvailabilityZone"`
	} `json:"Placement"`
	Tags []struct {
		Key   string `json:"Key"`
		Value string `json:"Value"`
	} `json:"Tags"`
	account int
}

type VPC struct {
	VpcID     string `json:"VpcId"`
	OwnerID   string `json:"OwnerId"`
	CidrBlock string `json:"CidrBlock"`
	State     string `json:"State"`
	Tags      []struct {
		Key   string `json:"Key"`
		Value string `json:"Value"`
	} `json:"Tags"`
}

type Subnet struct {
	SubnetID         string `json:"SubnetId"`
	VpcID            string `json:"VpcId"`
	CidrBlock        string `json:"CidrBlock"`
	AvailabilityZone string `json:"AvailabilityZone"`
	State            string `json:"State"`
}

type IAMUser struct {
	UserName   string `json:"UserName"`
	UserID     string `json:"UserId"`
	Arn        string `json:"Arn"`
	Path       string `json:"Path"`
	CreateDate string `json:"CreateDate"`
}

type GCPInstance struct {
	Kind              string `json:"kind"`
	ID                string `json:"id"`
	Name              string `json:"name"`
	Zone              string `json:"zone"`
	MachineType       string `json:"machineType"`
	Status            string `json:"status"`
	NetworkInterfaces []struct {
		Network    string `json:"network"`
		Subnetwork string `json:"subnetwork"`
		NetworkIP  string `json:"networkIP"`
	} `json:"networkInterfaces"`
}

type GCPNetwork struct {
	Kind        string   `json:"kind"`
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	AutoCreate  bool     `json:"autoCreateSubnetworks"`
	Subnetworks []string `json:"subnetworks"`
}

type GCPSubnet struct {
	Kind        string `json:"kind"`
	ID          string `json:"id"`
	Name        string `json:"name"`
	Network     string `json:"network"`
	IPCidrRange string `json:"ipCidrRange"`
	Region      string `json:"region"`
}

type GCPIAMBinding struct {
	Role    string   `json:"role"`
	Members []string `json:"members"`
}

func accountID(index int) string { return fmt.Sprintf("%012d", 111122220000+index) }

func (w *World) ec2Instance(index int64) EC2Instance {
	subnet := int(index) / instancesPerSubnet
	region := (subnet / subnetsPerVPC / vpcsPerRegion) % awsRegions
	vpcIndex := subnet / subnetsPerVPC
	item := EC2Instance{
		InstanceID: "i-" + digest(w.Scenario.Seed, "ec2", index)[:17], InstanceType: "t3.medium",
		ImageID: "ami-" + digest(w.Scenario.Seed, "ami", index)[:17], VpcID: w.vpc(int64(vpcIndex)).VpcID,
		SubnetID:         w.subnet(int64(subnet)).SubnetID,
		PrivateIPAddress: fmt.Sprintf("10.%d.%d.%d", (index/65536)%256, (index/256)%256, index%254+1),
		account:          vpcIndex / (awsRegions * vpcsPerRegion),
	}
	item.State.Name = "running"
	item.State.Code = 16
	item.Placement.AvailabilityZone = awsRegionNames[region] + "a"
	item.Tags = append(item.Tags, struct {
		Key   string `json:"Key"`
		Value string `json:"Value"`
	}{Key: "Name", Value: "app-" + pad(index)})
	return item
}

func (w *World) vpc(index int64) VPC {
	region := (int(index) / vpcsPerRegion) % awsRegions
	account := int(index) / (awsRegions * vpcsPerRegion)
	item := VPC{VpcID: "vpc-" + digest(w.Scenario.Seed, "vpc", index)[:8], OwnerID: accountID(account), CidrBlock: "10.0.0.0/16", State: "available"}
	item.Tags = append(item.Tags, struct {
		Key   string `json:"Key"`
		Value string `json:"Value"`
	}{Key: "Name", Value: awsRegionNames[region] + "-main"})
	return item
}

func (w *World) subnet(index int64) Subnet {
	region := (int(index) / subnetsPerVPC / vpcsPerRegion) % awsRegions
	return Subnet{
		SubnetID: "subnet-" + digest(w.Scenario.Seed, "subnet", index)[:8],
		VpcID:    w.vpc(index / subnetsPerVPC).VpcID, CidrBlock: "10.0.1.0/24",
		AvailabilityZone: awsRegionNames[region] + "a", State: "available",
	}
}

func (w *World) iamUser(index int64) IAMUser {
	person := w.user(index)
	name := person.UserPrincipalName
	if at := len(name); at > 0 {
		for i := 0; i < len(name); i++ {
			if name[i] == '@' {
				name = name[:i]
				break
			}
		}
	}
	return IAMUser{
		UserName: name, UserID: "AIDA" + strings.ToUpper(digest(w.Scenario.Seed, "iam-user", index)[:17]),
		Arn: "arn:aws:iam::" + accountID(int(index)%awsAccounts) + ":user/" + name, Path: "/",
		CreateDate: stamp(w.Scenario.clock(), 200),
	}
}

func (w *World) gcpInstance(index int64) GCPInstance {
	subnet := int(index) / gcpInstancesPer
	zone := (subnet / gcpSubnetsPer) % gcpRegions
	project := subnet / (gcpRegions * gcpSubnetsPer)
	if project >= gcpProjects {
		project = gcpProjects - 1
	}
	projectName := gcpProjectNames[project]
	zoneName := gcpZones[zone]
	base := "https://www.googleapis.com/compute/v1/projects/" + projectName
	item := GCPInstance{
		Kind: "compute#instance", ID: strconv.FormatInt(8_000_000_000_000_000_000+index, 10), Name: "vm-" + pad(index),
		Zone: base + "/zones/" + zoneName, MachineType: base + "/zones/" + zoneName + "/machineTypes/e2-medium", Status: "RUNNING",
	}
	region := zoneName
	if cut := strings.LastIndex(zoneName, "-"); cut > 0 {
		region = zoneName[:cut]
	}
	item.NetworkInterfaces = []struct {
		Network    string `json:"network"`
		Subnetwork string `json:"subnetwork"`
		NetworkIP  string `json:"networkIP"`
	}{{
		Network: base + "/global/networks/" + projectName, Subnetwork: base + "/regions/" + region + "/subnetworks/app",
		NetworkIP: "10.8.0.10",
	}}
	return item
}

func (w *World) gcpNetwork(index int64) GCPNetwork {
	name := gcpProjectNames[index]
	base := "https://www.googleapis.com/compute/v1/projects/" + name
	return GCPNetwork{
		Kind: "compute#network", ID: pad(index), Name: name, AutoCreate: false,
		Subnetworks: []string{base + "/regions/us-central1/subnetworks/app", base + "/regions/europe-west1/subnetworks/app"},
	}
}

func (w *World) gcpSubnet(index int64) GCPSubnet {
	project := int(index) / (gcpRegions * gcpSubnetsPer)
	if project >= gcpProjects {
		project = gcpProjects - 1
	}
	name := gcpProjectNames[project]
	base := "https://www.googleapis.com/compute/v1/projects/" + name
	region := gcpZones[(int(index)/gcpSubnetsPer)%gcpRegions]
	if cut := strings.LastIndex(region, "-"); cut > 0 {
		region = region[:cut]
	}
	return GCPSubnet{
		Kind: "compute#subnetwork", ID: pad(index), Name: "app",
		Network: base + "/global/networks/" + name, IPCidrRange: "10.8.0.0/20",
		Region: base + "/regions/" + region,
	}
}

func (w *World) gcpBinding(index int64) GCPIAMBinding {
	return GCPIAMBinding{Role: "roles/viewer", Members: []string{"user:" + w.login(index, "")}}
}
