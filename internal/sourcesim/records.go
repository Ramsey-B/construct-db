package sourcesim

// Field sets follow the documented Graph user, Graph device, Intune
// managedDevice and Defender machine resources, limited to the fields the
// Aster Labs corpus already treats as the portable subset.

type GraphUser struct {
	ID                string   `json:"id"`
	DisplayName       string   `json:"displayName"`
	GivenName         string   `json:"givenName"`
	Surname           string   `json:"surname"`
	UserPrincipalName string   `json:"userPrincipalName"`
	Mail              *string  `json:"mail"`
	MobilePhone       *string  `json:"mobilePhone"`
	AccountEnabled    bool     `json:"accountEnabled"`
	Department        *string  `json:"department"`
	JobTitle          string   `json:"jobTitle"`
	OfficeLocation    string   `json:"officeLocation"`
	PreferredLanguage string   `json:"preferredLanguage"`
	UserType          string   `json:"userType"`
	CreatedDateTime   string   `json:"createdDateTime"`
	BusinessPhones    []string `json:"businessPhones"`
}

type GraphDevice struct {
	ID                     string  `json:"id"`
	DeviceID               string  `json:"deviceId"`
	DisplayName            string  `json:"displayName"`
	AccountEnabled         bool    `json:"accountEnabled"`
	OperatingSystem        string  `json:"operatingSystem"`
	OperatingSystemVersion string  `json:"operatingSystemVersion"`
	IsManaged              bool    `json:"isManaged"`
	IsCompliant            *bool   `json:"isCompliant"`
	TrustType              string  `json:"trustType"`
	RegistrationDateTime   string  `json:"registrationDateTime"`
	ApproximateLastSignIn  *string `json:"approximateLastSignInDateTime"`
}

type IntuneDevice struct {
	ID                        string `json:"id"`
	UserID                    string `json:"userId"`
	DeviceName                string `json:"deviceName"`
	ManagedDeviceOwnerType    string `json:"managedDeviceOwnerType"`
	EnrolledDateTime          string `json:"enrolledDateTime"`
	LastSyncDateTime          string `json:"lastSyncDateTime"`
	OperatingSystem           string `json:"operatingSystem"`
	OSVersion                 string `json:"osVersion"`
	ComplianceState           string `json:"complianceState"`
	AzureADDeviceID           string `json:"azureADDeviceId"`
	AzureADRegistered         bool   `json:"azureADRegistered"`
	DeviceRegistrationState   string `json:"deviceRegistrationState"`
	ManagementAgent           string `json:"managementAgent"`
	JailBroken                string `json:"jailBroken"`
	EmailAddress              string `json:"emailAddress"`
	UserPrincipalName         string `json:"userPrincipalName"`
	UserDisplayName           string `json:"userDisplayName"`
	Manufacturer              string `json:"manufacturer"`
	Model                     string `json:"model"`
	SerialNumber              string `json:"serialNumber"`
	IsEncrypted               bool   `json:"isEncrypted"`
	DeviceEnrollmentType      string `json:"deviceEnrollmentType"`
	DeviceCategoryDisplayName string `json:"deviceCategoryDisplayName"`
	TotalStorageSpaceInBytes  int64  `json:"totalStorageSpaceInBytes"`
	FreeStorageSpaceInBytes   int64  `json:"freeStorageSpaceInBytes"`
	EasActivated              bool   `json:"easActivated"`
	EasDeviceID               string `json:"easDeviceId"`
	IsSupervised              bool   `json:"isSupervised"`
}

type DefenderMachine struct {
	ID                    string       `json:"id"`
	ComputerDNSName       string       `json:"computerDnsName"`
	FirstSeen             string       `json:"firstSeen"`
	LastSeen              string       `json:"lastSeen"`
	OSPlatform            string       `json:"osPlatform"`
	Version               string       `json:"version"`
	OSProcessor           string       `json:"osProcessor"`
	OSBuild               *int         `json:"osBuild"`
	OSArchitecture        string       `json:"osArchitecture"`
	HealthStatus          string       `json:"healthStatus"`
	RbacGroupID           int          `json:"rbacGroupId"`
	RbacGroupName         string       `json:"rbacGroupName"`
	RiskScore             string       `json:"riskScore"`
	ExposureLevel         string       `json:"exposureLevel"`
	DeviceValue           string       `json:"deviceValue"`
	AADDeviceID           *string      `json:"aadDeviceId"`
	IsAADJoined           bool         `json:"isAadJoined"`
	MachineTags           []string     `json:"machineTags"`
	IPAddresses           []DefenderIP `json:"ipAddresses"`
	LastIPAddress         string       `json:"lastIpAddress"`
	LastExternalIPAddress string       `json:"lastExternalIpAddress"`
	OnboardingStatus      string       `json:"onboardingStatus"`
}

type DefenderIP struct {
	IPAddress         string `json:"ipAddress"`
	MacAddress        string `json:"macAddress"`
	OperationalStatus string `json:"operationalStatus"`
}
