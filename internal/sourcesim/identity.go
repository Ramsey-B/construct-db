package sourcesim

// Okta, Google Workspace and Entra group/role documents. Shared people use the
// same login in every directory they belong to. Private tails use their own
// logins, so they do not join to another product.

type OktaUser struct {
	ID              string      `json:"id"`
	Status          string      `json:"status"`
	Created         string      `json:"created"`
	Activated       *string     `json:"activated"`
	StatusChanged   string      `json:"statusChanged"`
	LastLogin       *string     `json:"lastLogin"`
	LastUpdated     string      `json:"lastUpdated"`
	PasswordChanged *string     `json:"passwordChanged"`
	Profile         OktaProfile `json:"profile"`
	Credentials     struct {
		Provider struct {
			Type string `json:"type"`
			Name string `json:"name"`
		} `json:"provider"`
	} `json:"credentials"`
	Type struct {
		ID string `json:"id"`
	} `json:"type"`
	Links struct {
		Self struct {
			Href string `json:"href"`
		} `json:"self"`
	} `json:"_links"`
}

type OktaProfile struct {
	Login          string `json:"login"`
	Email          string `json:"email"`
	FirstName      string `json:"firstName"`
	LastName       string `json:"lastName"`
	DisplayName    string `json:"displayName"`
	Department     string `json:"department"`
	Organization   string `json:"organization"`
	Title          string `json:"title"`
	EmployeeNumber string `json:"employeeNumber"`
}

type OktaGroup struct {
	ID      string `json:"id"`
	Type    string `json:"type"`
	Created string `json:"created"`
	Profile struct {
		Name        string `json:"name"`
		Description string `json:"description"`
	} `json:"profile"`
}

type WorkspaceUser struct {
	Kind         string `json:"kind"`
	ID           string `json:"id"`
	PrimaryEmail string `json:"primaryEmail"`
	Name         struct {
		FullName   string `json:"fullName"`
		GivenName  string `json:"givenName"`
		FamilyName string `json:"familyName"`
	} `json:"name"`
	OrgUnitPath               string `json:"orgUnitPath"`
	Suspended                 bool   `json:"suspended"`
	CustomerID                string `json:"customerId"`
	IsAdmin                   bool   `json:"isAdmin"`
	IsDelegatedAdmin          bool   `json:"isDelegatedAdmin"`
	AgreedToTerms             bool   `json:"agreedToTerms"`
	ChangePasswordAtNextLogin bool   `json:"changePasswordAtNextLogin"`
	CreationTime              string `json:"creationTime"`
	LastLoginTime             string `json:"lastLoginTime"`
	Etag                      string `json:"etag"`
	Emails                    []struct {
		Address string `json:"address"`
		Primary bool   `json:"primary"`
		Type    string `json:"type"`
	} `json:"emails"`
}

type ChromeOSDevice struct {
	Kind              string `json:"kind"`
	DeviceID          string `json:"deviceId"`
	SerialNumber      string `json:"serialNumber"`
	Status            string `json:"status"`
	Model             string `json:"model"`
	OSVersion         string `json:"osVersion"`
	PlatformVersion   string `json:"platformVersion"`
	FirmwareVersion   string `json:"firmwareVersion"`
	BootMode          string `json:"bootMode"`
	MacAddress        string `json:"macAddress"`
	OrgUnitPath       string `json:"orgUnitPath"`
	Etag              string `json:"etag"`
	AnnotatedUser     string `json:"annotatedUser"`
	AnnotatedLocation string `json:"annotatedLocation"`
	LastSync          string `json:"lastSync"`
}

type GraphGroup struct {
	ID              string   `json:"id"`
	DisplayName     string   `json:"displayName"`
	Description     string   `json:"description"`
	MailEnabled     bool     `json:"mailEnabled"`
	SecurityEnabled bool     `json:"securityEnabled"`
	Mail            *string  `json:"mail"`
	MailNickname    string   `json:"mailNickname"`
	GroupTypes      []string `json:"groupTypes"`
}

type RoleAssignment struct {
	ID               string `json:"id"`
	PrincipalID      string `json:"principalId"`
	RoleDefinitionID string `json:"roleDefinitionId"`
	DirectoryScopeID string `json:"directoryScopeId"`
}

func (w *World) oktaUser(index int64) OktaUser {
	first, last, full := personName(index)
	login := w.login(index, "")
	if index >= w.Scenario.People {
		login = w.login(index, "oktaonly")
	}
	status := "ACTIVE"
	switch {
	case index%41 == 0:
		status = "DEPROVISIONED"
	case index%29 == 0:
		status = "SUSPENDED"
	}
	activated := stamp(w.Scenario.clock(), 100+index%300)
	loginAt := stamp(w.Scenario.clock(), index%20)
	user := OktaUser{
		ID: "00u" + digest(w.Scenario.Seed, "okta-user", index)[:17], Status: status,
		Created: stamp(w.Scenario.clock(), 120+index%400), StatusChanged: stamp(w.Scenario.clock(), index%30),
		LastUpdated: stamp(w.Scenario.clock(), index%15),
		Profile: OktaProfile{
			Login: login, Email: login, FirstName: first, LastName: last, DisplayName: full,
			Department: departmentName(index), Organization: "Contoso", Title: "Team member",
			EmployeeNumber: "C" + digest(w.Scenario.Seed, "employee", index)[:8],
		},
	}
	user.Type.ID = "oty" + digest(w.Scenario.Seed, "okta-type", 0)[:17]
	user.Credentials.Provider.Type = "OKTA"
	user.Credentials.Provider.Name = "OKTA"
	user.Links.Self.Href = "https://contoso.okta.example.test/api/v1/users/" + user.ID
	if status != "DEPROVISIONED" {
		user.Activated = &activated
		user.LastLogin = &loginAt
		changed := stamp(w.Scenario.clock(), 40+index%80)
		user.PasswordChanged = &changed
	}
	return user
}

func (w *World) workspaceUser(index int64) WorkspaceUser {
	first, last, full := personName(index)
	login := w.login(index, "")
	if index >= w.Scenario.People {
		login = w.login(index, "workspaceonly")
	}
	user := WorkspaceUser{
		Kind: "admin#directory#user", ID: digest(w.Scenario.Seed, "workspace-user", index)[:21],
		PrimaryEmail: login, OrgUnitPath: "/" + departmentName(index), Suspended: index%29 == 0,
		CustomerID:    "C" + digest(w.Scenario.Seed, "workspace-customer", 0)[:8],
		AgreedToTerms: true, CreationTime: stamp(w.Scenario.clock(), 120+index%400),
		LastLoginTime: stamp(w.Scenario.clock(), index%20),
		Etag:          digest(w.Scenario.Seed, "workspace-etag", index)[:16],
	}
	user.Name.FullName = full
	user.Name.GivenName = first
	user.Name.FamilyName = last
	user.Emails = append(user.Emails, struct {
		Address string `json:"address"`
		Primary bool   `json:"primary"`
		Type    string `json:"type"`
	}{Address: login, Primary: true, Type: "work"})
	return user
}

func (w *World) chromeOSDevice(index int64) ChromeOSDevice {
	device := ChromeOSDevice{
		Kind: "admin#directory#chromeosdevice", DeviceID: guid(w.Scenario.Seed, "chromeos", index),
		SerialNumber: "CRO" + pad(index), Status: "ACTIVE", Model: "Dell Latitude 5450 Chromebook",
		OSVersion: "126.0.6478.126", PlatformVersion: "15886.44.0", FirmwareVersion: "Google_Nissa.14505.493.0",
		BootMode: "Verified", MacAddress: "001122334455", OrgUnitPath: "/Devices", AnnotatedLocation: "Boise",
		Etag: digest(w.Scenario.Seed, "chromeos-etag", index)[:16], LastSync: stamp(w.Scenario.clock(), index%15),
	}
	if w.Scenario.People > 0 {
		owner := index % w.Scenario.People
		if inWorkspace(owner) {
			device.AnnotatedUser = w.login(owner, "")
		}
	}
	return device
}

func (w *World) graphGroup(index int64) GraphGroup {
	name := departmentName(index)
	return GraphGroup{
		ID: guid(w.Scenario.Seed, "entra-group", index), DisplayName: name,
		Description: name + " department", SecurityEnabled: true, MailNickname: name, GroupTypes: []string{},
	}
}

func (w *World) oktaGroup(index int64) OktaGroup {
	name := departmentName(index)
	group := OktaGroup{
		ID: "00g" + digest(w.Scenario.Seed, "okta-group", index)[:17], Type: "OKTA_GROUP",
		Created: stamp(w.Scenario.clock(), 400),
	}
	group.Profile.Name = name
	group.Profile.Description = name + " department"
	return group
}

func (w *World) roleAssignment(index int64) RoleAssignment {
	return RoleAssignment{
		ID:               guid(w.Scenario.Seed, "role-assignment", index),
		PrincipalID:      guid(w.Scenario.Seed, "entra-user", index),
		RoleDefinitionID: guid(w.Scenario.Seed, "role-definition", index%3),
		DirectoryScopeID: "/",
	}
}

func pad(index int64) string {
	return digest(0, "pad", index)[:12]
}
