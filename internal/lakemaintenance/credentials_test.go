package lakemaintenance

import "testing"

func TestStoragePropertiesCredentialModes(t *testing.T) {
	base := Config{S3Endpoint: "https://s3.us-west-2.amazonaws.com", S3Region: "us-west-2"}
	properties, err := storageProperties(base)
	if err != nil {
		t.Fatal(err)
	}
	if properties["s3.endpoint"] != base.S3Endpoint || properties["s3.region"] != base.S3Region || properties["s3.access-key-id"] != "" || properties["s3.secret-access-key"] != "" {
		t.Fatalf("provider-chain properties leaked static credentials: %#v", properties)
	}

	base.S3Key, base.S3Secret = "local-key", "local-secret"
	properties, err = storageProperties(base)
	if err != nil {
		t.Fatal(err)
	}
	if properties["s3.access-key-id"] != base.S3Key || properties["s3.secret-access-key"] != base.S3Secret {
		t.Fatalf("static credential pair missing: %#v", properties)
	}

	base.S3Secret = ""
	if _, err = storageProperties(base); err == nil {
		t.Fatal("half-configured static credential pair was accepted")
	}
}
