package ingest

import (
	"bytes"
	"testing"
)

func TestSecretIsBoundToTheConnection(t *testing.T) {
	key := bytes.Repeat([]byte{7}, 32)
	secret := []byte("simulator-secret-value")
	nonce, boxed, err := seal(key, secret, secretAAD("ingest", "contoso", "intune"))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(boxed, secret) || bytes.Contains(nonce, secret) {
		t.Fatal("ciphertext contains the secret")
	}
	got, err := openBox(key, nonce, boxed, secretAAD("ingest", "contoso", "intune"))
	if err != nil || !bytes.Equal(got, secret) {
		t.Fatal("open", err)
	}
	if _, err = openBox(key, nonce, boxed, secretAAD("ingest", "contoso", "other")); err == nil {
		t.Fatal("opened a secret for a different connection")
	}
	if _, err = openBox(bytes.Repeat([]byte{8}, 32), nonce, boxed, secretAAD("ingest", "contoso", "intune")); err == nil {
		t.Fatal("opened a secret with the wrong master key")
	}
}
