package webhook

import (
	"errors"
	"testing"
)

func TestSignMatchesGitHubExample(t *testing.T) {
	// The example from GitHub's "Validating webhook deliveries" docs.
	got := Sign([]byte("It's a Secret to Everybody"), []byte("Hello, World!"))
	want := "sha256=757107ea0eb2509fc211221cce984b8a37570b6d7586c22c46f4379c8b043e17"
	if got != want {
		t.Fatalf("Sign = %s, want %s", got, want)
	}
}

func TestVerify(t *testing.T) {
	secret := []byte("s3cret")
	body := []byte(`{"ref":"refs/heads/lab/trunk"}`)
	good := Sign(secret, body)
	if err := Verify(secret, body, good); err != nil {
		t.Fatalf("good signature rejected: %v", err)
	}
	bad := []struct{ name, header string }{
		{"missing", ""},
		{"sha1 prefix", "sha1=abc"},
		{"not hex", "sha256=zz"},
		{"other secret", Sign([]byte("other"), body)},
		{"other body", Sign(secret, []byte("{}"))},
	}
	for _, c := range bad {
		if err := Verify(secret, body, c.header); !errors.Is(err, ErrBadSignature) {
			t.Errorf("%s: err = %v, want ErrBadSignature", c.name, err)
		}
	}
	if err := Verify(nil, body, good); err == nil {
		t.Error("empty secret accepted")
	}
}
