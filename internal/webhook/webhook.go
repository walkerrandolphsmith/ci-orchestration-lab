// Package webhook verifies and parses GitHub push webhooks.
package webhook

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
)

// SignatureHeader is the header GitHub signs the body with.
const SignatureHeader = "X-Hub-Signature-256"

// EventHeader names the event type.
const EventHeader = "X-GitHub-Event"

// DeliveryHeader is the unique id of one delivery.
const DeliveryHeader = "X-GitHub-Delivery"

// ErrBadSignature means the signature is missing or does not match the body.
var ErrBadSignature = errors.New("webhook signature does not match")

// Sign returns the X-Hub-Signature-256 value for body: "sha256=" and the
// hex HMAC-SHA256 of the body with the secret as key.
func Sign(secret, body []byte) string {
	m := hmac.New(sha256.New, secret)
	m.Write(body)
	return "sha256=" + hex.EncodeToString(m.Sum(nil))
}

// Verify checks a signature header against the body in constant time.
func Verify(secret, body []byte, header string) error {
	if len(secret) == 0 {
		return errors.New("webhook secret is empty")
	}
	hexsum, ok := strings.CutPrefix(header, "sha256=")
	if !ok {
		return ErrBadSignature
	}
	got, err := hex.DecodeString(hexsum)
	if err != nil {
		return ErrBadSignature
	}
	m := hmac.New(sha256.New, secret)
	m.Write(body)
	if !hmac.Equal(got, m.Sum(nil)) {
		return ErrBadSignature
	}
	return nil
}

// Push is the part of GitHub's push event payload the receiver uses.
type Push struct {
	Ref        string     `json:"ref"`
	Before     string     `json:"before"`
	After      string     `json:"after"`
	Created    bool       `json:"created"`
	Deleted    bool       `json:"deleted"`
	Forced     bool       `json:"forced"`
	Commits    []Commit   `json:"commits"`
	Repository Repository `json:"repository"`
}

// Commit is one commit of a push. GitHub lists them oldest first.
type Commit struct {
	ID        string `json:"id"`
	Message   string `json:"message"`
	Timestamp string `json:"timestamp"`
}

// Repository identifies the repository of the push.
type Repository struct {
	FullName string `json:"full_name"`
}
