package main

import (
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"os"
)

// runGenSecret prints a fresh random key for TELEDRIVE_SECRET_KEY. The key is
// used to derive the session token HMAC and every file's stream cipher, so it
// must be high-entropy and stable for the lifetime of the instance: rotating
// it invalidates all logins and makes previously uploaded files unreadable.
func runGenSecret() {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		fmt.Fprintf(os.Stderr, "Error generating secret: %v\n", err)
		os.Exit(1)
	}
	fmt.Println(base64.RawURLEncoding.EncodeToString(buf))
}
