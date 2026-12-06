//go:build !dev

package main

// insecureFromEnv: a production build always checks TLS; RETYC_INSECURE is ignored.
func insecureFromEnv() bool { return false }
