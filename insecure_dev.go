//go:build dev

package main

import (
	"os"
	"strconv"

	"k8s.io/klog/v2"
)

// insecureFromEnv: a development build (-tags dev) skips the TLS checks when RETYC_INSECURE is
// true, as a development build of retyc-cli does.
func insecureFromEnv() bool {
	v, _ := strconv.ParseBool(os.Getenv("RETYC_INSECURE"))
	if v {
		klog.Warning("RETYC_INSECURE: TLS certificates of the Retyc API are not checked")
	}

	return v
}
