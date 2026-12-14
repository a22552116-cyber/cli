package cfg

import (
	"fmt"

	"golang.org/x/sys/windows"
	"golang.org/x/sys/windows/registry"
)

// Read the native version without starting a command shell or parsing
// localized output. Every API client needs this before making its first request.
func getOSInfo() string {
	info := windows.RtlGetVersion()
	version := fmt.Sprintf("%d.%d.%d", info.MajorVersion, info.MinorVersion, info.BuildNumber)

	// Preserve the update revision reported by "ver" when Windows exposes it.
	key, err := registry.OpenKey(registry.LOCAL_MACHINE,
		`SOFTWARE\Microsoft\Windows NT\CurrentVersion`, registry.QUERY_VALUE)
	if err == nil {
		defer key.Close()
		if revision, _, err := key.GetIntegerValue("UBR"); err == nil {
			version = fmt.Sprintf("%s.%d", version, revision)
		}
	}
	return "Windows - " + version
}
