//go:build windows

package cfg

import (
	"net/http"
	"os/exec"
	"regexp"
	"testing"

	"github.com/stretchr/testify/require"
)

// Windows version discovery is part of every API client's User-Agent. It must
// remain available even when the command shell is not on the process PATH.
func TestWindowsUserAgentWithoutCommandShell(t *testing.T) {
	previousOSInfo := osInfo
	osInfo = ""
	t.Cleanup(func() { osInfo = previousOSInfo })

	t.Setenv("PATH", t.TempDir())
	_, err := exec.LookPath("cmd")
	require.Error(t, err, "the regression must exercise an unavailable shell")

	header := AddUserAgent(make(http.Header))
	require.Regexp(t, regexp.MustCompile("render-cli/[^ ]+ \\(Windows - [0-9]+\\.[0-9]+\\.[0-9]+(?:\\.[0-9]+)?\\)"), header.Get("User-Agent"))
}
