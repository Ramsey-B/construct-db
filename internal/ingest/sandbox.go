package ingest

import (
	"context"
	"errors"
	"net/url"
	"os/exec"
	"strings"
)

// Box is the launch boundary for one run. The command receives the proxy and
// the memory class, not the bearer token. This prepares a process with that
// boundary; it does not start an OCI container.
type Box struct {
	Proxy  string
	Class  string
	Args   []string
	Secret []byte
}

// Command returns a process whose environment points only at the proxy.
func (b Box) Command(ctx context.Context) (*exec.Cmd, error) {
	limit, err := Reservation(b.Class)
	if err != nil || len(b.Args) == 0 {
		return nil, errors.New("sandbox command is not allowed")
	}
	proxy, err := url.Parse(b.Proxy)
	if err != nil || proxy.Host == "" || (proxy.Scheme != "http" && proxy.Scheme != "https") {
		return nil, errors.New("sandbox command is not allowed")
	}
	secret := string(b.Secret)
	for _, arg := range b.Args {
		if secret != "" && strings.Contains(arg, secret) {
			return nil, errors.New("sandbox command is not allowed")
		}
	}
	cmd := exec.CommandContext(ctx, b.Args[0], b.Args[1:]...)
	cmd.Env = []string{
		"HTTP_PROXY=" + proxy.String(),
		"HTTPS_PROXY=" + proxy.String(),
		"NO_PROXY=",
	}
	cmd.Env = append(cmd.Env, "CONSTRUCTDB_MEMORY_BYTES="+itoa(limit))
	return cmd, nil
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
