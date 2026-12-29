package oauth_test

import (
	"context"
	"net"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gphotosuploader/gphotos-uploader-cli/internal/oauth"
)

func TestGetToken_AsksForRenewableToken(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cfg := validConfig()
	cfg.LocalServerBindAddress = []string{addr}
	cfg.RedirectURL = "https://example.com"

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = oauth.GetToken(ctx, cfg)
	}()

	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	var location string
	require.Eventually(t, func() bool {
		res, err := client.Get("http://" + addr + "/")
		if err != nil {
			return false
		}
		defer res.Body.Close() //nolint:errcheck
		location = res.Header.Get("Location")
		return location != ""
	}, 5*time.Second, 50*time.Millisecond)

	u, err := url.Parse(location)
	require.NoError(t, err)
	assert.Equal(t, "offline", u.Query().Get("access_type"))
	assert.Equal(t, "consent", u.Query().Get("prompt"))
	assert.Equal(t, "https://example.com", u.Query().Get("redirect_uri"))

	cancel()
	<-done
}
