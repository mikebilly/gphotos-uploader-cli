package app_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"

	"github.com/gphotosuploader/gphotos-uploader-cli/internal/app"
	"github.com/gphotosuploader/gphotos-uploader-cli/internal/config"
	"github.com/gphotosuploader/gphotos-uploader-cli/internal/datastore/tokenmanager"
	"github.com/gphotosuploader/gphotos-uploader-cli/internal/log"
	"github.com/gphotosuploader/gphotos-uploader-cli/internal/oauth"
)

type memoryTokens map[string]*oauth2.Token

func (m memoryTokens) Set(email string, token *oauth2.Token) error { m[email] = token; return nil }
func (m memoryTokens) Close() error                                { return nil }
func (m memoryTokens) Get(email string) (*oauth2.Token, error) {
	if t, ok := m[email]; ok {
		return t, nil
	}
	return nil, tokenmanager.ErrTokenNotFound
}

func TestRenewSavedToken(t *testing.T) {
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.Header().Set("Content-Type", "application/json")
		if r.FormValue("refresh_token") != "good" {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"invalid_grant"}`))
			return
		}
		_, _ = w.Write([]byte(`{"access_token":"new","token_type":"Bearer","expires_in":3600}`))
	}))
	defer srv.Close()
	original := oauth.GoogleAuthEndpoint
	oauth.GoogleAuthEndpoint = oauth2.Endpoint{TokenURL: srv.URL, AuthStyle: oauth2.AuthStyleInParams}
	defer func() { oauth.GoogleAuthEndpoint = original }()

	valid := time.Now().Add(time.Hour)
	tests := map[string]struct {
		saved     *oauth2.Token
		wantErr   bool
		wantCalls int
	}{
		"no saved token":                {nil, true, 0},
		"valid but not renewable":       {&oauth2.Token{AccessToken: "old", Expiry: valid}, true, 0},
		"revoked, access token valid":   {&oauth2.Token{AccessToken: "old", RefreshToken: "revoked", Expiry: valid}, true, 1},
		"renewable, access token valid": {&oauth2.Token{AccessToken: "old", RefreshToken: "good", Expiry: valid}, false, 1},
		"renewable, expired":            {&oauth2.Token{AccessToken: "old", RefreshToken: "good", Expiry: time.Now().Add(-time.Hour)}, false, 1},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			calls = 0
			tokens := memoryTokens{}
			if tt.saved != nil {
				tokens["me"] = tt.saved
			}
			a := &app.App{
				Logger:       log.GetInstance(),
				Config:       &config.Config{Account: "me", APIAppCredentials: config.APIAppCredentials{ClientID: "id", ClientSecret: "secret"}},
				TokenManager: tokenmanager.New(tokens),
			}

			err := a.RenewSavedToken(context.Background())

			assert.Equal(t, tt.wantCalls, calls)
			if tt.wantErr {
				assert.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, "new", tokens["me"].AccessToken)
			assert.Equal(t, "good", tokens["me"].RefreshToken, "the refresh token must be kept")
			assert.True(t, tokens["me"].Expiry.After(time.Now()))
		})
	}
}
