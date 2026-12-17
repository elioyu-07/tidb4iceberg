// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package icebergcatalog

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/clientcredentials"
	"golang.org/x/sync/singleflight"
)

// The keys are deployment profiles, never values from remote responses.
var catalogOAuthSources sync.Map

var errEmptyIcebergSecret = errors.New("Iceberg credential file is empty")

type catalogOAuthSource struct {
	profile config.IcebergCatalogAuthProfile
	mu      sync.Mutex
	group   singleflight.Group
	token   string
	until   time.Time
	secret  [sha256.Size]byte
}

func oauthSource(p config.IcebergCatalogAuthProfile) *catalogOAuthSource {
	if v, ok := catalogOAuthSources.Load(p); ok {
		return v.(*catalogOAuthSource)
	}
	v, _ := catalogOAuthSources.LoadOrStore(p, &catalogOAuthSource{profile: p})
	return v.(*catalogOAuthSource)
}

func readIcebergSecret(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", errors.New("Iceberg credential file could not be read")
	}
	defer f.Close()
	const maxSecretSize = 64 << 10
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxSecretSize {
		return "", errors.New("invalid Iceberg credential file")
	}
	b, err := io.ReadAll(io.LimitReader(f, maxSecretSize+1))
	value := strings.TrimSpace(string(b))
	if err != nil || len(b) > maxSecretSize || strings.ContainsAny(value, "\r\n\x00") {
		return "", errors.New("invalid Iceberg credential file")
	}
	if value == "" {
		return "", errEmptyIcebergSecret
	}
	return value, nil
}

func (s *catalogOAuthSource) cached(digest [sha256.Size]byte) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.secret == digest && time.Now().Before(s.until) {
		return s.token
	}
	return ""
}

func (s *catalogOAuthSource) invalidate(token string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.token == token {
		s.token = ""
		s.until = time.Time{}
	}
}

func (s *catalogOAuthSource) accessToken(ctx context.Context) (string, error) {
	secret, err := readIcebergSecret(s.profile.OAuth2ClientSecretFile)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256([]byte(secret))
	if token := s.cached(digest); token != "" {
		return token, nil
	}
	result := s.group.DoChan(string(digest[:]), func() (any, error) {
		if token := s.cached(digest); token != "" {
			return token, nil
		}
		// Bound the shared request independently of any one waiting SQL session.
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		httpClient := &http.Client{
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
		ctx = context.WithValue(ctx, oauth2.HTTPClient, httpClient)
		credentials := clientcredentials.Config{
			ClientID: s.profile.OAuth2ClientID, ClientSecret: secret,
			TokenURL: s.profile.OAuth2TokenURL, Scopes: strings.Fields(s.profile.OAuth2Scope),
		}
		token, err := credentials.Token(ctx)
		if err != nil {
			return nil, errors.New("Iceberg OAuth2 token request failed")
		}
		now := time.Now()
		lifetime := token.Expiry.Sub(now)
		if lifetime <= 0 || !validCatalogBearer(token.AccessToken) || !strings.EqualFold(token.Type(), "Bearer") {
			return nil, errors.New("Iceberg OAuth2 returned an invalid bearer token or expiry")
		}
		s.mu.Lock()
		s.token, s.secret, s.until = token.AccessToken, digest, token.Expiry.Add(-min(30*time.Second, lifetime/10))
		s.mu.Unlock()
		return token.AccessToken, nil
	})
	select {
	case r := <-result:
		if r.Err != nil {
			return "", r.Err
		}
		return r.Val.(string), nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func validCatalogBearer(s string) bool {
	if s == "" || len(s) > 64<<10 {
		return false
	}
	for _, c := range s {
		if c > 126 || c <= 32 {
			return false
		}
	}
	return true
}
