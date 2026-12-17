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
	"encoding/hex"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/pingcap/tidb/pkg/config"
)

// Each local profile owns a separate refresh cache. No AWS credentials are
// attached to a Catalog response or reused across SQL Catalog identities.
var icebergRoleCaches sync.Map

type icebergRoleCache struct {
	mu          sync.Mutex
	credentials *aws.CredentialsCache
	externalID  [sha256.Size]byte
	stsEndpoint string
}

func icebergS3Config(ctx context.Context, cfg config.IcebergCatalog) (aws.Config, string, error) {
	if cfg.StorageProfile == "" {
		awsCfg, err := awsconfig.LoadDefaultConfig(ctx)
		return awsCfg, "", err
	}
	profile, err := config.GetGlobalConfig().Iceberg.ManagedCatalogStorage(cfg)
	if err != nil {
		return aws.Config{}, "", err
	}
	externalID := ""
	if profile.ExternalIDFile != "" {
		externalID, err = readIcebergSecret(profile.ExternalIDFile)
		if err != nil {
			return aws.Config{}, "", err
		}
	}
	digest := sha256.Sum256([]byte(externalID))
	base, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(profile.Region))
	if err != nil {
		return aws.Config{}, "", err
	}
	client := sts.NewFromConfig(base)
	endpoint := aws.ToString(client.Options().BaseEndpoint)
	cacheKey := struct {
		name    string
		profile config.IcebergStorageProfile
	}{cfg.StorageProfile, profile}
	entry, ok := icebergRoleCaches.Load(cacheKey)
	if !ok {
		entry, _ = icebergRoleCaches.LoadOrStore(cacheKey, &icebergRoleCache{})
	}
	cache := entry.(*icebergRoleCache)
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.credentials == nil || cache.externalID != digest || cache.stsEndpoint != endpoint {
		source := stscreds.NewAssumeRoleProvider(client, profile.RoleARN, func(o *stscreds.AssumeRoleOptions) {
			o.RoleSessionName = "tilake-iceberg"
			if externalID != "" {
				o.ExternalID = aws.String(externalID)
			}
		})
		cache.credentials = aws.NewCredentialsCache(source, func(o *aws.CredentialsCacheOptions) {
			o.ExpiryWindow = time.Minute
			o.ExpiryWindowJitterFrac = 0.5
		})
		cache.externalID, cache.stsEndpoint = digest, endpoint
	}
	base.Credentials = cache.credentials
	scope := identityDigest([]string{cfg.StorageProfile, profile.Catalog, profile.DataRoot, profile.RoleARN, endpoint, hex.EncodeToString(digest[:])}, 32)
	return base, scope, nil
}
