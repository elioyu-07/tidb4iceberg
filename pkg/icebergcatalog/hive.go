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
	"errors"
	"iter"
	"net"
	"slices"
	"strings"
	"time"

	"github.com/apache/iceberg-go/catalog"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/thrift/lib/go/thrift"
	"github.com/beltran/gohive/hive_metastore"
	"github.com/pingcap/tidb/pkg/config"
)

type hiveCatalog struct {
	cfg       config.IcebergCatalog
	profile   config.IcebergCatalogAuthProfile
	endpoints []string
	active    int
	conn      net.Conn
	client    *hive_metastore.ThriftHiveMetastoreClient
	stop      func() bool
}

func openHiveCatalog(ctx context.Context, cfg config.IcebergCatalog, profile config.IcebergCatalogAuthProfile) (context.Context, *Catalog, func(), error) {
	if err := cfg.ValidateManagedCatalog(); err != nil {
		return ctx, nil, nil, err
	}
	endpoints, err := config.IcebergHMSEndpoints(cfg.URI)
	if err != nil {
		return ctx, nil, nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	client := &hiveCatalog{cfg: cfg, profile: profile, endpoints: endpoints}
	return ctx, &Catalog{cfg: cfg, reader: client}, func() {
		client.close()
		cancel()
	}, nil
}

func (c *hiveCatalog) close() {
	if c.conn != nil {
		c.stop()
		_ = c.conn.Close()
		c.conn = nil
		c.client = nil
	}
}

func (c *hiveCatalog) connect(ctx, attempt context.Context, endpoint string) error {
	conn, err := (&net.Dialer{}).DialContext(attempt, "tcp", endpoint)
	if err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	keep := false
	defer func() {
		if !keep {
			stop()
			_ = conn.Close()
		}
	}()
	deadline, _ := attempt.Deadline()
	if err := conn.SetDeadline(deadline); err != nil {
		return err
	}
	// StreamTransport preserves the per-attempt conn deadlines. TSocket
	// rewrites them on every Read/Write (including clearing a zero timeout).
	var transport thrift.TTransport = thrift.NewStreamTransportRW(conn)
	if c.profile.KerberosPrincipal != "" {
		if err := negotiateHiveKerberos(attempt, conn, endpoint, c.profile); err != nil {
			return err
		}
		// SASL QOP auth authenticates, but does not wrap application payloads.
		transport = thrift.NewTFramedTransportConf(transport, nil)
	}
	protocol := thrift.NewTBinaryProtocolConf(transport, nil)
	c.conn, c.stop = conn, stop
	c.client = hive_metastore.NewThriftHiveMetastoreClient(thrift.NewTStandardClient(protocol, protocol))
	keep = true
	return nil
}

// rpc retries read-only operations only for an unavailable transport. An HMS
// response such as NoSuchObject or access denied is authoritative, not a signal
// to consult a potentially stale replica.
func (c *hiveCatalog) rpc(ctx context.Context, call func(context.Context, *hive_metastore.ThriftHiveMetastoreClient) error) error {
	var lastErr error
	for range c.endpoints {
		if err := ctx.Err(); err != nil {
			return err
		}
		attempt, cancel := context.WithTimeout(ctx, 3*time.Second)
		if c.client == nil {
			if err := c.connect(ctx, attempt, c.endpoints[c.active]); err != nil {
				cancel()
				lastErr = err
				c.active = (c.active + 1) % len(c.endpoints)
				continue
			}
		}
		deadline, _ := attempt.Deadline()
		conn := c.conn
		stopped := make(chan struct{})
		stop := context.AfterFunc(attempt, func() {
			defer close(stopped)
			_ = conn.SetDeadline(time.Now())
		})
		lastErr = c.conn.SetDeadline(deadline)
		if lastErr == nil {
			lastErr = call(attempt, c.client)
		}
		if !stop() {
			// Do not let a callback from this attempt set the next RPC's deadline.
			<-stopped
		}
		cancel()
		if lastErr == nil {
			return nil
		}
		var transportErr thrift.TTransportException
		var networkErr net.Error
		if !errors.As(lastErr, &transportErr) && !errors.As(lastErr, &networkErr) &&
			!errors.Is(lastErr, context.DeadlineExceeded) {
			return lastErr
		}
		c.close()
		c.active = (c.active + 1) % len(c.endpoints)
	}
	return lastErr
}

func (c *hiveCatalog) ListNamespaces(ctx context.Context, _ table.Identifier) ([]table.Identifier, error) {
	var databases []string
	err := c.rpc(ctx, func(ctx context.Context, client *hive_metastore.ThriftHiveMetastoreClient) (err error) {
		databases, err = client.GetAllDatabases(ctx)
		return err
	})
	if err != nil {
		return nil, err
	}
	namespaces := make([]table.Identifier, 0, len(databases))
	for _, database := range databases {
		namespaces = append(namespaces, table.Identifier{database})
	}
	return namespaces, nil
}

func (c *hiveCatalog) ListTables(ctx context.Context, namespace table.Identifier) iter.Seq2[table.Identifier, error] {
	return func(yield func(table.Identifier, error) bool) {
		if len(namespace) != 1 {
			yield(nil, errors.New("Iceberg Hive Metastore requires one database name"))
			return
		}
		database := namespace[0]
		var names []string
		err := c.rpc(ctx, func(ctx context.Context, client *hive_metastore.ThriftHiveMetastoreClient) (err error) {
			names, err = client.GetAllTables(ctx, database)
			return err
		})
		if err != nil {
			yield(nil, err)
			return
		}
		for batch := range slices.Chunk(names, 100) {
			var result *hive_metastore.GetTablesResult_
			err := c.rpc(ctx, func(ctx context.Context, client *hive_metastore.ThriftHiveMetastoreClient) (err error) {
				result, err = client.GetTableObjectsByNameReq(ctx, &hive_metastore.GetTablesRequest{
					DbName: database, TblNames: batch,
				})
				return err
			})
			if err != nil {
				yield(nil, err)
				return
			}
			for _, tbl := range result.GetTables() {
				if !isHiveIcebergTable(tbl) {
					continue
				}
				if !yield(table.Identifier{strings.ToLower(tbl.DbName), tbl.TableName}, nil) {
					return
				}
			}
		}
	}
}

func (c *hiveCatalog) LoadTable(ctx context.Context, ident table.Identifier) (*table.Table, error) {
	if len(ident) != 2 {
		return nil, catalog.ErrNoSuchTable
	}
	var result *hive_metastore.GetTableResult_
	err := c.rpc(ctx, func(ctx context.Context, client *hive_metastore.ThriftHiveMetastoreClient) (err error) {
		result, err = client.GetTableReq(ctx, &hive_metastore.GetTableRequest{
			DbName: ident[0], TblName: ident[1],
		})
		return err
	})
	var missing *hive_metastore.NoSuchObjectException
	if errors.As(err, &missing) {
		return nil, catalog.ErrNoSuchTable
	}
	if err != nil {
		return nil, err
	}
	entry := result.GetTable()
	if !isHiveIcebergTable(entry) || !strings.EqualFold(entry.DbName, ident[0]) ||
		!strings.EqualFold(entry.TableName, ident[1]) {
		return nil, catalog.ErrNoSuchTable
	}
	location := entry.Parameters["metadata_location"]
	root, err := c.cfg.DataRootURL()
	if err != nil {
		return nil, err
	}
	if _, err := locationInDataRoot(root, location); err != nil {
		return nil, errIcebergPath
	}
	fsys, closer, err := openDataRoot(ctx, c.cfg)
	if err != nil {
		return nil, err
	}
	defer closer.Close()
	// Only the metadata leaves this operation. Scans open their own rooted file I/O.
	return table.NewFromLocation(ctx, ident, location, func(context.Context) (icebergio.IO, error) {
		return fsys, nil
	}, nil)
}

func isHiveIcebergTable(tbl *hive_metastore.Table) bool {
	return tbl != nil && strings.EqualFold(tbl.Parameters["table_type"], "ICEBERG")
}
