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
	"net/url"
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
	cfg    config.IcebergCatalog
	client *hive_metastore.ThriftHiveMetastoreClient
}

func openHiveCatalog(ctx context.Context, cfg config.IcebergCatalog) (context.Context, *Catalog, func(), error) {
	if err := cfg.ValidateManagedCatalog(); err != nil {
		return ctx, nil, nil, err
	}
	endpoint, err := url.Parse(cfg.URI)
	if err != nil {
		return ctx, nil, nil, err
	}
	port := endpoint.Port()
	if port == "" {
		port = "9083"
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	dialer := net.Dialer{}
	conn, err := dialer.DialContext(ctx, "tcp", net.JoinHostPort(endpoint.Hostname(), port))
	if err != nil {
		safeErr := catalogError(ctx, cfg, "connect")
		cancel()
		return ctx, nil, nil, safeErr
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	socket := thrift.NewTSocketFromConnConf(conn, nil)
	protocol := thrift.NewTBinaryProtocolConf(socket, nil)
	client := hive_metastore.NewThriftHiveMetastoreClient(thrift.NewTStandardClient(protocol, protocol))
	return ctx, &Catalog{cfg: cfg, reader: &hiveCatalog{cfg: cfg, client: client}}, func() {
		stop()
		_ = conn.Close()
		cancel()
	}, nil
}

func (c *hiveCatalog) ListNamespaces(ctx context.Context, _ table.Identifier) ([]table.Identifier, error) {
	databases, err := c.client.GetAllDatabases(ctx)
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
		names, err := c.client.GetAllTables(ctx, database)
		if err != nil {
			yield(nil, err)
			return
		}
		for batch := range slices.Chunk(names, 100) {
			result, err := c.client.GetTableObjectsByNameReq(ctx, &hive_metastore.GetTablesRequest{
				DbName: database, TblNames: batch,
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
	result, err := c.client.GetTableReq(ctx, &hive_metastore.GetTableRequest{
		DbName: ident[0], TblName: ident[1],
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
