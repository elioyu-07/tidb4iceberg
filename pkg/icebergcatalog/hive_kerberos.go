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
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"strings"
	"sync"

	"github.com/jcmturner/gokrb5/v8/client"
	krbconf "github.com/jcmturner/gokrb5/v8/config"
	"github.com/jcmturner/gokrb5/v8/credentials"
	"github.com/jcmturner/gokrb5/v8/crypto"
	"github.com/jcmturner/gokrb5/v8/gssapi"
	"github.com/jcmturner/gokrb5/v8/iana/flags"
	"github.com/jcmturner/gokrb5/v8/iana/keyusage"
	"github.com/jcmturner/gokrb5/v8/keytab"
	"github.com/jcmturner/gokrb5/v8/messages"
	"github.com/jcmturner/gokrb5/v8/spnego"
	"github.com/jcmturner/gokrb5/v8/types"
	"github.com/pingcap/tidb/pkg/config"
	"golang.org/x/sync/singleflight"
)

const (
	hmsSASLStart    byte = 1
	hmsSASLOK       byte = 2
	hmsSASLComplete byte = 5
	hmsSASLAuth     byte = 1
	maxHMSSASLFrame      = 1 << 20
)

var (
	errHMSKerberos  = errors.New("Iceberg Hive Metastore Kerberos authentication failed")
	kerberosClients sync.Map
	// Gokrb5 bounds socket reads but does not expose cancellable KDC calls.
	// A cancelled query returns without waiting; bound detached exchanges.
	kerberosWorkers = make(chan struct{}, 8)
)

type hiveKerberosClient struct {
	mu     sync.Mutex
	group  singleflight.Group
	client *client.Client
	config [sha256.Size]byte
	keytab [sha256.Size]byte
}

type hiveTicket struct {
	ticket messages.Ticket
	key    types.EncryptionKey
	creds  *credentials.Credentials
}

type hiveAPRequest struct {
	token []byte
	auth  types.Authenticator
	key   types.EncryptionKey
}

func newHiveAPRequest(ctx context.Context, profile config.IcebergCatalogAuthProfile, spn string) (hiveAPRequest, error) {
	conf, err := readKerberosFile(profile.KerberosConfig)
	if err != nil {
		return hiveAPRequest{}, errHMSKerberos
	}
	keys, err := readKerberosFile(profile.KerberosKeytab)
	if err != nil {
		return hiveAPRequest{}, errHMSKerberos
	}
	confID, keysID := sha256.Sum256(conf), sha256.Sum256(keys)
	c, ok := kerberosClients.Load(profile)
	if !ok {
		c, _ = kerberosClients.LoadOrStore(profile, &hiveKerberosClient{})
	}
	entry := c.(*hiveKerberosClient)
	r := entry.group.DoChan(spn+string(confID[:])+string(keysID[:]), func() (any, error) {
		select {
		case kerberosWorkers <- struct{}{}:
			defer func() { <-kerberosWorkers }()
		default:
			return nil, errHMSKerberos
		}
		entry.mu.Lock()
		defer entry.mu.Unlock()
		user, realm, _ := strings.Cut(profile.KerberosPrincipal, "@")
		if entry.client == nil || entry.config != confID || entry.keytab != keysID {
			cfg, err := krbconf.NewFromReader(bytes.NewReader(conf))
			if err != nil {
				return nil, errHMSKerberos
			}
			kt := keytab.New()
			if err := kt.Unmarshal(keys); err != nil {
				return nil, errHMSKerberos
			}
			if entry.client != nil {
				entry.client.Destroy()
			}
			entry.client = client.NewWithKeytab(user, realm, kt, cfg)
			entry.config, entry.keytab = confID, keysID
		}
		ticket, key, err := entry.client.GetServiceTicket(spn)
		if err != nil || ticket.Realm != realm || strings.Join(ticket.SName.NameString, "/") != spn || !hiveAESKey(key) {
			return nil, errHMSKerberos
		}
		return hiveTicket{ticket, key, entry.client.Credentials}, nil
	})
	select {
	case result := <-r:
		if result.Err != nil {
			return hiveAPRequest{}, result.Err
		}
		state := result.Val.(hiveTicket)
		// Never share an AP-REQ between connections: it carries a replay-checked
		// authenticator and sequence number, even when the ticket was cached.
		// NewKRB5TokenAPREQ only uses the client's immutable principal identity.
		token, err := spnego.NewKRB5TokenAPREQ(&client.Client{Credentials: state.creds}, state.ticket, state.key,
			[]int{gssapi.ContextFlagMutual, gssapi.ContextFlagReplay, gssapi.ContextFlagSequence, gssapi.ContextFlagInteg},
			[]int{flags.APOptionMutualRequired})
		if err != nil || token.APReq.DecryptAuthenticator(state.key) != nil {
			return hiveAPRequest{}, errHMSKerberos
		}
		b, err := token.Marshal()
		return hiveAPRequest{token: b, auth: token.APReq.Authenticator, key: state.key}, err
	case <-ctx.Done():
		return hiveAPRequest{}, ctx.Err()
	}
}

func readKerberosFile(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() == 0 || info.Size() > maxHMSSASLFrame {
		return nil, errHMSKerberos
	}
	b, err := io.ReadAll(io.LimitReader(f, maxHMSSASLFrame+1))
	if err != nil || len(b) > maxHMSSASLFrame {
		return nil, errHMSKerberos
	}
	return b, nil
}

func negotiateHiveKerberos(ctx context.Context, conn net.Conn, endpoint string, profile config.IcebergCatalogAuthProfile) error {
	host, _, err := net.SplitHostPort(endpoint)
	if err != nil {
		return errHMSKerberos
	}
	service := profile.KerberosService
	if service == "" {
		service = "hive"
	}
	request, err := newHiveAPRequest(ctx, profile, service+"/"+host)
	if err != nil {
		return err
	}
	// Apache Thrift TSaslTransport negotiation: status byte + uint32 length.
	// Subsequent RPCs use normal Thrift framing (QOP auth).
	if writeHMSSASL(conn, hmsSASLStart, []byte("GSSAPI")) != nil ||
		writeHMSSASL(conn, hmsSASLOK, request.token) != nil {
		return errHMSKerberos
	}
	reply, err := readHMSSASL(conn, hmsSASLOK)
	if err != nil {
		return err
	}
	rep, err := verifyHiveAPReply(reply, request)
	if err != nil || writeHMSSASL(conn, hmsSASLOK, nil) != nil {
		return errHMSKerberos
	}
	challenge, err := readHMSSASL(conn, hmsSASLOK)
	if err != nil {
		return err
	}
	response, err := hiveSASLResponse(challenge, rep, request)
	if err != nil || writeHMSSASL(conn, hmsSASLComplete, response) != nil {
		return errHMSKerberos
	}
	body, err := readHMSSASL(conn, hmsSASLComplete)
	if err != nil || len(body) != 0 {
		return errHMSKerberos
	}
	return nil
}

func verifyHiveAPReply(b []byte, request hiveAPRequest) (messages.EncAPRepPart, error) {
	var ap messages.APRep
	var part messages.EncAPRepPart
	switch {
	case bytes.HasPrefix(b, []byte{2, 0}):
		if ap.Unmarshal(b[2:]) != nil {
			return part, errHMSKerberos
		}
	default:
		var token spnego.KRB5Token
		if token.Unmarshal(b) != nil || !token.IsAPRep() {
			return part, errHMSKerberos
		}
		ap = token.APRep
	}
	decoded, err := crypto.DecryptEncPart(ap.EncPart, request.key, keyusage.AP_REP_ENCPART)
	if err != nil || part.Unmarshal(decoded) != nil ||
		request.auth.CTime.Unix() != part.CTime.Unix() || request.auth.Cusec != part.Cusec {
		return part, errHMSKerberos
	}
	return part, nil
}

func hiveAESKey(key types.EncryptionKey) bool {
	// RFC 4121 Wrap uses the AES Kerberos enctypes; reject legacy RC4/DES.
	switch key.KeyType {
	case 17, 19:
		return len(key.KeyValue) == 16
	case 18, 20:
		return len(key.KeyValue) == 32
	default:
		return false
	}
}

func hiveSASLResponse(challenge []byte, rep messages.EncAPRepPart, request hiveAPRequest) ([]byte, error) {
	const flagAcceptorSubkey = 4
	key := request.key
	var flags byte
	if len(rep.Subkey.KeyValue) != 0 {
		key, flags = rep.Subkey, flagAcceptorSubkey
	}
	if len(challenge) <= gssapi.HdrLen || !hiveAESKey(key) || challenge[2] != flags|1 {
		return nil, errHMSKerberos
	}
	// The integrity checksum is over the unrotated payload, per RFC 4121.
	if body := challenge[gssapi.HdrLen:]; len(body) > 0 {
		rotation := int(binary.BigEndian.Uint16(challenge[6:8])) % len(body)
		if rotation != 0 {
			unrotated := append([]byte(nil), challenge[:gssapi.HdrLen]...)
			unrotated = append(unrotated, body[rotation:]...)
			challenge = append(unrotated, body[:rotation]...)
		}
	}
	var message gssapi.WrapToken
	enctype, err := crypto.GetEtype(key.KeyType)
	if err != nil || message.Unmarshal(challenge, true) != nil ||
		message.SndSeqNum != uint64(uint32(rep.SequenceNumber)) ||
		message.EC != uint16(enctype.GetHMACBitLength()/8) || len(message.Payload) != 4 {
		return nil, errHMSKerberos
	}
	if ok, err := message.Verify(key, keyusage.GSSAPI_ACCEPTOR_SEAL); !ok || err != nil || message.Payload[0]&hmsSASLAuth == 0 {
		return nil, errHMSKerberos
	}
	response := gssapi.WrapToken{
		Flags: flags, EC: message.EC, SndSeqNum: uint64(uint32(request.auth.SeqNumber)),
		Payload: []byte{hmsSASLAuth, 0, 0, 0},
	}
	if err := response.SetCheckSum(key, keyusage.GSSAPI_INITIATOR_SEAL); err != nil {
		return nil, errHMSKerberos
	}
	return response.Marshal()
}

func writeHMSSASL(w io.Writer, status byte, b []byte) error {
	if len(b) > maxHMSSASLFrame {
		return errHMSKerberos
	}
	var header [5]byte
	header[0] = status
	binary.BigEndian.PutUint32(header[1:], uint32(len(b)))
	_, err := io.Copy(w, io.MultiReader(bytes.NewReader(header[:]), bytes.NewReader(b)))
	return err
}

func readHMSSASL(r io.Reader, status byte) ([]byte, error) {
	var header [5]byte
	if _, err := io.ReadFull(r, header[:]); err != nil || header[0] != status {
		return nil, errHMSKerberos
	}
	length := binary.BigEndian.Uint32(header[1:])
	if length > maxHMSSASLFrame {
		return nil, errHMSKerberos
	}
	body := make([]byte, length)
	_, err := io.ReadFull(r, body)
	return body, err
}
