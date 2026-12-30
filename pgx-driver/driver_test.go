/*
  Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

  Licensed under the Apache License, Version 2.0 (the "License").
  You may not use this file except in compliance with the License.
  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
*/

package pgx_driver

import (
	"crypto/tls"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"testing"
	"time"
)

func TestHostAddrPgxDriverDialsIPWithHostnameSNI(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()

	_, port, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		t.Fatalf("split host port: %v", err)
	}

	const wantSNI = "green.cluster-abc.us-east-1.rds.invalid"
	gotSNI := make(chan string, 1)

	go func() {
		conn, acceptErr := ln.Accept()
		if acceptErr != nil {
			gotSNI <- ""
			return
		}
		defer func() { _ = conn.Close() }()

		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		// Read PostgreSQL SSLRequest (8 bytes) and reply 'S' to proceed with TLS.
		var sslReq [8]byte
		if _, readErr := io.ReadFull(conn, sslReq[:]); readErr != nil {
			gotSNI <- ""
			return
		}
		if binary.BigEndian.Uint32(sslReq[4:8]) != 80877103 {
			gotSNI <- ""
			return
		}
		if _, writeErr := conn.Write([]byte{'S'}); writeErr != nil {
			gotSNI <- ""
			return
		}

		// Capture SNI from ClientHello without needing a trusted CA cert.
		var sni string
		tlsConn := tls.Server(conn, &tls.Config{
			GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
				sni = hello.ServerName
				return nil, fmt.Errorf("captured sni")
			},
		})
		_ = tlsConn.Handshake()
		gotSNI <- sni
	}()

	d := &hostAddrPgxDriver{}
	dsn := fmt.Sprintf("user=postgres host=%s hostaddr=127.0.0.1 port=%s dbname=app sslmode=verify-full connect_timeout=5", wantSNI, port)
	conn, openErr := d.Open(dsn)
	if conn != nil {
		_ = conn.Close()
	}
	if openErr == nil {
		t.Fatal("expected handshake to fail after server aborted ClientHello")
	}

	select {
	case sni := <-gotSNI:
		if sni != wantSNI {
			t.Fatalf("got TLS SNI %q, want %q", sni, wantSNI)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for TLS ClientHello on loopback IP")
	}
}
