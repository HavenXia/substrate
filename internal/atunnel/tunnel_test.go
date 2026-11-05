//go:build linux

// Copyright 2026 Google LLC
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

package atunnel

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"flag"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/spf13/pflag"
	"go.ate.dev/substrate/internal/atunnel/egress"
	"go.ate.dev/substrate/internal/egresspolicy"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"go.ate.dev/substrate/internal/resources"
	"go.ate.dev/substrate/internal/substratex509"
)

func TestRegisterFlags(t *testing.T) {
	args := []string{
		"--atunnel-listen-address=:1",
		"--atunnel-connect-listen-address=:2",
		"--atunnel-credential-bundle=cred",
		"--atunnel-trust-bundle=trust",
		"--atunnel-client-identity=client",
		"--atunnel-broker-identity=broker",
		"--atunnel-egress-listen-address=0.0.0.0:3",
		"--atunnel-egress-trust-bundle=egress-trust",
		"--dns-egress-policy=enforce-in-atunnel",
	}
	want := Config{
		ListenAddress:        ":1",
		ConnectListenAddress: ":2",
		CredentialBundle:     "cred",
		TrustBundle:          "trust",
		ClientIdentity:       "client",
		BrokerIdentity:       "broker",
		EgressListenAddress:  "0.0.0.0:3",
		EgressTrustBundle:    "egress-trust",
		DNSEgressPolicy:      egresspolicy.DNSEgressPolicyEnforceInAtunnel,
	}

	std := flag.NewFlagSet("std", flag.ContinueOnError)
	stdCfg := RegisterFlags(std)
	pf := pflag.NewFlagSet("pflag", pflag.ContinueOnError)
	pfCfg := RegisterFlags(pf)

	for name, tc := range map[string]struct {
		cfg   *Config
		parse func([]string) error
	}{
		"flag":  {stdCfg, std.Parse},
		"pflag": {pfCfg, pf.Parse},
	} {
		t.Run(name, func(t *testing.T) {
			if tc.cfg.ListenAddress != ":443" || tc.cfg.ConnectListenAddress != ":8443" || tc.cfg.EgressListenAddress != "0.0.0.0:15001" {
				t.Errorf("unexpected listen defaults: %+v", *tc.cfg)
			}
			if tc.cfg.CredentialBundle == "" || tc.cfg.TrustBundle == "" || tc.cfg.ClientIdentity == "" || tc.cfg.BrokerIdentity == "" || tc.cfg.EgressTrustBundle == "" {
				t.Errorf("unset default: %+v", *tc.cfg)
			}
			if tc.cfg.DNSEgressPolicy != "" {
				t.Errorf("DNSEgressPolicy default = %q, want empty", tc.cfg.DNSEgressPolicy)
			}
			if err := tc.parse(args); err != nil {
				t.Fatal(err)
			}
			if *tc.cfg != want {
				t.Errorf("parsed config = %+v, want %+v", *tc.cfg, want)
			}
		})
	}
}

// testConfig returns a Config over fresh credentials and free loopback ports.
func testConfig(t *testing.T) Config {
	t.Helper()
	cfg, _ := testConfigAndCA(t)
	return cfg
}

// testCA is the self-signed worker certificate in a test Config, which is also
// the Config's trust bundle.
type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

// testConfigAndCA is testConfig, also returning the certificate that both
// authenticates the worker and is the trust bundle.
func testConfigAndCA(t *testing.T) (Config, testCA) {
	t.Helper()
	dir := t.TempDir()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test"},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	// Worker certificates name the worker's Pod, which atelet connections need.
	if err := substratex509.AddPodIdentityToCertificate(&substratex509.PodIdentity{
		Namespace: "workers", ServiceAccountName: "default", ServiceAccountUID: "sa-uid",
		PodName: "worker", PodUID: "pod-uid", NodeName: testNodeName, NodeUID: testNodeUID,
	}, template); err != nil {
		t.Fatal(err)
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	bundle := filepath.Join(dir, "bundle.pem")
	trust := filepath.Join(dir, "trust.pem")
	if err := os.WriteFile(bundle, append(certPEM, keyPEM...), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(trust, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}

	resolvConf := filepath.Join(dir, "resolv.conf")
	if err := os.WriteFile(resolvConf, []byte("nameserver 127.0.0.1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	old := resolvConfPath
	resolvConfPath = resolvConf
	t.Cleanup(func() { resolvConfPath = old })

	return Config{
		ListenAddress:        freeAddress(t),
		ConnectListenAddress: freeAddress(t),
		CredentialBundle:     bundle,
		TrustBundle:          trust,
		ClientIdentity:       "spiffe://cluster.local/ns/ate-system/sa/atenet-router",
		BrokerIdentity:       "spiffe://cluster.local/ns/ate-system/sa/atelet",
		EgressListenAddress:  "0.0.0.0:15001",
		EgressTrustBundle:    trust,
		DNSEgressPolicy:      egresspolicy.DNSEgressPolicyEnforceInAtunnel,
	}, testCA{cert: cert, key: key}
}

// The node the test worker runs on.
const (
	testNodeName = "node"
	testNodeUID  = "node-uid"
)

// freeAddress returns a loopback address nothing is listening on.
func freeAddress(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	return lis.Addr().String()
}

func startTunnel(t *testing.T, cfg Config) *Tunnel {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	tunnel, err := Start(ctx, cfg, "http://169.254.17.2:80")
	if err != nil {
		t.Fatal(err)
	}
	return tunnel
}

func TestStart(t *testing.T) {
	cfg := testConfig(t)
	tunnel := startTunnel(t, cfg)

	if tunnel.EgressPort != 15001 {
		t.Errorf("EgressPort = %d, want 15001", tunnel.EgressPort)
	}
	if tunnel.Ingress == nil || tunnel.Egress == nil || tunnel.DNSRelay == nil {
		t.Errorf("tunnel is missing a component: %+v", tunnel)
	}
	for _, address := range []string{cfg.ListenAddress, cfg.ConnectListenAddress} {
		conn, err := net.DialTimeout("tcp", address, 5*time.Second)
		if err != nil {
			t.Fatalf("nothing is serving %s: %v", address, err)
		}
		conn.Close()
	}
}

func TestStartErrors(t *testing.T) {
	inUse, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer inUse.Close()

	for name, tc := range map[string]struct {
		edit    func(t *testing.T, cfg *Config)
		wantErr bool
	}{
		"missing dns egress policy": {
			edit:    func(_ *testing.T, cfg *Config) { cfg.DNSEgressPolicy = "" },
			wantErr: true,
		},
		"invalid dns egress policy": {
			edit:    func(_ *testing.T, cfg *Config) { cfg.DNSEgressPolicy = "invalid" },
			wantErr: true,
		},
		"no resolvers": {
			edit: func(t *testing.T, _ *Config) {
				empty := filepath.Join(t.TempDir(), "resolv.conf")
				if err := os.WriteFile(empty, nil, 0o600); err != nil {
					t.Fatal(err)
				}
				resolvConfPath = empty
			},
			wantErr: true,
		},
		"missing credentials": {
			edit:    func(t *testing.T, cfg *Config) { cfg.CredentialBundle = filepath.Join(t.TempDir(), "absent.pem") },
			wantErr: true,
		},
		"no atelet identity": {
			edit:    func(_ *testing.T, cfg *Config) { cfg.BrokerIdentity = "" },
			wantErr: true,
		},
		"ingress address in use": {
			edit:    func(_ *testing.T, cfg *Config) { cfg.ListenAddress = inUse.Addr().String() },
			wantErr: true,
		},
		"CONNECT address in use": {
			edit:    func(_ *testing.T, cfg *Config) { cfg.ConnectListenAddress = inUse.Addr().String() },
			wantErr: true,
		},
		"egress address without a port": {
			edit:    func(_ *testing.T, cfg *Config) { cfg.EgressListenAddress = "0.0.0.0" },
			wantErr: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := testConfig(t)
			tc.edit(t, &cfg)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			_, err := Start(ctx, cfg, "http://169.254.17.2:80")
			if (err != nil) != tc.wantErr {
				t.Fatalf("Start error = %v, wantErr = %v", err, tc.wantErr)
			}
		})
	}

	t.Run("bad upstream", func(t *testing.T) {
		_, err := Start(context.Background(), testConfig(t), "http://[::1")
		if err == nil {
			t.Fatalf("Start error = %v, want an error", err)
		}
	})
}

func TestPrepareEgress(t *testing.T) {
	tunnel := &Tunnel{}
	actor := resources.ActorAttribution{Ref: resources.ActorRef{Atespace: "space", Name: "actor"}, UID: "uid"}

	got, err := tunnel.PrepareEgress(context.Background(), actor, nil)
	if err != nil || got != nil {
		t.Errorf("PrepareEgress(nil gateway) = %v, %v; want nil, nil", got, err)
	}
	for name, address := range map[string]string{
		"empty address":   "",
		"missing a port":  "gateway.example",
		"unbalanced port": "[::1",
	} {
		t.Run(name, func(t *testing.T) {
			got, err := tunnel.PrepareEgress(context.Background(), actor, &ateworkerpb.EgressGateway{Address: address})
			if err == nil || got != nil {
				t.Errorf("PrepareEgress(%q) = %v, %v; want an error", address, got, err)
			}
		})
	}
}

func TestActivateAndDeactivate(t *testing.T) {
	tunnel := startTunnel(t, testConfig(t))
	ctx := context.Background()
	actor := resources.ActorAttribution{Ref: resources.ActorRef{Atespace: "space", Name: "actor"}, UID: "uid"}
	dial := func(context.Context, string, string) (net.Conn, error) { return nil, net.ErrClosed }

	if err := tunnel.ActivateEgress(actor, nil); err != nil {
		t.Fatalf("ActivateEgress without a gateway: %v", err)
	}
	if err := tunnel.ActivateIngress(actor, dial); err != nil {
		t.Fatalf("ActivateIngress: %v", err)
	}
	if err := tunnel.Deactivate(ctx, actor); err != nil {
		t.Fatalf("Deactivate: %v", err)
	}
	// Deactivating an actor that is not active is not an error.
	if err := tunnel.Deactivate(ctx, actor); err != nil {
		t.Fatalf("second Deactivate: %v", err)
	}

	err := tunnel.ActivateIngress(resources.ActorAttribution{UID: "uid"}, dial)
	if err == nil || !strings.Contains(err.Error(), "while activating actor ingress") {
		t.Fatalf("ActivateIngress with no actor reference = %v, want an ingress error", err)
	}
}

// In hold mode the actor's connections go to the holder on the gateway host,
// with the gateway's server name and trust bundle and the actor certificate.
func TestPrepareEgressHoldUsesHolder(t *testing.T) {
	cfg, ca := testConfigAndCA(t)
	tunnel := startTunnel(t, cfg)
	serveAtelet(t, ca, cfg.BrokerIdentity)
	ctx := context.Background()
	gateway := &ateworkerpb.EgressGateway{Address: "localhost:443"}

	plain, err := tunnel.PrepareEgress(ctx, testActor, gateway)
	if err != nil {
		t.Fatal(err)
	}
	if err := tunnel.ActivateEgress(testActor, plain); err != nil {
		t.Fatal(err)
	}
	if _, err := tunnel.Egress.Freeze(ctx, testActor.UID); err == nil {
		t.Error("Freeze of egress prepared without hold succeeded")
	}
	if err := tunnel.Deactivate(ctx, testActor); err != nil {
		t.Fatal(err)
	}

	type holderRequest struct {
		serverName string
		peerURIs   []*url.URL
		req        *http.Request
	}
	requests := make(chan holderRequest, 1)
	serveTestHolder(t, ca, "127.0.0.1:15443", func(conn *tls.Conn) {
		req, err := http.ReadRequest(bufio.NewReader(conn))
		if err != nil {
			t.Errorf("reading holder request: %v", err)
			return
		}
		state := conn.ConnectionState()
		requests <- holderRequest{serverName: state.ServerName, peerURIs: state.PeerCertificates[0].URIs, req: req}
		_, _ = io.WriteString(conn, "HTTP/1.1 404 Not Found\r\n\r\n")
	})

	if _, err := tunnel.PrepareEgressHold(ctx, testActor, gateway, HoldOptions{Hold: true, Wake: "on-ping"}); err == nil {
		t.Fatal("PrepareEgressHold with an unknown wake mode succeeded")
	}
	held, err := tunnel.PrepareEgressHold(ctx, testActor, gateway, HoldOptions{Hold: true, Wake: egress.HolderWakeResponseEnd})
	if err != nil {
		t.Fatal(err)
	}
	if err := tunnel.ActivateEgress(testActor, held); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tunnel.Deactivate(ctx, testActor) })
	if frozen, err := tunnel.Egress.Freeze(ctx, testActor.UID); err != nil || len(frozen) != 0 {
		t.Fatalf("Freeze in hold mode = %v, %v; want no conns", frozen, err)
	}
	if err := tunnel.Deactivate(ctx, testActor); err != nil {
		t.Fatal(err)
	}
	if err := tunnel.ActivateEgress(testActor, held); err != nil {
		t.Fatal(err)
	}

	// Adopt reaches the holder, which does not know the conn.
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	actorSide, err := net.Dial("tcp", lis.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer actorSide.Close()
	atunnelSide, err := lis.Accept()
	if err != nil {
		t.Fatal(err)
	}
	err = tunnel.Egress.Adopt(testActor.UID, []egress.AdoptedConn{{
		ID: "00112233445566778899aabbccddeeff", Destination: "192.0.2.10:80",
		Conn: atunnelSide.(*net.TCPConn), UpSent: 5, DownWritten: 7,
	}})
	if err == nil {
		t.Fatal("Adopt of a conn unknown to the holder succeeded")
	}
	// The actor sees a reset, not an EOF.
	_ = actorSide.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := actorSide.Read(make([]byte, 1)); !errors.Is(err, syscall.ECONNRESET) {
		t.Errorf("actor read after a failed Adopt = %v, want a reset", err)
	}
	var got holderRequest
	select {
	case got = <-requests:
	case <-time.After(5 * time.Second):
		t.Fatal("the holder got no request")
	}
	if got.serverName != "localhost" {
		t.Errorf("holder server name = %q, want localhost", got.serverName)
	}
	if len(got.peerURIs) != 1 || got.peerURIs[0].String() != "spiffe://substrate-actor.local/worker-for-actor/space/actor" {
		t.Errorf("holder client identity = %v, want the actor certificate", got.peerURIs)
	}
	if got.req.Method != http.MethodConnect || got.req.Host != "192.0.2.10:80" ||
		got.req.Header.Get("Ate-Holder-Op") != "attach" ||
		got.req.Header.Get("Ate-Conn-Id") != "00112233445566778899aabbccddeeff" ||
		got.req.Header.Get("Ate-Down-Offset") != "7" || got.req.Header.Get("Ate-Up-Offset") != "5" {
		t.Errorf("holder request = %s %s %v", got.req.Method, got.req.Host, got.req.Header)
	}
}

// serveTestHolder serves mTLS on address with a localhost certificate from ca
// and passes each connection to handle.
func serveTestHolder(t *testing.T, ca testCA, address string, handle func(*tls.Conn)) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(3),
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
		DNSNames:     []string{"localhost"},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	clientCAs := x509.NewCertPool()
	clientCAs.AddCert(ca.cert)
	lis, err := tls.Listen("tcp", address, &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    clientCAs,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lis.Close() })
	go func() {
		for {
			conn, err := lis.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				handle(conn.(*tls.Conn))
			}()
		}
	}()
}
