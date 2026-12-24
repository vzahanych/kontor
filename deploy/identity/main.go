// Command identity tests the runtime package identity in an environment. It
// runs in a pod as a process of the service incoming-payments, with the
// build settings of a service and with no credential but the service account
// token of the pod.
//
//go:debug tlskex=pq
//go:debug tlsauth=no256ecc
package main

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"kontor/runtime/identity"
	"report"
)

const (
	service   = "incoming-payments"
	pooler    = "incoming-payments-pgbouncer.kontor-platform.svc"
	broker    = "kontor-kafka-bootstrap.kontor-platform.svc"
	collector = "otel-collector.kontor-platform.svc"
	timeout   = 30 * time.Second
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	id, err := identity.Start(ctx, identity.Config{Service: service})
	report.Expect("the process obtains a certificate from Vault with its service account token alone", err)
	if err != nil {
		os.Exit(1)
	}
	report.Expect("the binary has the build settings of a service", buildSettings(id.State().Build))
	report.Expect("PgBouncer accepts the certificate with the required group", poolerLogin(id))
	report.Expect("Kafka accepts the certificate with the required group", brokerRequest(id))
	report.Expect("the collector accepts the certificate with the group of its exception", collectorRequest(ctx, id))

	listener, err := tls.Listen("tcp", "127.0.0.1:0", id.Server())
	if err != nil {
		fmt.Println(err)
		os.Exit(1)
	}
	go serve(listener)
	address := listener.Addr().String()
	report.Expect("a listener and a client of the package identify each other by name", call(address, id.Client(service)))
	anonymous := id.Client(service)
	anonymous.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
		return new(tls.Certificate), nil
	}
	var answered error
	if call(address, anonymous) == nil {
		answered = errors.New("the listener answered the client")
	}
	report.Expect("the listener refuses a client without a certificate", answered)

	printState(id.State())
	if report.Failed() {
		os.Exit(1)
	}
}

func buildSettings(build identity.Build) error {
	if build.TLSKex != "pq" || build.TLSAuth != "no256ecc" || build.FIPS140 == "" {
		return fmt.Errorf("built with tlskex=%q, tlsauth=%q and GOFIPS140=%q", build.TLSKex, build.TLSAuth, build.FIPS140)
	}
	return nil
}

func dial(id *identity.Identity, server, port string) (*tls.Conn, error) {
	conn, err := net.DialTimeout("tcp", net.JoinHostPort(server, port), timeout)
	if err != nil {
		return nil, err
	}
	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		return nil, err
	}
	return tls.Client(conn, id.Client(server)), nil
}

func requiredGroup(conn *tls.Conn) error {
	if group := conn.ConnectionState().CurveID; group != tls.SecP384r1MLKEM1024 {
		return fmt.Errorf("negotiated the group %s", group)
	}
	return nil
}

// poolerLogin starts a session of the PostgreSQL protocol. PgBouncer answers
// the startup message with AuthenticationOk when it accepts the certificate
// and maps its name to the role.
func poolerLogin(id *identity.Identity) error {
	conn, err := dial(id, pooler, "5432")
	if err != nil {
		return err
	}
	defer conn.Close()

	// The SSLRequest and its answer precede the handshake, so they pass
	// over the connection below the TLS layer.
	request := binary.BigEndian.AppendUint32(nil, 8)
	request = binary.BigEndian.AppendUint32(request, 80877103)
	if _, err := conn.NetConn().Write(request); err != nil {
		return err
	}
	var accepted [1]byte
	if _, err := io.ReadFull(conn.NetConn(), accepted[:]); err != nil {
		return err
	}
	if accepted[0] != 'S' {
		return fmt.Errorf("PgBouncer answered %q to the SSLRequest", accepted[0])
	}
	if err := conn.Handshake(); err != nil {
		return err
	}
	if err := requiredGroup(conn); err != nil {
		return err
	}

	startup := binary.BigEndian.AppendUint32(nil, 3<<16)
	for _, field := range []string{"user", "incoming_payments_app", "database", "incoming_payments"} {
		startup = append(append(startup, field...), 0)
	}
	startup = append(startup, 0)
	message := binary.BigEndian.AppendUint32(nil, uint32(len(startup)+4))
	if _, err := conn.Write(append(message, startup...)); err != nil {
		return err
	}
	var header [5]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		return err
	}
	body := make([]byte, binary.BigEndian.Uint32(header[1:])-4)
	if _, err := io.ReadFull(conn, body); err != nil {
		return err
	}
	if header[0] != 'R' || len(body) != 4 || binary.BigEndian.Uint32(body) != 0 {
		return fmt.Errorf("PgBouncer answered the startup message with %q %q", header[0], body)
	}
	return nil
}

// brokerRequest sends an ApiVersions request of the Kafka protocol, which
// the broker answers only on a connection whose certificate it accepted.
func brokerRequest(id *identity.Identity) error {
	conn, err := dial(id, broker, "9093")
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := conn.Handshake(); err != nil {
		return err
	}
	if err := requiredGroup(conn); err != nil {
		return err
	}

	const apiVersions, correlation = 18, 1
	request := binary.BigEndian.AppendUint32(nil, 10)
	request = binary.BigEndian.AppendUint16(request, apiVersions)
	request = binary.BigEndian.AppendUint16(request, 0)
	request = binary.BigEndian.AppendUint32(request, correlation)
	request = binary.BigEndian.AppendUint16(request, 0xffff)
	if _, err := conn.Write(request); err != nil {
		return err
	}
	// The answer starts with its size, the correlation number and an
	// error code.
	var answer [10]byte
	if _, err := io.ReadFull(conn, answer[:]); err != nil {
		return err
	}
	if binary.BigEndian.Uint32(answer[4:]) != correlation || binary.BigEndian.Uint16(answer[8:]) != 0 {
		return fmt.Errorf("Kafka answered the request with % x", answer)
	}
	return nil
}

// collectorRequest sends an empty trace export.
func collectorRequest(ctx context.Context, id *identity.Identity) error {
	client := &http.Client{
		Transport: &http.Transport{TLSClientConfig: id.Client(collector)},
		Timeout:   timeout,
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+collector+":4318/v1/traces", strings.NewReader("{}"))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("the collector answered %s", response.Status)
	}
	if group := response.TLS.CurveID; group != tls.X25519MLKEM768 {
		return fmt.Errorf("negotiated the group %s", group)
	}
	return nil
}

// serve answers each connection with the name of its client.
func serve(listener net.Listener) {
	for {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		go func() {
			defer conn.Close()
			server := conn.(*tls.Conn)
			if server.Handshake() != nil {
				return
			}
			if name, err := identity.Peer(server.ConnectionState()); err == nil {
				io.WriteString(server, name)
			}
		}()
	}
}

// call connects to the listener of serve and compares the names that the
// two sides learned.
func call(address string, config *tls.Config) error {
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: timeout}, "tcp", address, config)
	if err != nil {
		return err
	}
	defer conn.Close()
	seen, err := io.ReadAll(conn)
	if err != nil {
		return err
	}
	server, err := identity.Peer(conn.ConnectionState())
	if err != nil {
		return err
	}
	if server != service || string(seen) != service {
		return fmt.Errorf("the client sees %q and the listener sees %q", server, seen)
	}
	return nil
}

func printState(state identity.State) {
	fmt.Printf("\ncertificate %s, valid until %s\n\n", state.Serial, state.NotAfter.Format(time.RFC3339))
	table := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(table, "peer\tgroup\tcipher suite\tsignature\thandshakes")
	handshakes := slices.SortedFunc(maps.Keys(state.Handshakes), func(a, b identity.Handshake) int {
		return strings.Compare(a.Peer, b.Peer)
	})
	for _, h := range handshakes {
		fmt.Fprintf(table, "%s\t%s\t%s\t%s\t%d\n", h.Peer, h.Group, tls.CipherSuiteName(h.CipherSuite), h.Signature, state.Handshakes[h])
	}
	table.Flush()
}
