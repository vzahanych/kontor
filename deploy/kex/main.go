// Command kex reports which TLS 1.3 key exchange groups a server accepts.
package main

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"strings"
	"text/tabwriter"
	"time"
)

const (
	required = tls.SecP384r1MLKEM1024
	timeout  = 10 * time.Second
)

var groups = []tls.CurveID{
	required,
	tls.X25519MLKEM768,
	tls.SecP256r1MLKEM768,
	tls.CurveP384,
	tls.X25519,
	tls.CurveP256,
}

type target struct {
	name       string
	protocol   string
	address    string
	serverName string
}

func main() {
	caFile := flag.String("ca", "", "PEM file with the root CA of the servers")
	exceptionList := flag.String("exceptions", "", "comma-separated targets that are expected to refuse "+required.String())
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: kex -ca FILE [-exceptions NAMES] NAME,PROTOCOL,ADDRESS,SERVERNAME ...")
		fmt.Fprintln(os.Stderr, "PROTOCOL is tls, or postgres for a server that starts TLS after an SSLRequest.")
		flag.PrintDefaults()
	}
	flag.Parse()

	targets, err := parseTargets(flag.Args())
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	roots, err := loadRoots(*caFile)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	exceptions := strings.Split(*exceptionList, ",")

	table := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprint(table, "component")
	for _, group := range groups {
		fmt.Fprintf(table, "\t%s", group)
	}
	fmt.Fprintln(table)

	failed := false
	for _, t := range targets {
		fmt.Fprint(table, t.name)
		for _, group := range groups {
			accepted, err := negotiates(t, roots, group)
			switch {
			case err != nil:
				fmt.Fprintf(os.Stderr, "%s with %s: %v\n", t.name, group, err)
				fmt.Fprint(table, "\terror")
				failed = true
			case accepted:
				fmt.Fprint(table, "\tyes")
			default:
				fmt.Fprint(table, "\tno")
			}
			if group == required && err == nil && accepted == slices.Contains(exceptions, t.name) {
				fmt.Fprintf(os.Stderr, "%s: %s negotiated: %t, which the exceptions do not expect\n", t.name, group, accepted)
				failed = true
			}
		}
		fmt.Fprintln(table)
	}
	table.Flush()
	if failed {
		os.Exit(1)
	}
}

func parseTargets(args []string) ([]target, error) {
	if len(args) == 0 {
		return nil, errors.New("no target given")
	}
	var targets []target
	for _, arg := range args {
		fields := strings.Split(arg, ",")
		if len(fields) != 4 || (fields[1] != "tls" && fields[1] != "postgres") {
			return nil, fmt.Errorf("target %q is not NAME,PROTOCOL,ADDRESS,SERVERNAME", arg)
		}
		targets = append(targets, target{fields[0], fields[1], fields[2], fields[3]})
	}
	return targets, nil
}

func loadRoots(file string) (*x509.CertPool, error) {
	pem, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("%s holds no certificate", file)
	}
	return roots, nil
}

// negotiates reports whether the server completes a TLS 1.3 handshake in
// which the client offers only the given group. No client certificate is
// sent: a server that demands one rejects the connection after the key
// exchange, which the handshake of the client does not wait for.
func negotiates(t target, roots *x509.CertPool, group tls.CurveID) (bool, error) {
	conn, err := net.DialTimeout("tcp", t.address, timeout)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		return false, err
	}
	if t.protocol == "postgres" {
		if err := requestPostgresTLS(conn); err != nil {
			return false, err
		}
	}

	client := tls.Client(conn, &tls.Config{
		RootCAs:          roots,
		ServerName:       t.serverName,
		MinVersion:       tls.VersionTLS13,
		CurvePreferences: []tls.CurveID{group},
	})
	if err := client.Handshake(); err != nil {
		// An alert is the refusal of the offered group. OpenSSL sends
		// handshake_failure and the JDK unexpected_message.
		if remote, ok := errors.AsType[*net.OpError](err); ok && remote.Op == "remote error" {
			return false, nil
		}
		return false, err
	}
	state := client.ConnectionState()
	if state.Version != tls.VersionTLS13 || state.CurveID != group {
		return false, fmt.Errorf("negotiated version %#x with group %s", state.Version, state.CurveID)
	}
	return true, nil
}

// requestPostgresTLS sends the SSLRequest message of the PostgreSQL protocol.
// A server that supports TLS answers with the byte 'S' and then expects the
// handshake.
func requestPostgresTLS(conn net.Conn) error {
	request := binary.BigEndian.AppendUint32(nil, 8)
	request = binary.BigEndian.AppendUint32(request, 80877103)
	if _, err := conn.Write(request); err != nil {
		return err
	}
	var answer [1]byte
	if _, err := io.ReadFull(conn, answer[:]); err != nil {
		return err
	}
	if answer[0] != 'S' {
		return fmt.Errorf("server answered %q to the SSLRequest", answer[0])
	}
	return nil
}
