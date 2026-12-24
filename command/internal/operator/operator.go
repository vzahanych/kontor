// Package operator implements the subcommands that act for a person: login
// obtains a token, and events sends requests to the operator interface of a
// service with it.
package operator

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
)

// requestLimit exceeds the time that a service takes for a request at most.
const requestLimit = 15 * time.Second

// ErrUsage is returned after the usage of a subcommand was printed.
var ErrUsage = errors.New("the arguments are wrong")

// Command holds what the subcommands take from the process.
type Command struct {
	// Root is the folder of the project.
	Root string
	// Cache is the folder for the logins.
	Cache string
	In    io.Reader
	Out   io.Writer
	Err   io.Writer
	// Browse opens an address in the browser.
	Browse func(address string) error
}

// Browse opens an address in the browser of the person.
func Browse(address string) error {
	command := exec.Command("xdg-open", address)
	switch runtime.GOOS {
	case "darwin":
		command = exec.Command("open", address)
	case "windows":
		command = exec.Command("rundll32", "url.dll,FileProtocolHandler", address)
	}
	if err := command.Start(); err != nil {
		return err
	}
	go command.Wait()
	return nil
}

func (c *Command) flags(name, usage string) *flag.FlagSet {
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.SetOutput(c.Err)
	flags.Usage = func() {
		fmt.Fprint(c.Err, usage)
		flags.PrintDefaults()
	}
	return flags
}

// tlsConfig trusts the certificate of the environment alone.
func tlsConfig(roots *x509.CertPool) *tls.Config {
	return &tls.Config{
		RootCAs:          roots,
		MinVersion:       tls.VersionTLS13,
		CurvePreferences: []tls.CurveID{tls.SecP384r1MLKEM1024},
	}
}

func newClient(transport *http.Transport) *http.Client {
	return &http.Client{
		Transport:     transport,
		Timeout:       requestLimit,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

func readAll(body io.Reader, largest int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(body, largest+1))
	if err == nil && int64(len(data)) > largest {
		err = errors.New("the answer is too large")
	}
	return data, err
}

func parseAddress(address string) (*url.URL, error) {
	u, err := url.Parse(address)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("%q is no https address without a query and a fragment", address)
	}
	return u, nil
}

// printable returns a text for a terminal. A text with a character that a
// terminal could execute is quoted, and so is one that does not stand out as
// one word.
func printable(text string) string {
	if quoted := strconv.Quote(text); len(quoted) != len(text)+2 || text == "" || strings.Contains(text, " ") {
		return quoted
	}
	return text
}

// escape replaces each character that a terminal could execute by the escape
// that JSON has for it, so a JSON value keeps its meaning.
func escape(text string) string {
	var b strings.Builder
	for _, r := range text {
		if r == '\n' || strconv.IsPrint(r) {
			b.WriteRune(r)
			continue
		}
		for _, unit := range utf16.AppendRune(nil, r) {
			fmt.Fprintf(&b, `\u%04x`, unit)
		}
	}
	return b.String()
}
