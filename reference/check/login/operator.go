package main

import (
	"bufio"
	"bytes"
	"cmp"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"sync"
	"syscall"
)

const (
	environment = "local"
	operated    = "incoming-payments"
	grounds     = "The publisher has confirmed that the message was a test."

	// The types of the first events of the two held keys, of the event behind
	// one of them and of the refused event.
	brokenEvent  = "gateway.v1.IncomingTransferReceived"
	behindEvent  = "gateway.v1.ReturnMessageSent"
	earlyEvent   = "screening.v1.ManualReviewRequested"
	refusedEvent = "screening.v1.ScreeningCleared"
)

var discardID = regexp.MustCompile(`discard ([0-9a-f-]{36}) requested by`)

// project is what the command kontor needs.
type project struct {
	command string
	folder  string
	// run begins every payment identifier of this run of the check.
	run string
}

// operator is a person with a login of their own.
type operator struct {
	person
	project
	cache string
}

// command returns the command kontor as this person runs it.
func (o operator) command(args ...string) *exec.Cmd {
	command := exec.Command(o.project.command, args...)
	command.Dir = o.folder
	command.Env = append(os.Environ(), "XDG_CACHE_HOME="+o.cache)
	return command
}

// events runs kontor events and returns what it printed.
func (o operator) events(tenant, typed string, action ...string) (string, error) {
	command := o.command(append([]string{"events", "-env", environment, "-service", operated, "-tenant", tenant}, action...)...)
	command.Stdin = strings.NewReader(typed)
	output, err := command.CombinedOutput()
	if err != nil {
		err = fmt.Errorf("kontor events %s: %w: %s", strings.Join(action, " "), err, output)
	}
	return string(output), err
}

// find returns the line of an event of this run in a list, and its place.
func (o operator) find(tenant, list, kind string, contents ...string) (line, place string, err error) {
	output, err := o.events(tenant, "", strings.Fields(list)...)
	if err != nil {
		return "", "", err
	}
	for line := range strings.Lines(output) {
		if !strings.Contains(line, kind+" ") || !strings.Contains(line, " "+o.run+"-") {
			continue
		}
		for _, content := range contents {
			if !strings.Contains(line, content) {
				return "", "", fmt.Errorf("the line %q does not hold %q", line, content)
			}
		}
		return line, strings.Fields(line)[0], nil
	}
	return "", "", fmt.Errorf("the list holds no event %s of this run: %s", kind, output)
}

// logInWith runs kontor login and is the browser of the person.
func (c *check) logInWith(o operator) error {
	command := o.command("login", environment)
	var problems bytes.Buffer
	command.Stderr = &problems
	output, err := command.StdoutPipe()
	if err != nil {
		return err
	}
	if err := command.Start(); err != nil {
		return err
	}
	lines := bufio.NewReader(output)
	address := ""
	for err == nil && !strings.HasPrefix(address, "https://") {
		address, err = lines.ReadString('\n')
	}
	if err == nil {
		err = c.browse(strings.TrimSpace(address), o.person)
	}
	if err != nil {
		command.Process.Kill()
		return errors.Join(err, command.Wait(), errors.New(problems.String()))
	}
	last, err := io.ReadAll(lines)
	if err := errors.Join(err, command.Wait()); err != nil {
		return fmt.Errorf("%w: %s", err, problems.String())
	}
	if !strings.Contains(string(last), "logged in at "+provider+" until ") {
		return fmt.Errorf("the command printed %q", last)
	}
	return nil
}

func (c *check) browse(address string, subject person) (err error) {
	if c.http.Jar, err = cookiejar.New(nil); err != nil {
		return err
	}
	response, page, err := c.send(http.MethodGet, address, nil, nil)
	if err != nil {
		return err
	}
	response, err = c.fill(response, page, subject.factors())
	if err != nil {
		return err
	}
	back := response.Header.Get("Location")
	if !strings.HasPrefix(back, "http://127.0.0.1:") {
		return fmt.Errorf("the provider answered %s and did not return to the command", response.Status)
	}
	end, err := http.Get(back)
	if err != nil {
		return err
	}
	defer end.Body.Close()
	if end.StatusCode != http.StatusOK {
		return fmt.Errorf("the command answered the browser with %s", end.Status)
	}
	return nil
}

// operate shows the work of two operators with the command kontor through the
// entry point. The job check-runtime-admin counts the requests of this
// function, so another call of the command changes what the job expects.
func (c *check) operate(p project, address string, offered *offers) {
	var people []operator
	for _, groups := range [][]string{{"/" + group}, {"/" + group}, nil} {
		subject, remove, err := c.createPerson(groups...)
		if !c.expect(fmt.Sprintf("the administrator creates a person in the groups %q", groups), err) {
			return
		}
		defer func() { c.expect("the administrator deletes the person", remove()) }()
		cache, err := os.MkdirTemp("", "")
		if err != nil {
			panic(err)
		}
		people = append(people, operator{subject, p, cache})
	}
	first, second, outsider := people[0], people[1], people[2]
	if !c.expect("three persons log in with kontor login, two of them in the group "+group,
		errors.Join(c.logInWith(first), c.logInWith(second), c.logInWith(outsider))) {
		return
	}

	_, brokenPlace, err := first.find("bank-a", "", brokenEvent, "transfer.amount.currency", " held ", "2 waiting")
	c.expect("an operator sees a held event with its reason", err)
	_, _, err = first.find("bank-b", "refused", refusedEvent, "the payment does not exist")
	c.expect("an operator sees a refused event with its reason", err)
	c.expect("the content of the held event names the data classes in place of the values", first.classified(brokenPlace))
	_, early, err := first.find("bank-a", "", earlyEvent, "the payment has not arrived", " held ", "2 waiting")
	if err == nil {
		err = first.releases(early)
	}
	c.expect("an operator releases a key whose cause is gone", err)

	id := ""
	_, err = first.events("bank-a", "", "discard", brokenPlace, grounds)
	if err == nil {
		id, err = first.requested(brokenEvent, first)
	}
	c.expect("an operator requests a discard", err)
	c.expect("the operator who requested the discard cannot approve it", first.refused("bank-a", "yes\n", "another operator has to approve it", "approve", id))
	output, err := second.events("bank-a", "yes\n", "approve", id)
	if err == nil && !strings.Contains(output, "discarded "+brokenPlace) {
		err = fmt.Errorf("the command printed %q", output)
	}
	c.expect("a second operator approves the discard", err)
	_, _, err = second.find("bank-a", "discarded", brokenEvent, brokenPlace,
		fmt.Sprintf("requested by %s, approved by %s: %q", first.name(), second.name(), grounds))
	c.expect("the event is among the discarded ones with both operators", err)

	_, next, err := first.find("bank-a", "", behindEvent, " held ", "1 waiting")
	if err == nil {
		_, err = first.events("bank-a", "", "discard", next, grounds)
	}
	if err == nil {
		id, err = second.requested(behindEvent, first)
	}
	if err == nil {
		_, err = second.events("bank-a", "", "withdraw", id)
	}
	c.expect("a second operator withdraws the request for the next event of the key", err)

	const denied = "You are no operator of this tenant. (403)"
	c.expect("a person without the role is refused", outsider.refused("bank-a", "", denied))
	c.expect("a tenant that the provider is not declared for is refused", first.refused("bank-c", "", denied))

	c.expect("the command offers Keycloak SecP384r1MLKEM1024 alone", offered.only(tls.SecP384r1MLKEM1024))
	c.expect("the entry point passes the names of the service and of Keycloak and no other one", passes(address))
}

func (o operator) name() string { return provider + ":" + o.id }

func (o operator) refused(tenant, typed, sentence string, action ...string) error {
	output, err := o.events(tenant, typed, action...)
	if err == nil {
		return fmt.Errorf("the service granted the request: %s", output)
	}
	if !strings.Contains(output, sentence) {
		return err
	}
	return nil
}

func (o operator) classified(place string) error {
	output, err := o.events("bank-a", "", "show", place)
	if err != nil {
		return err
	}
	for _, class := range []string{"[personal]", "[financial]"} {
		if !strings.Contains(output, class) {
			return fmt.Errorf("the content does not name the class %s: %s", class, output)
		}
	}
	// The texts begin the classified values of the published payment.
	for _, value := range []string{"REFERENCE-", "Sender ", "Receiver ", "INVOICE-", "Invoice ", "TAX-", "CUSTOMER-", "DE001", "AT001"} {
		if strings.Contains(output, value) {
			return fmt.Errorf("the content holds the classified text %q", value)
		}
	}
	return nil
}

func (o operator) releases(place string) error {
	output, err := o.events("bank-a", "", "release", place)
	if err == nil && strings.TrimSpace(output) != "released "+place {
		err = fmt.Errorf("the command printed %q", output)
	}
	return err
}

// requested returns the identifier of the request that a person has made.
func (o operator) requested(kind string, by operator) (string, error) {
	line, _, err := o.find("bank-a", "", kind, fmt.Sprintf("requested by %s: %q", by.name(), grounds))
	if err != nil {
		return "", err
	}
	id := discardID.FindStringSubmatch(line)
	if id == nil {
		return "", fmt.Errorf("the line names no request: %s", line)
	}
	return id[1], nil
}

// offers holds the key exchange groups that the clients of a relay offered.
type offers struct {
	mu     sync.Mutex
	groups [][]tls.CurveID
}

func (o *offers) only(group tls.CurveID) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.groups) == 0 {
		return errors.New("no connection passed the relay")
	}
	for _, groups := range o.groups {
		if !slices.Equal(groups, []tls.CurveID{group}) {
			return fmt.Errorf("a connection offered %v", groups)
		}
	}
	return nil
}

// relay listens on an address, reads what each connection offers in its
// handshake and passes it on to the target unchanged.
func relay(address, target string) (*offers, error) {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, err
	}
	o := &offers{}
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go o.pass(conn, target)
		}
	}()
	return o, nil
}

func (o *offers) pass(conn net.Conn, target string) {
	defer conn.Close()
	first := &recorder{Conn: conn}
	tls.Server(first, &tls.Config{GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
		o.mu.Lock()
		defer o.mu.Unlock()
		o.groups = append(o.groups, hello.SupportedCurves)
		return nil, errors.New("the relay ends no connection")
	}}).Handshake()
	server, err := net.Dial("tcp", target)
	if err != nil {
		return
	}
	defer server.Close()
	go io.Copy(server, io.MultiReader(&first.read, conn))
	io.Copy(conn, server)
}

// recorder keeps what was read from a connection and writes nothing to it.
type recorder struct {
	net.Conn
	read bytes.Buffer
}

func (r *recorder) Read(p []byte) (int, error) {
	n, err := r.Conn.Read(p)
	r.read.Write(p[:n])
	return n, err
}

func (r *recorder) Write(p []byte) (int, error) { return len(p), nil }

// passes opens a connection with each name. The entry point closes one
// without an answer, while any server would send at least an alert.
func passes(address string) error {
	const platform = ".kontor-platform.svc"
	dial := func(name string) error {
		conn, err := tls.DialWithDialer(&net.Dialer{Timeout: timeout}, "tcp", address, &tls.Config{
			// An answer of a server counts and not who it is.
			ServerName: name, InsecureSkipVerify: true,
		})
		if err != nil {
			return err
		}
		return conn.Close()
	}
	for _, name := range []string{operated, "keycloak" + platform} {
		if err := dial(name); err != nil {
			return fmt.Errorf("the name %s: %w", name, err)
		}
	}
	for _, name := range []string{
		"", operated + "-admin", operated + ".kontor.svc", operated + "-admin.kontor.svc.cluster.local", "gateway", "loki",
		"loki" + platform, "prometheus" + platform, "postgresql-rw" + platform, "kontor-kafka-bootstrap" + platform,
		"keycloak" + platform + ".cluster.local", "vault.vault.svc", "kubernetes.default.svc", "example.com",
	} {
		if err := dial(name); !errors.Is(err, io.EOF) && !errors.Is(err, syscall.ECONNRESET) {
			return fmt.Errorf("the name %q: the connection was not closed: %w", name, cmp.Or(err, errors.New("a server answered")))
		}
	}
	return nil
}
