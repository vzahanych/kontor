// Package broker connects the packages to Kafka. It is the only package that
// uses the client of Confluent, whose C library brings its own TLS.
package broker

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"os"
	"strings"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"kontor/runtime/identity"
)

const (
	environmentFile = "/etc/kontor/environment.json"

	// A connection that stays open is not authenticated again, and a client
	// keeps the certificate that it was created with. Its user replaces it at
	// this age.
	ClientAge       = time.Hour
	ClientAgeSpread = 6 * time.Minute

	requestLimit = 10 * time.Second

	// The severities of syslog, with which the library marks its log lines.
	syslogError   = 3
	syslogWarning = 4
)

// Record is a record of a topic.
type Record struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       []byte
	Value     []byte
	Headers   []Header
}

// Header is one header of a record.
type Header struct {
	Key   string
	Value []byte
}

// Place is a partition of a topic.
type Place struct {
	Topic  string
	Number int32
}

// ErrEnded reports that a client can do nothing more and has to be replaced.
var ErrEnded = errors.New("broker: the client has ended")

// Removed reports partitions whose next record the broker has removed before
// it was read. The client reads nothing more from them.
type Removed struct {
	Places []Place
}

func (r *Removed) Error() string {
	return fmt.Sprintf("broker: the next record was removed in %v", r.Places)
}

// Client is the connection of a service to the broker. The package brokertest
// holds the implementation for the tests of the other packages.
type Client interface {
	// Address returns the address at which a client asks for the brokers.
	Address() string
	// Describe returns an error unless the broker describes every topic,
	// which then exists and is open to the name in the certificate.
	Describe(ctx context.Context, topics []string) error
	Producer() (Producer, error)
	// Consumer creates a member of a group. Poll calls leave before another
	// member receives partitions of this one, and the broker waits for its
	// return for one minute.
	Consumer(group string, topics []string, leave func(places []Place)) (Consumer, error)
	// Read reads up to count records of the first partition of a topic from
	// a position, or from its first record without one. It returns the
	// positions between which the partition held records when the read began,
	// and no record for a position outside of them. The group only has to be
	// one that the service may name, because the read neither joins it nor
	// confirms to it.
	Read(ctx context.Context, group, topic string, position *int64, count int) (records []*Record, start, end int64, err error)
}

// Producer publishes records.
type Producer interface {
	// Produce hands a record to the client, which sends the records of a
	// partition in the order of the calls. It calls done with the result. A
	// failed record fails every later one of the producer.
	Produce(record *Record, done func(error))
	// Close discards the records without a result, whose functions get an
	// error, and closes the connections.
	Close()
}

// Consumer reads the topics of a service as a member of its group. One
// goroutine calls Poll and Close.
type Consumer interface {
	// Poll returns the next record and the position behind the last record
	// of its partition. It returns no record when none arrives within a
	// short wait. An error of the type Removed comes again every few seconds.
	Poll() (record *Record, end int64, err error)
	// Pause stops the reading of a partition until Resume.
	Pause(at Place)
	Resume(at Place)
	// Finish marks a record. The client confirms the marked records once a
	// second, and before it gives a partition away or leaves the group.
	Finish(record *Record)
	// Close leaves the group and closes the connections. It returns after a
	// limited time when the broker does not answer.
	Close()
}

// Expiry returns the time at which a client that is created now has to be
// replaced. The random part keeps the replicas of a service from replacing
// theirs together.
func Expiry() time.Time {
	return time.Now().Add(ClientAge + rand.N(ClientAgeSpread))
}

type connection struct {
	address string
	secure  func() (kafka.ConfigMap, error)
}

// environment holds the settings of the environment that the package reads.
// The file has further keys, which belong to other packages.
type environment struct {
	Broker struct {
		Bootstrap string `json:"bootstrap"`
	} `json:"broker"`
}

// Connect returns the connection to the broker that the settings name. An
// empty file name stands for the place of the settings file in a pod.
func Connect(id *identity.Identity, file string) (Client, error) {
	file = cmp.Or(file, environmentFile)
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, fmt.Errorf("broker: %w", err)
	}
	var env environment
	if err := json.Unmarshal(data, &env); err != nil {
		return nil, fmt.Errorf("broker: %s: %w", file, err)
	}
	host, port, err := net.SplitHostPort(env.Broker.Bootstrap)
	if err != nil || host == "" || port == "" {
		return nil, fmt.Errorf("broker: the address of the broker %q is no host name with a port", env.Broker.Bootstrap)
	}
	return &connection{address: env.Broker.Bootstrap, secure: func() (kafka.ConfigMap, error) { return secure(id) }}, nil
}

func (c *connection) Address() string {
	return c.address
}

// secure returns the settings of a connection with the service certificate.
func secure(id *identity.Identity) (kafka.ConfigMap, error) {
	files, err := id.Files()
	if err != nil {
		return nil, err
	}
	groups := make([]string, len(files.Groups))
	for i, group := range files.Groups {
		groups[i] = group.String()
	}
	return kafka.ConfigMap{
		"security.protocol":                     "ssl",
		"ssl.certificate.pem":                   files.Certificate,
		"ssl.key.pem":                           files.Key,
		"ssl.ca.pem":                            files.Roots,
		"ssl.curves.list":                       strings.Join(groups, ":"),
		"ssl.endpoint.identification.algorithm": "https",
		// The library has no setting for the lowest version of TLS. This
		// suite of TLS 1.2 needs a classical group, and the list above holds
		// none, so only a handshake of TLS 1.3 can succeed.
		"ssl.cipher.suites": "ECDHE-ECDSA-AES256-GCM-SHA384",
	}, nil
}

// config returns the settings that every client shares, with those of one.
func (c *connection) config(own kafka.ConfigMap) (*kafka.ConfigMap, error) {
	config, err := c.secure()
	if err != nil {
		return nil, fmt.Errorf("broker: %w", err)
	}
	config["bootstrap.servers"] = c.address
	config["go.logs.channel.enable"] = true
	// The client would send metrics of its own to a broker that asks for
	// them.
	config["enable.metrics.push"] = false
	// The broker closes a connection that is not used.
	config["log.connection.close"] = false
	// The client would forget its brokers when none of them answers, and with
	// them the growing waits between its attempts to connect.
	config["metadata.recovery.strategy"] = "none"
	config["socket.timeout.ms"] = int(requestLimit.Milliseconds())
	for name, value := range own {
		config[name] = value
	}
	return &config, nil
}

// report writes the log lines of a client until the client is closed.
func report(lines <-chan kafka.LogEvent) {
	for line := range lines {
		// The settings are constants of this package, so a remark about them
		// tells an operator nothing.
		if line.Tag == "CONFWARN" {
			continue
		}
		level := slog.LevelInfo
		switch {
		case line.Level <= syslogError:
			level = slog.LevelError
		case line.Level == syslogWarning:
			level = slog.LevelWarn
		}
		slog.Log(context.Background(), level, "client of the broker", "tag", line.Tag, "message", line.Message)
	}
}

func (c *connection) Describe(ctx context.Context, topics []string) error {
	config, err := c.config(nil)
	if err != nil {
		return err
	}
	client, err := kafka.NewAdminClient(config)
	if err != nil {
		return fmt.Errorf("broker: %w", err)
	}
	defer client.Close()
	for _, topic := range topics {
		answer, err := client.GetMetadata(&topic, false, remaining(ctx))
		if err != nil {
			return fmt.Errorf("broker: %w", err)
		}
		if err := answer.Topics[topic].Error; err.Code() != kafka.ErrNoError {
			return fmt.Errorf("broker: the topic %s: %w", topic, err)
		}
	}
	return ctx.Err()
}

// remaining returns the milliseconds that a request may take.
func remaining(ctx context.Context) int {
	limit := requestLimit
	if deadline, ok := ctx.Deadline(); ok {
		limit = min(limit, time.Until(deadline))
	}
	return int(max(limit, time.Millisecond).Milliseconds())
}
