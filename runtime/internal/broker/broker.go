// Package broker holds what the packages share that connect to the broker:
// its address and the connection with the service certificate.
package broker

import (
	"cmp"
	"context"
	"crypto/tls"
	"encoding/json/v2"
	"fmt"
	"net"
	"os"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"kontor/runtime/identity"
)

const (
	environmentFile = "/etc/kontor/environment.json"

	connectLimit = 10 * time.Second
)

// DialFunc opens a connection to an address.
type DialFunc func(ctx context.Context, network, address string) (net.Conn, error)

// environment holds the settings of the environment that the package reads.
// The file has further keys, which belong to other packages.
type environment struct {
	Broker struct {
		Bootstrap string `json:"bootstrap"`
	} `json:"broker"`
}

// Address returns the address at which a client asks for the brokers. An
// empty file name stands for the place of the settings file in a pod.
func Address(file string) (string, error) {
	file = cmp.Or(file, environmentFile)
	data, err := os.ReadFile(file)
	if err != nil {
		return "", fmt.Errorf("broker: %w", err)
	}
	var env environment
	if err := json.Unmarshal(data, &env); err != nil {
		return "", fmt.Errorf("broker: %s: %w", file, err)
	}
	host, port, err := net.SplitHostPort(env.Broker.Bootstrap)
	if err != nil || host == "" || port == "" {
		return "", fmt.Errorf("broker: the address of the broker %q is no host name with a port", env.Broker.Bootstrap)
	}
	return env.Broker.Bootstrap, nil
}

// Dialer returns a function that opens a connection to a broker over
// connect. The client connects to each broker under the name that the
// broker announces, and the certificate of the connection has to carry that
// name.
func Dialer(id *identity.Identity, connect DialFunc) DialFunc {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		host, _, err := net.SplitHostPort(address)
		if err != nil {
			return nil, err
		}
		ctx, cancel := context.WithTimeout(ctx, connectLimit)
		defer cancel()
		conn, err := connect(ctx, network, address)
		if err != nil {
			return nil, err
		}
		secure := tls.Client(conn, id.Client(host))
		if err := secure.HandshakeContext(ctx); err != nil {
			conn.Close()
			return nil, err
		}
		return secure, nil
	}
}

// Describe returns an error unless the broker describes every topic, which
// then exists and is open to the name in the certificate.
func Describe(ctx context.Context, client *kgo.Client, topics []string) error {
	request := kmsg.NewPtrMetadataRequest()
	for _, name := range topics {
		topic := kmsg.NewMetadataRequestTopic()
		topic.Topic = &name
		request.Topics = append(request.Topics, topic)
	}
	response, err := request.RequestWith(ctx, client)
	if err != nil {
		return err
	}
	for _, topic := range response.Topics {
		if err := kerr.ErrorForCode(topic.ErrorCode); err != nil {
			return fmt.Errorf("broker: the topic %s: %w", *cmp.Or(topic.Topic, new(string)), err)
		}
	}
	return nil
}
