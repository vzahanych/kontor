package rpc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/resolver/dns"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"kontor/runtime"
	"kontor/runtime/identity"
)

const (
	longestReconnect = 10 * time.Second
	resolveInterval  = 5 * time.Second

	// Each call goes to the next replica. A call that no replica answered
	// is repeated, which is correct because every method reads. The client
	// stops repeating when more than 50 attempts failed, and ten answered
	// calls make up for one of them.
	serviceConfig = `{
		"loadBalancingConfig": [{"round_robin": {}}],
		"methodConfig": [{"name": [{}], "retryPolicy": {
			"maxAttempts": 3, "initialBackoff": "0.1s", "maxBackoff": "1s", "backoffMultiplier": 2,
			"retryableStatusCodes": ["UNAVAILABLE"]
		}}],
		"retryThrottling": {"maxTokens": 100, "tokenRatio": 0.1}
	}`
)

// gRPC allows a change of the interval only before the first client exists.
// With its default of 30 seconds a client can know none of the replicas after
// a rollout.
func init() {
	dns.SetMinResolutionInterval(resolveInterval)
}

// Error is the answer of a service that did not carry out a call.
type Error struct {
	Service string
	Method  string
	Code    codes.Code
	// Reason can quote a value of the called service, so it is not part of
	// the text of the error.
	Reason string
}

func (e *Error) Error() string {
	return fmt.Sprintf("rpc: %s answered %s with %s", e.Service, e.Method, e.Code)
}

// Client calls the methods of one service.
type Client struct {
	service  string
	conn     *grpc.ClientConn
	tracer   trace.Tracer
	duration metric.Float64Histogram
}

// Dial returns a client of a service. It does not wait for a connection, so a
// service can start before the ones that it calls.
func Dial(id *identity.Identity, service string) (*Client, error) {
	return dial(id, service, "dns:///"+net.JoinHostPort(service, port))
}

func dial(id *identity.Identity, service, target string, options ...grpc.DialOption) (*Client, error) {
	duration, err := histogram(otel.Meter(scope), "kontor.rpc.client.duration")
	if err != nil {
		return nil, err
	}
	conn, err := grpc.NewClient(target, append([]grpc.DialOption{
		grpc.WithTransportCredentials(credentials.NewTLS(id.Client(service))),
		grpc.WithNoProxy(),
		grpc.WithDisableServiceConfig(),
		grpc.WithDefaultServiceConfig(serviceConfig),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(largestResponse)),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: time.Second, Multiplier: 2, Jitter: 0.2, MaxDelay: longestReconnect},
			MinConnectTimeout: connectLimit,
		}),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: pingInterval, Timeout: pingLimit, PermitWithoutStream: true}),
	}, options...)...)
	if err != nil {
		return nil, fmt.Errorf("rpc: %w", err)
	}
	return &Client{service: service, conn: conn, tracer: otel.Tracer(scope), duration: duration}, nil
}

func (c *Client) Close() error {
	return c.conn.Close()
}

// Call calls a method for a tenant. A service that could not be reached is
// reported as runtime.Unavailable and every other status as Error.
func (c *Client) Call[R proto.Message](ctx context.Context, tenant, method string, request proto.Message) (R, error) {
	var none R
	response := none.ProtoReflect().New().Interface().(R)
	if err := c.call(ctx, tenant, method, request, response); err != nil {
		return none, err
	}
	return response, nil
}

func (c *Client) call(ctx context.Context, tenant, method string, request, response proto.Message) error {
	start := time.Now()
	ctx, span := c.tracer.Start(ctx, "rpc.call", trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(
		methodKey.String(method), tenantKey.String(tenant)))
	header := propagation.MapCarrier{tenantHeader: tenant}
	otel.GetTextMapPropagator().Inject(ctx, header)
	limited, cancel := context.WithTimeout(metadata.NewOutgoingContext(ctx, metadata.New(header)), limit)
	defer cancel()

	var server peer.Peer
	err := c.conn.Invoke(limited, "/"+method, request, response, grpc.Peer(&server))
	answer := status.Convert(err)
	code := answer.Code()
	if code == codes.DeadlineExceeded && server.Addr == nil {
		// No connection was open, so the call was never sent.
		code = codes.Unavailable
	}
	result := outcomeOf(code)
	end(span, result)
	c.duration.Record(ctx, time.Since(start).Seconds(), attributes(method, result))
	switch code {
	case codes.OK:
		return nil
	case codes.Unavailable:
		return &runtime.Unavailable{Component: c.service, Err: errors.New(answer.Message())}
	}
	return &Error{Service: c.service, Method: method, Code: code, Reason: answer.Message()}
}
