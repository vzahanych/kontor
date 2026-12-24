package rpc

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"kontor/runtime"
	"kontor/runtime/db"
	"kontor/runtime/identity"
	"kontor/runtime/internal/attempt"
	"kontor/runtime/internal/environment"
)

const (
	// A client asks the DNS again when a connection ends, so the age is
	// also the time after which it finds a new replica.
	connectionAge = time.Minute
	// A connection has as many calls in hand, and the client holds back the
	// others.
	parallelCalls = 100
)

// Method is an RPC method of the service.
type Method struct {
	name    string
	callers []string
	request func() proto.Message
	call    func(ctx context.Context, tx db.Tx, request proto.Message) (proto.Message, error)
}

// Query returns a method that reads. Its name consists of the full name of
// the service in the contract, a slash and the name of the method. The
// callers are the names of the services that may call it.
//
// The function works in a read-only transaction of the tenant that the caller
// names.
func Query[Q, R proto.Message](name string, callers []string, fn func(ctx context.Context, tx db.Tx, request Q) (R, error)) Method {
	var none Q
	message := none.ProtoReflect()
	return Method{
		name:    name,
		callers: callers,
		request: func() proto.Message { return message.New().Interface() },
		call: func(ctx context.Context, tx db.Tx, request proto.Message) (proto.Message, error) {
			return fn(ctx, tx, request.(Q))
		},
	}
}

// Config names the methods of the service. Validate checks a request and a
// response against the rules of the contract. An empty file name stands for
// the place of the settings file in a pod.
type Config struct {
	Methods         []Method
	Validate        func(proto.Message) error
	EnvironmentFile string
}

// Server answers the calls of other services.
type Server struct {
	pool     *db.Pool
	validate func(proto.Message) error
	tenants  []string
	listener net.Listener
	grpc     *grpc.Server

	tracer   trace.Tracer
	duration metric.Float64Histogram
	active   metric.Int64UpDownCounter
}

// Open returns when the listener accepts connections. The calls are answered
// by Run.
func Open(id *identity.Identity, pool *db.Pool, cfg Config) (*Server, error) {
	s, err := newServer(id, pool, cfg)
	if err != nil {
		return nil, err
	}
	s.listener, err = net.Listen("tcp", ":"+port)
	if err != nil {
		return nil, fmt.Errorf("rpc: %w", err)
	}
	return s, nil
}

func newServer(id *identity.Identity, pool *db.Pool, cfg Config) (*Server, error) {
	if len(cfg.Methods) == 0 || cfg.Validate == nil {
		return nil, errors.New("rpc: the configuration names no method or no validation")
	}
	tenants, err := environment.Tenants(cfg.EnvironmentFile)
	if err != nil {
		return nil, fmt.Errorf("rpc: %w", err)
	}
	meter := otel.Meter(scope)
	duration, err := histogram(meter, "kontor.rpc.server.duration")
	if err != nil {
		return nil, err
	}
	active, err := meter.Int64UpDownCounter("kontor.rpc.server.active")
	if err != nil {
		return nil, err
	}
	s := &Server{pool: pool, validate: cfg.Validate, tenants: tenants, tracer: otel.Tracer(scope), duration: duration, active: active}
	services, err := s.describe(cfg.Methods)
	if err != nil {
		return nil, err
	}
	s.grpc = grpc.NewServer(
		grpc.Creds(credentials.NewTLS(id.Server())),
		grpc.ConnectionTimeout(connectLimit),
		grpc.MaxRecvMsgSize(largestRequest),
		grpc.MaxConcurrentStreams(parallelCalls),
		grpc.KeepaliveParams(keepalive.ServerParameters{
			MaxConnectionAge:      connectionAge,
			MaxConnectionAgeGrace: grace,
			Time:                  pingInterval,
			Timeout:               pingLimit,
		}),
		// gRPC closes a connection whose client sends pings more often
		// than this.
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: pingInterval / 2, PermitWithoutStream: true}),
	)
	for _, service := range services {
		s.grpc.RegisterService(service, nil)
	}
	return s, nil
}

// describe returns the services of the methods in the form that gRPC takes
// from its generated code.
func (s *Server) describe(methods []Method) (map[string]*grpc.ServiceDesc, error) {
	services := map[string]*grpc.ServiceDesc{}
	names := map[string]bool{}
	for _, m := range methods {
		service, method, _ := strings.Cut(m.name, "/")
		if service == "" || method == "" || names[m.name] {
			return nil, fmt.Errorf("rpc: the name %q is incomplete or names two methods", m.name)
		}
		names[m.name] = true
		if services[service] == nil {
			services[service] = &grpc.ServiceDesc{ServiceName: service}
		}
		services[service].Methods = append(services[service].Methods, grpc.MethodDesc{
			MethodName: method,
			Handler: func(_ any, ctx context.Context, read func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
				return s.serve(ctx, m, read)
			},
		})
	}
	return services, nil
}

// Run answers calls until ctx ends and the calls in hand are finished.
func (s *Server) Run(ctx context.Context) error {
	ended := make(chan error, 1)
	go func() { ended <- s.grpc.Serve(s.listener) }()
	select {
	case err := <-ended:
		return fmt.Errorf("rpc: %w", err)
	case <-ctx.Done():
	}
	defer time.AfterFunc(grace, s.grpc.Stop).Stop()
	s.grpc.GracefulStop()
	return <-ended
}

// call is one call at the server.
type call struct {
	method Method
	caller string
	tenant string
	// request is set when it follows the rules of the contract.
	request proto.Message
	// cause names an error without its text, which can quote a value of
	// the service or of the caller.
	cause string
}

func (s *Server) serve(ctx context.Context, m Method, read func(any) error) (proto.Message, error) {
	start := time.Now()
	s.active.Add(ctx, 1)
	defer s.active.Add(ctx, -1)
	c := &call{method: m}
	if err := s.admit(ctx, c); err != nil {
		s.record(ctx, c, start, err)
		return nil, err
	}

	ctx, span := s.tracer.Start(extract(ctx), "rpc.serve", trace.WithSpanKind(trace.SpanKindServer), trace.WithAttributes(
		methodKey.String(m.name), callerKey.String(c.caller), tenantKey.String(c.tenant)))
	ctx, cancel := context.WithTimeout(ctx, remaining(ctx))
	defer cancel()
	response, err := s.answer(ctx, c, read)
	end(span, c.outcome(err))
	s.record(ctx, c, start, err)
	return response, err
}

// remaining returns the time for a call. It leaves a tenth of the caller's
// time, so that the answer of a call that runs into the limit arrives while
// the caller still waits for it.
func remaining(ctx context.Context) time.Duration {
	rest := limit
	if deadline, ok := ctx.Deadline(); ok {
		rest = min(rest, time.Until(deadline))
	}
	return rest * 9 / 10
}

// admit takes the caller and the tenant of a call.
func (s *Server) admit(ctx context.Context, c *call) error {
	client, _ := peer.FromContext(ctx)
	caller, err := identity.Peer(client.AuthInfo.(credentials.TLSInfo).State)
	c.caller = caller
	if err != nil || !slices.Contains(c.method.callers, caller) {
		c.cause = "the method does not list the caller"
		return status.Errorf(codes.PermissionDenied, "%s may not call the method", caller)
	}
	header, _ := metadata.FromIncomingContext(ctx)
	tenants := header.Get(tenantHeader)
	if len(tenants) != 1 || !slices.Contains(s.tenants, tenants[0]) {
		c.cause = "the call names no tenant of the environment"
		return status.Error(codes.InvalidArgument, c.cause)
	}
	c.tenant = tenants[0]
	return nil
}

func extract(ctx context.Context) context.Context {
	format := otel.GetTextMapPropagator()
	header, _ := metadata.FromIncomingContext(ctx)
	carrier := propagation.MapCarrier{}
	for _, field := range format.Fields() {
		if values := header.Get(field); len(values) > 0 {
			carrier[field] = values[0]
		}
	}
	return format.Extract(ctx, carrier)
}

func (s *Server) answer(ctx context.Context, c *call, read func(any) error) (proto.Message, error) {
	request := c.method.request()
	if err := read(request); err != nil {
		// gRPC has already sent the status of this error, which is another
		// one for a request above the size limit.
		c.cause = "the request cannot be read"
		return nil, err
	}
	if err := s.validate(request); err != nil {
		c.cause = "the request breaks a rule of its contract"
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	c.request = request

	var response proto.Message
	called := false
	err := s.pool.Read(ctx, db.Tenant(c.tenant), func(ctx context.Context, tx db.Tx) error {
		called = true
		return attempt.Call(ctx, func() (err error) {
			response, err = c.method.call(ctx, tx, request)
			return err
		})
	})
	if err != nil {
		return nil, c.refuse(ctx, err, called)
	}
	if err := s.validate(response); err != nil {
		c.cause = "the response breaks a rule of its contract"
		return nil, status.Error(codes.Internal, "")
	}
	if proto.Size(response) > largestResponse {
		c.cause = "the response is too large"
		return nil, status.Error(codes.ResourceExhausted, c.cause)
	}
	return response, nil
}

// refuse returns the status for the error of a transaction. An error before
// the call of the business function is an outage of the database, as in the
// other packages that call one.
func (c *call) refuse(ctx context.Context, err error, called bool) error {
	if refusal, ok := errors.AsType[*runtime.Refusal](err); ok {
		if refusal.Missing {
			return status.Error(codes.NotFound, refusal.Reason)
		}
		return status.Error(codes.FailedPrecondition, refusal.Reason)
	}
	component := attempt.Outage(err)
	if !called || component != "" {
		c.cause = cmp.Or(component, attempt.Database)
		// The other replicas have the same component, so the client does
		// not repeat the call. The header is the one that gRPC defines.
		grpc.SetTrailer(ctx, metadata.Pairs("grpc-retry-pushback-ms", "-1"))
		return status.Error(codes.Unavailable, c.cause)
	}
	c.cause = attempt.Kind(err)
	if ctx.Err() != nil {
		return status.Error(codes.DeadlineExceeded, "")
	}
	return status.Error(codes.Internal, "")
}

// outcome returns the outcome of a call that ended with err. A request that
// cannot be read is a fault of the caller, whatever its status is.
func (c *call) outcome(err error) outcome {
	result := outcomeOf(status.Code(err))
	if result == failed && c.request == nil {
		return invalid
	}
	return result
}

// record writes the log line of a call, which is the record of who read what,
// and its metric.
func (s *Server) record(ctx context.Context, c *call, start time.Time, err error) {
	result := c.outcome(err)
	taken := time.Since(start).Seconds()
	attrs := []any{"caller", c.caller, "tenant", c.tenant, "method", c.method.name}
	if c.request == nil {
		slog.WarnContext(ctx, "call refused", append(attrs, "outcome", result, "cause", c.cause)...)
	} else {
		level := slog.LevelInfo
		attrs = append(attrs, "request", c.request, "outcome", result, "seconds", taken)
		if !result.decided() {
			level = slog.LevelError
			attrs = append(attrs, "cause", c.cause)
		}
		slog.Log(ctx, level, "call answered", attrs...)
	}
	caller := c.caller
	if result == denied {
		// Every certificate of the environment can appear here.
		caller = "other"
	}
	s.duration.Record(ctx, taken, attributes(c.method.name, result, attribute.String("caller", caller)))
}
