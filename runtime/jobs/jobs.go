// Package jobs calls the periodic jobs of a service, each of them once per
// interval and tenant across all replicas.
package jobs

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"kontor/runtime/db"
	"kontor/runtime/internal/attempt"
	"kontor/runtime/internal/environment"
)

const (
	scope = "kontor/runtime/jobs"

	shortestInterval = time.Second
	// The row of a run has to exist for as long as the run is due, so the
	// longest interval lies below the age at which a row is removed.
	longestInterval = 30 * 24 * time.Hour
	runAge          = 90 * 24 * time.Hour
)

// Job is a business function that is called at an interval. The runs of an
// interval begin at its multiples in UTC, so a job of 24 hours is due at
// midnight.
//
// Run works in a transaction of one tenant. It returns false when work
// remains, and it is then called again in a new transaction after the first
// one has committed.
type Job struct {
	Name  string
	Every time.Duration
	Run   func(ctx context.Context, tx db.Tx) (done bool, err error)
}

// Config names the service and its jobs. An empty file name stands for the
// place of the settings file in a pod.
type Config struct {
	Service         string
	Jobs            []Job
	EnvironmentFile string
}

// Scheduler calls the jobs of a service for each tenant of the environment.
type Scheduler struct {
	service string
	pool    *db.Pool
	tasks   []*task

	tracer   trace.Tracer
	attempts metric.Int64Counter
	duration metric.Float64Histogram
	observed metric.Registration
}

// task is one job of one tenant.
type task struct {
	Job
	tenant string
	lock   int32
	// overdue is the scheduled time of the first run without an end in
	// Unix nanoseconds, or zero.
	overdue atomic.Int64
}

// Open returns when the database has answered a read of the job runs. It
// repeats a failed attempt until ctx ends.
func Open(ctx context.Context, pool *db.Pool, cfg Config) (*Scheduler, error) {
	if cfg.Service == "" {
		return nil, errors.New("jobs: the configuration names no service")
	}
	if len(cfg.Jobs) == 0 {
		return nil, errors.New("jobs: the configuration names no job")
	}
	tenants, err := environment.Tenants(cfg.EnvironmentFile)
	if err != nil {
		return nil, fmt.Errorf("jobs: %w", err)
	}
	s := &Scheduler{service: cfg.Service, pool: pool, tracer: otel.Tracer(scope)}
	names := map[string]bool{}
	for _, job := range cfg.Jobs {
		if job.Name == "" || names[job.Name] {
			return nil, fmt.Errorf("jobs: the name %q is empty or names two jobs", job.Name)
		}
		names[job.Name] = true
		if job.Every < shortestInterval || job.Every > longestInterval {
			return nil, fmt.Errorf("jobs: the interval %s of the job %s is not between %s and %s", job.Every, job.Name, shortestInterval, longestInterval)
		}
		for _, tenant := range tenants {
			s.tasks = append(s.tasks, &task{Job: job, tenant: tenant, lock: lockOf(tenant, job.Name)})
		}
	}
	if err := attempt.Await(ctx, "scheduler", s.check); err != nil {
		return nil, err
	}
	if err := s.publish(otel.Meter(scope)); err != nil {
		return nil, err
	}
	slog.InfoContext(ctx, "scheduler started", "jobs", len(cfg.Jobs), "tenants", len(tenants))
	return s, nil
}

// lockOf returns the number of the advisory lock of a task. Two tasks with
// the same number wait for each other, which delays a run and loses none.
func lockOf(tenant, job string) int32 {
	hash := fnv.New32a()
	hash.Write([]byte(tenant + "\x00" + job))
	return int32(hash.Sum32())
}

// Run calls the jobs until ctx ends. It returns when the transactions in
// hand are finished.
func (s *Scheduler) Run(ctx context.Context) {
	defer s.observed.Unregister()
	var tasks sync.WaitGroup
	for _, t := range s.tasks {
		tasks.Go(func() { s.work(ctx, t) })
	}
	tasks.Go(func() { s.prune(ctx) })
	tasks.Wait()
}
