package observability

import (
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

func NewNoopObserver() Observer {
	return noopObserver{}
}

type noopObserver struct{}

func (noopObserver) JobEnqueued()                     {}
func (noopObserver) JobStarted()                      {}
func (noopObserver) JobFinished(time.Duration, error) {}
func (noopObserver) JobRetried()                      {}
func (noopObserver) JobDeadLettered()                 {}
func (noopObserver) JobRecovered()                    {}
func (noopObserver) JobRateLimited()                  {}

type Observer interface {
	JobEnqueued()
	JobStarted()
	JobFinished(time.Duration, error)
	JobRetried()
	JobDeadLettered()
	JobRecovered()
	JobRateLimited()
}

type observer struct {
	// counters
	counters map[string]prometheus.Counter

	// histograms
	histograms map[string]prometheus.Histogram
}

type metricName string

const (
	jobs_enqueued      metricName = "jobs_enqueued"
	jobs_started       metricName = "jobs_started"
	jobs_succeeded     metricName = "jobs_succeeded"
	jobs_failed        metricName = "jobs_failed"
	jobs_retried       metricName = "jobs_retried"
	jobs_dead_lettered metricName = "jobs_dead_lettered"
	jobs_recovered     metricName = "jobs_recovered"
	jobs_rate_limited  metricName = "jobs_rate_limited"

	jobs_duration metricName = "jobs_duration"
)

var countersOptions []prometheus.CounterOpts = []prometheus.CounterOpts{
	prometheus.CounterOpts{
		Name: string(jobs_enqueued),
		Help: "A counter for jobs enqueued.",
	},
	prometheus.CounterOpts{
		Name: string(jobs_started),
		Help: "A counter for jobs started.",
	},
	prometheus.CounterOpts{
		Name: string(jobs_succeeded),
		Help: "A counter for jobs succeeded.",
	},
	prometheus.CounterOpts{
		Name: string(jobs_failed),
		Help: "A counter for jobs failed.",
	},
	prometheus.CounterOpts{
		Name: string(jobs_retried),
		Help: "A counter for jobs retried.",
	},
	prometheus.CounterOpts{
		Name: string(jobs_dead_lettered),
		Help: "A counter for jobs dead-lettered.",
	},
	prometheus.CounterOpts{
		Name: string(jobs_recovered),
		Help: "A counter for jobs recovered.",
	},
	prometheus.CounterOpts{
		Name: string(jobs_rate_limited),
		Help: "A counter for jobs rate-limited.",
	},
}

var histogramsOptions []prometheus.HistogramOpts = []prometheus.HistogramOpts{
	prometheus.HistogramOpts{
		Name: string(jobs_duration),
		Help: "A histogram for visualizing jobs duration.",
	},
}

func NewObserver(pmRgstry *prometheus.Registry) (Observer, error) {
	if pmRgstry == nil {
		return nil, fmt.Errorf("nil prometheus registry!")
	}

	o := &observer{
		counters:   make(map[string]prometheus.Counter),
		histograms: make(map[string]prometheus.Histogram),
	}

	for _, opt := range countersOptions {
		counter := prometheus.NewCounter(opt)
		err := pmRgstry.Register(counter)
		if err != nil {
			return nil, fmt.Errorf("failed to register counter in prometheus registry: %w", err)
		}
		o.counters[opt.Name] = counter
	}

	for _, opt := range histogramsOptions {
		histogram := prometheus.NewHistogram(opt)
		err := pmRgstry.Register(histogram)
		if err != nil {
			return nil, fmt.Errorf("failed to register histogram in prometheus registry: %w", err)
		}
		o.histograms[opt.Name] = histogram
	}

	return o, nil
}

func (o *observer) JobEnqueued() {
	o.counters[string(jobs_enqueued)].Inc()
}

func (o *observer) JobStarted() {
	o.counters[string(jobs_started)].Inc()
}

func (o *observer) JobFinished(duration time.Duration, err error) {
	if err != nil {
		o.counters[string(jobs_failed)].Inc()
	} else {
		o.counters[string(jobs_succeeded)].Inc()
	}
	o.histograms[string(jobs_duration)].Observe(duration.Seconds())
}

func (o *observer) JobRetried() {
	o.counters[string(jobs_retried)].Inc()
}

func (o *observer) JobDeadLettered() {
	o.counters[string(jobs_dead_lettered)].Inc()
}

func (o *observer) JobRecovered() {
	o.counters[string(jobs_recovered)].Inc()
}

func (o *observer) JobRateLimited() {
	o.counters[string(jobs_rate_limited)].Inc()
}
