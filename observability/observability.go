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
func (noopObserver) JobClaimed()                     {}
func (noopObserver) JobStarted()                      {}
func (noopObserver) JobFinished(time.Duration, error) {}
func (noopObserver) JobRetried()                      {}
func (noopObserver) JobDeadLettered()                 {}
func (noopObserver) JobRecovered()                    {}
func (noopObserver) JobScheduled()                    {}
func (noopObserver) JobRateLimited()                  {}

type Observer interface {
	JobEnqueued()
	JobClaimed()
	JobStarted()
	JobFinished(time.Duration, error)
	JobRetried()
	JobDeadLettered()
	JobRecovered()
	JobScheduled()
	JobRateLimited()
}

type observer struct {
	// counters
	counters map[string]prometheus.Counter

	// histograms
	histograms map[string]prometheus.Histogram

	// gauges
	gauges map[string]prometheus.Gauge
}

type metricName string

const (
	jobs_enqueued_total      metricName = "jobs_enqueued_total"
	jobs_started_total       metricName = "jobs_started_total"
	jobs_succeeded_total     metricName = "jobs_succeeded_total"
	jobs_failed_total        metricName = "jobs_failed_total"
	jobs_retried_total       metricName = "jobs_retried_total"
	jobs_dead_lettered_total metricName = "jobs_dead_lettered_total"
	jobs_recovered_total     metricName = "jobs_recovered_total"
	jobs_scheduled_total     metricName = "jobs_scheduled_total"
	jobs_rate_limited_total  metricName = "jobs_rate_limited_total"

	jobs_duration metricName = "jobs_duration"

	jobs_queue_depth_total metricName = "jobs_queue_depth_total"
)

var countersOptions []prometheus.CounterOpts = []prometheus.CounterOpts{
	prometheus.CounterOpts{
		Name: string(jobs_enqueued_total),
		Help: "A counter for jobs enqueued.",
	},
	prometheus.CounterOpts{
		Name: string(jobs_started_total),
		Help: "A counter for jobs started.",
	},
	prometheus.CounterOpts{
		Name: string(jobs_succeeded_total),
		Help: "A counter for jobs succeeded.",
	},
	prometheus.CounterOpts{
		Name: string(jobs_failed_total),
		Help: "A counter for jobs failed.",
	},
	prometheus.CounterOpts{
		Name: string(jobs_retried_total),
		Help: "A counter for jobs retried.",
	},
	prometheus.CounterOpts{
		Name: string(jobs_dead_lettered_total),
		Help: "A counter for jobs dead-lettered.",
	},
	prometheus.CounterOpts{
		Name: string(jobs_recovered_total),
		Help: "A counter for jobs recovered.",
	},
	prometheus.CounterOpts{
		Name: string(jobs_scheduled_total),
		Help: "A counter for jobs scheduled.",
	},
	prometheus.CounterOpts{
		Name: string(jobs_rate_limited_total),
		Help: "A counter for jobs rate-limited.",
	},
}

var histogramsOptions []prometheus.HistogramOpts = []prometheus.HistogramOpts{
	prometheus.HistogramOpts{
		Name: string(jobs_duration),
		Help: "A histogram for visualizing jobs duration.",
	},
}

var gaugeOptions []prometheus.GaugeOpts = []prometheus.GaugeOpts{
	prometheus.GaugeOpts{
		Name: string(jobs_queue_depth_total),
		Help: "A gauge for jobs queue depth.",
	},
}

func NewObserver(pmRgstry *prometheus.Registry) (Observer, error) {
	if pmRgstry == nil {
		return nil, fmt.Errorf("nil prometheus registry!")
	}

	o := &observer{
		counters:   make(map[string]prometheus.Counter),
		histograms: make(map[string]prometheus.Histogram),
		gauges: make(map[string]prometheus.Gauge),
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

	for _, opt := range gaugeOptions {
		gauge := prometheus.NewGauge(opt)
		err := pmRgstry.Register(gauge)
		if err != nil {
			return nil, fmt.Errorf("failed to register gauge in prometheus registry: %w", err)
		}
		o.gauges[opt.Name] = gauge
	}

	return o, nil
}

func (o *observer) JobEnqueued() {
	o.gauges[string(jobs_queue_depth_total)].Inc()
	o.counters[string(jobs_enqueued_total)].Inc()
}

func (o *observer) JobClaimed() {
	o.gauges[string(jobs_queue_depth_total)].Dec()
}

func (o *observer) JobStarted() {
	o.counters[string(jobs_started_total)].Inc()
}

func (o *observer) JobFinished(duration time.Duration, err error) {
	if err != nil {
		o.counters[string(jobs_failed_total)].Inc()
	} else {
		o.counters[string(jobs_succeeded_total)].Inc()
	}
	o.histograms[string(jobs_duration)].Observe(duration.Seconds())
}

func (o *observer) JobRetried() {
	o.gauges[string(jobs_queue_depth_total)].Inc()
	o.counters[string(jobs_retried_total)].Inc()
}

func (o *observer) JobDeadLettered() {
	o.counters[string(jobs_dead_lettered_total)].Inc()
}

func (o *observer) JobRecovered() {
	o.gauges[string(jobs_queue_depth_total)].Inc()
	o.counters[string(jobs_recovered_total)].Inc()
}

func (o *observer) JobScheduled() {
	o.counters[string(jobs_scheduled_total)].Inc()
}

func (o *observer) JobRateLimited() {
	o.counters[string(jobs_rate_limited_total)].Inc()
}
