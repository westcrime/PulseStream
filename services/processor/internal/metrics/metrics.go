package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	ProcessErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "pulsestream_process_errors_total",
		Help: "Errors encountered while processing events in processor service",
	})
)
