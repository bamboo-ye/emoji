package metrics

import (
	"fmt"
	"strings"
	"sync/atomic"
	"time"
)

type Counters struct {
	CreateAccepted uint64
	CreateRejected uint64

	DeliveryOnline  uint64
	DeliveryOffline uint64
	DeliveryAcked   uint64

	WorkerSucceeded uint64
	WorkerFailed    uint64
	WorkerLatencyMS uint64
}

var global Counters

func IncCreateAccepted() {
	atomic.AddUint64(&global.CreateAccepted, 1)
}

func IncCreateRejected() {
	atomic.AddUint64(&global.CreateRejected, 1)
}

func IncDeliveryOnline() {
	atomic.AddUint64(&global.DeliveryOnline, 1)
}

func IncDeliveryOffline() {
	atomic.AddUint64(&global.DeliveryOffline, 1)
}

func IncDeliveryAcked() {
	atomic.AddUint64(&global.DeliveryAcked, 1)
}

func ObserveWorkerSuccess(latency time.Duration) {
	atomic.AddUint64(&global.WorkerSucceeded, 1)
	atomic.AddUint64(&global.WorkerLatencyMS, uint64(latency.Milliseconds()))
}

func IncWorkerFailed() {
	atomic.AddUint64(&global.WorkerFailed, 1)
}

func Snapshot() Counters {
	return Counters{
		CreateAccepted:  atomic.LoadUint64(&global.CreateAccepted),
		CreateRejected:  atomic.LoadUint64(&global.CreateRejected),
		DeliveryOnline:  atomic.LoadUint64(&global.DeliveryOnline),
		DeliveryOffline: atomic.LoadUint64(&global.DeliveryOffline),
		DeliveryAcked:   atomic.LoadUint64(&global.DeliveryAcked),
		WorkerSucceeded: atomic.LoadUint64(&global.WorkerSucceeded),
		WorkerFailed:    atomic.LoadUint64(&global.WorkerFailed),
		WorkerLatencyMS: atomic.LoadUint64(&global.WorkerLatencyMS),
	}
}

func FormatPrometheus(degradeLevel string, kafkaLag, pendingTasks, processingTasks int64) string {
	s := Snapshot()
	avgLatency := float64(0)
	if s.WorkerSucceeded > 0 {
		avgLatency = float64(s.WorkerLatencyMS) / float64(s.WorkerSucceeded)
	}

	var b strings.Builder
	writeMeta(&b, "meme_create_total", "Total create meme API requests by outcome.", "counter")
	writeCounter(&b, "meme_create_total", map[string]string{"result": "accepted"}, s.CreateAccepted)
	writeCounter(&b, "meme_create_total", map[string]string{"result": "rejected"}, s.CreateRejected)

	writeMeta(&b, "meme_delivery_total", "Total delivery events by result.", "counter")
	writeCounter(&b, "meme_delivery_total", map[string]string{"result": "online"}, s.DeliveryOnline)
	writeCounter(&b, "meme_delivery_total", map[string]string{"result": "offline"}, s.DeliveryOffline)
	writeCounter(&b, "meme_delivery_total", map[string]string{"result": "acked"}, s.DeliveryAcked)

	writeMeta(&b, "meme_worker_total", "Total worker generation events by result.", "counter")
	writeCounter(&b, "meme_worker_total", map[string]string{"result": "succeeded"}, s.WorkerSucceeded)
	writeCounter(&b, "meme_worker_total", map[string]string{"result": "failed"}, s.WorkerFailed)

	writeMeta(&b, "meme_worker_generation_latency_avg_ms", "Average worker generation latency in milliseconds for this process.", "gauge")
	writeGaugeFloat(&b, "meme_worker_generation_latency_avg_ms", nil, avgLatency)

	writeMeta(&b, "meme_degrade_state", "Current degrade state, represented as a labelled gauge.", "gauge")
	for _, level := range []string{"L0", "L1", "L2", "L3"} {
		value := float64(0)
		if level == degradeLevel {
			value = 1
		}
		writeGaugeFloat(&b, "meme_degrade_state", map[string]string{"level": level}, value)
	}

	writeMeta(&b, "meme_kafka_lag", "Kafka request topic lag for the worker consumer group.", "gauge")
	writeGaugeInt(&b, "meme_kafka_lag", nil, kafkaLag)
	writeMeta(&b, "meme_pending_tasks", "Pending meme tasks in MySQL.", "gauge")
	writeGaugeInt(&b, "meme_pending_tasks", nil, pendingTasks)
	writeMeta(&b, "meme_processing_tasks", "Processing meme tasks in MySQL.", "gauge")
	writeGaugeInt(&b, "meme_processing_tasks", nil, processingTasks)
	return b.String()
}

func FormatWorkerPrometheus() string {
	s := Snapshot()
	avgLatency := float64(0)
	if s.WorkerSucceeded > 0 {
		avgLatency = float64(s.WorkerLatencyMS) / float64(s.WorkerSucceeded)
	}

	var b strings.Builder
	writeMeta(&b, "meme_worker_total", "Total worker generation events by result.", "counter")
	writeCounter(&b, "meme_worker_total", map[string]string{"result": "succeeded"}, s.WorkerSucceeded)
	writeCounter(&b, "meme_worker_total", map[string]string{"result": "failed"}, s.WorkerFailed)
	writeMeta(&b, "meme_worker_generation_latency_avg_ms", "Average worker generation latency in milliseconds for this process.", "gauge")
	writeGaugeFloat(&b, "meme_worker_generation_latency_avg_ms", nil, avgLatency)
	return b.String()
}

func writeMeta(b *strings.Builder, name string, help string, metricType string) {
	fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, metricType)
}

func writeCounter(b *strings.Builder, name string, labels map[string]string, value uint64) {
	fmt.Fprintf(b, "%s%s %d\n", name, formatLabels(labels), value)
}

func writeGaugeInt(b *strings.Builder, name string, labels map[string]string, value int64) {
	fmt.Fprintf(b, "%s%s %d\n", name, formatLabels(labels), value)
}

func writeGaugeFloat(b *strings.Builder, name string, labels map[string]string, value float64) {
	fmt.Fprintf(b, "%s%s %.3f\n", name, formatLabels(labels), value)
}

func formatLabels(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	parts := make([]string, 0, len(labels))
	for key, value := range labels {
		parts = append(parts, fmt.Sprintf(`%s=%q`, key, value))
	}
	return "{" + strings.Join(parts, ",") + "}"
}
