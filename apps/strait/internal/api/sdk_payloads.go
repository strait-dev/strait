package api

import (
	"encoding/json"
	"math"
	"strconv"
	"time"

	"strait/internal/domain"
)

func apiRunPubSubChannel(runID string) string {
	return domain.RunStreamChannel(runID)
}

type sdkResourceSampleData struct {
	MemoryMB      float64 `json:"memory_mb"`
	MemoryPercent float64 `json:"memory_percent"`
	CPUPercent    float64 `json:"cpu_percent"`
}

type sdkOOMRiskData struct {
	MemoryMB      float64 `json:"memory_mb"`
	MemoryLimitMB float64 `json:"memory_limit_mb"`
	UsagePercent  float64 `json:"usage_percent"`
}

type sdkRunEventPayload struct {
	Type      string          `json:"type"`
	EventType string          `json:"event_type"`
	RunID     string          `json:"run_id"`
	Level     string          `json:"level"`
	Message   string          `json:"message"`
	Data      json.RawMessage `json:"data"`
	Timestamp time.Time       `json:"timestamp"`
}

type sdkProgressData struct {
	Percent    float64 `json:"percent"`
	Step       string  `json:"step,omitempty"`
	ETASeconds int     `json:"eta_seconds,omitempty"`
}

type sdkProgressEventPayload struct {
	Type      string          `json:"type"`
	EventType string          `json:"event_type"`
	RunID     string          `json:"run_id"`
	Level     string          `json:"level"`
	Message   string          `json:"message"`
	Data      sdkProgressData `json:"data"`
	Timestamp time.Time       `json:"timestamp"`
}

type sdkStreamChunkPayload struct {
	Type      string    `json:"type"`
	Chunk     string    `json:"chunk"`
	StreamID  string    `json:"stream_id"`
	Done      bool      `json:"done"`
	Timestamp time.Time `json:"timestamp"`
}

func marshalSDKStreamChunkPayload(chunk, streamID string, done bool, timestamp time.Time) ([]byte, error) {
	return json.Marshal(sdkStreamChunkPayload{
		Type:      "stream_chunk",
		Chunk:     chunk,
		StreamID:  streamID,
		Done:      done,
		Timestamp: timestamp,
	})
}

func marshalSDKResourceSampleData(memoryMB, memoryPercent, cpuPercent float64) ([]byte, error) {
	payload := sdkResourceSampleData{
		MemoryMB:      memoryMB,
		MemoryPercent: memoryPercent,
		CPUPercent:    cpuPercent,
	}
	if !isFiniteJSONFloat(memoryMB) || !isFiniteJSONFloat(memoryPercent) || !isFiniteJSONFloat(cpuPercent) {
		return json.Marshal(payload)
	}

	out := make([]byte, 0, 80)
	out = append(out, `{"memory_mb":`...)
	out = strconv.AppendFloat(out, memoryMB, 'f', -1, 64)
	out = append(out, `,"memory_percent":`...)
	out = strconv.AppendFloat(out, memoryPercent, 'f', -1, 64)
	out = append(out, `,"cpu_percent":`...)
	out = strconv.AppendFloat(out, cpuPercent, 'f', -1, 64)
	out = append(out, '}')
	return out, nil
}

func marshalSDKOOMRiskData(memoryMB, memoryLimitMB float64) ([]byte, error) {
	usagePercent := memoryMB / memoryLimitMB * 100
	payload := sdkOOMRiskData{
		MemoryMB:      memoryMB,
		MemoryLimitMB: memoryLimitMB,
		UsagePercent:  usagePercent,
	}
	if !isFiniteJSONFloat(memoryMB) ||
		!isFiniteJSONFloat(memoryLimitMB) ||
		!isFiniteJSONFloat(usagePercent) {
		return json.Marshal(payload)
	}

	out := make([]byte, 0, 88)
	out = append(out, `{"memory_mb":`...)
	out = strconv.AppendFloat(out, memoryMB, 'f', -1, 64)
	out = append(out, `,"memory_limit_mb":`...)
	out = strconv.AppendFloat(out, memoryLimitMB, 'f', -1, 64)
	out = append(out, `,"usage_percent":`...)
	out = strconv.AppendFloat(out, usagePercent, 'f', -1, 64)
	out = append(out, '}')
	return out, nil
}

func marshalSDKRunEventPayload(
	eventType domain.EventType,
	runID, level, message string,
	data json.RawMessage,
	timestamp time.Time,
) ([]byte, error) {
	return json.Marshal(sdkRunEventPayload{
		Type:      "event",
		EventType: string(eventType),
		RunID:     runID,
		Level:     level,
		Message:   message,
		Data:      data,
		Timestamp: timestamp,
	})
}

func marshalSDKProgressData(percent float64, step string, etaSeconds int) ([]byte, error) {
	return json.Marshal(sdkProgressData{
		Percent:    percent,
		Step:       step,
		ETASeconds: etaSeconds,
	})
}

func isFiniteJSONFloat(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
}

func marshalSDKProgressEventPayload(
	runID, message string,
	percent float64,
	step string,
	etaSeconds int,
	timestamp time.Time,
) ([]byte, error) {
	return json.Marshal(sdkProgressEventPayload{
		Type:      "event",
		EventType: string(domain.EventProgress),
		RunID:     runID,
		Level:     "info",
		Message:   message,
		Data: sdkProgressData{
			Percent:    percent,
			Step:       step,
			ETASeconds: etaSeconds,
		},
		Timestamp: timestamp,
	})
}
