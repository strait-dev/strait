package api

import (
	"encoding/json"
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

type sdkStreamChunkPayload struct {
	Type      string    `json:"type"`
	Chunk     string    `json:"chunk"`
	StreamID  string    `json:"stream_id"`
	Done      bool      `json:"done"`
	Timestamp time.Time `json:"timestamp"`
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
	return json.Marshal(sdkResourceSampleData{
		MemoryMB:      memoryMB,
		MemoryPercent: memoryPercent,
		CPUPercent:    cpuPercent,
	})
}

func marshalSDKOOMRiskData(memoryMB, memoryLimitMB float64) ([]byte, error) {
	return json.Marshal(sdkOOMRiskData{
		MemoryMB:      memoryMB,
		MemoryLimitMB: memoryLimitMB,
		UsagePercent:  memoryMB / memoryLimitMB * 100,
	})
}

func marshalSDKRunEventPayload(
	eventType domain.EventType,
	runID, level, message string,
	data json.RawMessage,
	timestamp time.Time,
) ([]byte, error) {
	return json.Marshal(sdkRunEventPayload{
		Type:      fieldEvent,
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

func marshalSDKProgressEventPayload(
	runID, message string,
	percent float64,
	step string,
	etaSeconds int,
	timestamp time.Time,
) ([]byte, error) {
	return json.Marshal(sdkProgressEventPayload{
		Type:      fieldEvent,
		EventType: string(domain.EventProgress),
		RunID:     runID,
		Level:     wordInfo,
		Message:   message,
		Data: sdkProgressData{
			Percent:    percent,
			Step:       step,
			ETASeconds: etaSeconds,
		},
		Timestamp: timestamp,
	})
}
