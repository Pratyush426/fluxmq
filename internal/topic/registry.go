// Package topic — topic registry and lifecycle management.
package topic

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/fluxmq/fluxmq/internal/storage"
)

// TopicMeta holds metadata for one topic, persisted to disk.
type TopicMeta struct {
	Name              string `json:"name"`
	NumPartitions     int    `json:"num_partitions"`
	ReplicationFactor int    `json:"replication_factor"`
}

// Partition holds the in-memory state for one partition, including its log.
type Partition struct {
	ID  int
	Log *storage.Log
}

// Topic is a named collection of partitions.
type Topic struct {
	Meta       TopicMeta
	Partitions []*Partition
}

// Registry holds all topics in memory and persists them to disk.
// Operations: CreateTopic, DeleteTopic, GetTopic, ListTopics.
type Registry struct {
	mu       sync.RWMutex
	topics   map[string]*Topic // topic name → Topic
	dataDir  string            // root data directory
	metaPath string            // path to topics.meta JSON file
}

// NewRegistry creates a Registry. dataDir is the broker's data root.
func NewRegistry(dataDir string) (*Registry, error) {
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return nil, fmt.Errorf("registry: mkdir %s: %w", dataDir, err)
	}
	r := &Registry{
		topics:   make(map[string]*Topic),
		dataDir:  dataDir,
		metaPath: filepath.Join(dataDir, "topics.meta"),
	}
	if err := r.load(); err != nil {
		return nil, err
	}
	return r, nil
}

// load reads topics.meta from disk and re-opens all partition logs.
// Called once at startup for crash recovery.
func (r *Registry) load() error {
	data, err := os.ReadFile(r.metaPath)
	if os.IsNotExist(err) {
		return nil // no topics yet — fresh start
	}
	if err != nil {
		return fmt.Errorf("registry: read meta: %w", err)
	}

	var metas []TopicMeta
	if err := json.Unmarshal(data, &metas); err != nil {
		return fmt.Errorf("registry: parse meta: %w", err)
	}

	for _, m := range metas {
		t, err := r.openTopic(m)
		if err != nil {
			return fmt.Errorf("registry: open topic %s: %w", m.Name, err)
		}
		r.topics[m.Name] = t
	}
	return nil
}

// openTopic opens the partition logs for an existing topic.
func (r *Registry) openTopic(m TopicMeta) (*Topic, error) {
	t := &Topic{Meta: m}
	for i := 0; i < m.NumPartitions; i++ {
		dir := r.partitionDir(m.Name, i)
		log, err := storage.OpenLog(dir, 0, 0) // 0 = use defaults
		if err != nil {
			return nil, fmt.Errorf("open partition %d log: %w", i, err)
		}
		t.Partitions = append(t.Partitions, &Partition{ID: i, Log: log})
	}
	return t, nil
}

func (r *Registry) partitionDir(topic string, partitionID int) string {
	return filepath.Join(r.dataDir, "topics", topic, fmt.Sprintf("partition_%d", partitionID))
}

// persist writes all topic metadata to disk atomically.
// Write to temp file → sync → rename (atomic on POSIX, best-effort on Windows).
func (r *Registry) persist() error {
	var metas []TopicMeta
	for _, t := range r.topics {
		metas = append(metas, t.Meta)
	}
	data, err := json.MarshalIndent(metas, "", "  ")
	if err != nil {
		return fmt.Errorf("registry: marshal meta: %w", err)
	}

	tmp := r.metaPath + ".tmp"
	if err := os.WriteFile(tmp, data, 0644); err != nil {
		return fmt.Errorf("registry: write tmp meta: %w", err)
	}
	if err := os.Rename(tmp, r.metaPath); err != nil {
		return fmt.Errorf("registry: rename meta: %w", err)
	}
	return nil
}

// CreateTopic creates a new topic with the given number of partitions.
// Returns ErrTopicExists if the topic already exists.
func (r *Registry) CreateTopic(name string, numPartitions, replicationFactor int) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.topics[name]; exists {
		return fmt.Errorf("topic %q already exists", name)
	}

	m := TopicMeta{
		Name:              name,
		NumPartitions:     numPartitions,
		ReplicationFactor: replicationFactor,
	}
	t, err := r.openTopic(m) // openTopic creates dirs via storage.OpenLog → os.MkdirAll
	if err != nil {
		return err
	}
	r.topics[name] = t
	return r.persist()
}

// DeleteTopic removes a topic from the registry and closes its logs.
// Data on disk is NOT deleted (operator responsibility). Returns error if not found.
func (r *Registry) DeleteTopic(name string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	t, exists := r.topics[name]
	if !exists {
		return fmt.Errorf("topic %q not found", name)
	}
	for _, p := range t.Partitions {
		_ = p.Log.Close()
	}
	delete(r.topics, name)
	return r.persist()
}

// GetTopic returns the Topic for the given name, or nil if not found.
func (r *Registry) GetTopic(name string) *Topic {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.topics[name]
}

// ListTopics returns metadata for all topics.
func (r *Registry) ListTopics() []TopicMeta {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]TopicMeta, 0, len(r.topics))
	for _, t := range r.topics {
		out = append(out, t.Meta)
	}
	return out
}

// GetPartition returns the Partition for the given topic and partition ID.
func (r *Registry) GetPartition(topicName string, partitionID int) (*Partition, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	t, ok := r.topics[topicName]
	if !ok {
		return nil, fmt.Errorf("topic %q not found", topicName)
	}
	if partitionID < 0 || partitionID >= len(t.Partitions) {
		return nil, fmt.Errorf("partition %d out of range for topic %q", partitionID, topicName)
	}
	return t.Partitions[partitionID], nil
}

// Close closes all partition logs in all topics.
func (r *Registry) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, t := range r.topics {
		for _, p := range t.Partitions {
			if err := p.Log.Close(); err != nil {
				return err
			}
		}
	}
	return nil
}
