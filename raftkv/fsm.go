package raftkv

import (
	"encoding/json"
	"io"
	"sync"

	"github.com/hashicorp/raft"
)

type CommandType string

const (
	CommandPut    CommandType = "put"
	CommandDelete CommandType = "delete"
)

type Command struct {
	Type  CommandType `json:"type"`
	Key   string      `json:"key"`
	Value []byte      `json:"value"`
}

type KVFSM struct {
	mu    sync.RWMutex
	store map[string][]byte
}

func NewKVFSM() *KVFSM {
	return &KVFSM{
		store: make(map[string][]byte),
	}
}

func (f *KVFSM) Apply(log *raft.Log) interface{} {
	var cmd Command
	if err := json.Unmarshal(log.Data, &cmd); err != nil {
		return err
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	switch cmd.Type {
	case CommandPut:
		f.store[cmd.Key] = cmd.Value
	case CommandDelete:
		delete(f.store, cmd.Key)
	}

	return nil
}

func (f *KVFSM) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()

	snapshot := make(map[string][]byte)
	for k, v := range f.store {
		snapshot[k] = v
	}

	return &fsmSnapshot{store: snapshot}, nil
}

func (f *KVFSM) Restore(snapshot io.ReadCloser) error {
	var store map[string][]byte
	if err := json.NewDecoder(snapshot).Decode(&store); err != nil {
		return err
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	f.store = store
	return snapshot.Close()
}

func (f *KVFSM) Get(key string) ([]byte, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	v, ok := f.store[key]
	return v, ok
}

type fsmSnapshot struct {
	store map[string][]byte
}

func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	err := func() error {
		if err := json.NewEncoder(sink).Encode(s.store); err != nil {
			return err
		}
		return sink.Close()
	}()

	if err != nil {
		sink.Cancel()
		return err
	}

	return nil
}

func (s *fsmSnapshot) Release() {}
