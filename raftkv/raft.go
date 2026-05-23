package raftkv

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"time"

	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb"
)

const (
	retainSnapshotCount = 2
	raftTimeout         = 10 * time.Second
)

type RaftKV struct {
	raft   *raft.Raft
	fsm    *KVFSM
	nodeID string
}

type Config struct {
	NodeID       string
	BindAddr     string
	DataDir      string
	Bootstrap    bool
	Peers        map[string]string
}

func NewRaftKV(cfg *Config) (*RaftKV, error) {
	fsm := NewKVFSM()

	config := raft.DefaultConfig()
	config.LocalID = raft.ServerID(cfg.NodeID)
	config.SnapshotThreshold = 100
	config.SnapshotInterval = 30 * time.Second

	addr, err := net.ResolveTCPAddr("tcp", cfg.BindAddr)
	if err != nil {
		return nil, err
	}

	transport, err := raft.NewTCPTransport(cfg.BindAddr, addr, 3, 10*time.Second, os.Stderr)
	if err != nil {
		return nil, err
	}

	if err := os.MkdirAll(cfg.DataDir, 0755); err != nil {
		return nil, err
	}

	logStore, err := raftboltdb.NewBoltStore(filepath.Join(cfg.DataDir, "raft-log.db"))
	if err != nil {
		return nil, err
	}

	stableStore, err := raftboltdb.NewBoltStore(filepath.Join(cfg.DataDir, "raft-stable.db"))
	if err != nil {
		return nil, err
	}

	snapshotStore, err := raft.NewFileSnapshotStore(cfg.DataDir, retainSnapshotCount, os.Stderr)
	if err != nil {
		return nil, err
	}

	raftNode, err := raft.NewRaft(config, fsm, logStore, stableStore, snapshotStore, transport)
	if err != nil {
		return nil, err
	}

	if cfg.Bootstrap {
		var servers []raft.Server
		for nodeID, addr := range cfg.Peers {
			servers = append(servers, raft.Server{
				ID:      raft.ServerID(nodeID),
				Address: raft.ServerAddress(addr),
			})
		}
		configuration := raft.Configuration{Servers: servers}
		raftNode.BootstrapCluster(configuration)
	}

	return &RaftKV{
		raft:   raftNode,
		fsm:    fsm,
		nodeID: cfg.NodeID,
	}, nil
}

func (r *RaftKV) Put(key string, value []byte) error {
	if r.raft.State() != raft.Leader {
		return fmt.Errorf("not leader")
	}

	cmd := Command{
		Type:  CommandPut,
		Key:   key,
		Value: value,
	}
	data, err := json.Marshal(cmd)
	if err != nil {
		return err
	}

	future := r.raft.Apply(data, raftTimeout)
	return future.Error()
}

func (r *RaftKV) Delete(key string) error {
	if r.raft.State() != raft.Leader {
		return fmt.Errorf("not leader")
	}

	cmd := Command{
		Type: CommandDelete,
		Key:  key,
	}
	data, err := json.Marshal(cmd)
	if err != nil {
		return err
	}

	future := r.raft.Apply(data, raftTimeout)
	return future.Error()
}

func (r *RaftKV) Get(key string) ([]byte, bool) {
	return r.fsm.Get(key)
}

func (r *RaftKV) IsLeader() bool {
	return r.raft.State() == raft.Leader
}

func (r *RaftKV) Leader() string {
	addr, _ := r.raft.LeaderWithID()
	return string(addr)
}

func (r *RaftKV) AddPeer(nodeID, addr string) error {
	future := r.raft.AddVoter(raft.ServerID(nodeID), raft.ServerAddress(addr), 0, 0)
	return future.Error()
}

func (r *RaftKV) RemovePeer(nodeID string) error {
	future := r.raft.RemoveServer(raft.ServerID(nodeID), 0, 0)
	return future.Error()
}

func (r *RaftKV) Shutdown() error {
	future := r.raft.Shutdown()
	return future.Error()
}

func (r *RaftKV) State() string {
	return r.raft.State().String()
}
