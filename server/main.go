package main

import (
	"context"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"

	pb "kvstore/proto"
	"kvstore/raftkv"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type server struct {
	pb.UnimplementedKeyValueStoreServer
	raftKV *raftkv.RaftKV
	nodeID string
}

func newServer(raftKV *raftkv.RaftKV, nodeID string) *server {
	return &server{
		raftKV: raftKV,
		nodeID: nodeID,
	}
}

func (s *server) Put(ctx context.Context, req *pb.PutRequest) (*pb.PutResponse, error) {
	if !s.raftKV.IsLeader() {
		return nil, status.Errorf(codes.FailedPrecondition,
			"not leader, current leader: %s", s.raftKV.Leader())
	}

	if err := s.raftKV.Put(req.GetKey(), req.GetValue()); err != nil {
		log.Printf("Put failed: %v", err)
		return &pb.PutResponse{Success: false}, err
	}

	log.Printf("Put: key=%s, value=%s", req.GetKey(), string(req.GetValue()))
	return &pb.PutResponse{Success: true}, nil
}

func (s *server) Get(ctx context.Context, req *pb.GetRequest) (*pb.GetResponse, error) {
	value, found := s.raftKV.Get(req.GetKey())
	if found {
		log.Printf("Get: key=%s, found=true, value=%s", req.GetKey(), string(value))
	} else {
		log.Printf("Get: key=%s, found=false", req.GetKey())
	}
	return &pb.GetResponse{
		Value: value,
		Found: found,
	}, nil
}

func (s *server) Delete(ctx context.Context, req *pb.DeleteRequest) (*pb.DeleteResponse, error) {
	if !s.raftKV.IsLeader() {
		return nil, status.Errorf(codes.FailedPrecondition,
			"not leader, current leader: %s", s.raftKV.Leader())
	}

	_, found := s.raftKV.Get(req.GetKey())
	if !found {
		log.Printf("Delete: key=%s, success=false (not found)", req.GetKey())
		return &pb.DeleteResponse{Success: false}, nil
	}

	if err := s.raftKV.Delete(req.GetKey()); err != nil {
		log.Printf("Delete failed: %v", err)
		return &pb.DeleteResponse{Success: false}, err
	}

	log.Printf("Delete: key=%s, success=true", req.GetKey())
	return &pb.DeleteResponse{Success: true}, nil
}

func parsePeers(peersStr string) map[string]string {
	peers := make(map[string]string)
	if peersStr == "" {
		return peers
	}

	for _, p := range strings.Split(peersStr, ",") {
		parts := strings.SplitN(p, "=", 2)
		if len(parts) == 2 {
			peers[parts[0]] = parts[1]
		}
	}
	return peers
}

func main() {
	nodeID := flag.String("node-id", "node1", "Node ID")
	grpcAddr := flag.String("grpc-addr", ":50051", "gRPC listen address")
	raftAddr := flag.String("raft-addr", ":12000", "Raft listen address")
	dataDir := flag.String("data-dir", "data", "Data directory")
	bootstrap := flag.Bool("bootstrap", false, "Bootstrap cluster")
	peersStr := flag.String("peers", "", "Peers (node1=addr1,node2=addr2)")
	flag.Parse()

	peers := parsePeers(*peersStr)
	if *bootstrap {
		peers[*nodeID] = *raftAddr
	}

	log.Printf("Starting node %s...", *nodeID)
	log.Printf("  gRPC address: %s", *grpcAddr)
	log.Printf("  Raft address: %s", *raftAddr)
	log.Printf("  Data directory: %s", *dataDir)
	log.Printf("  Bootstrap: %v", *bootstrap)
	log.Printf("  Peers: %v", peers)

	raftKV, err := raftkv.NewRaftKV(&raftkv.Config{
		NodeID:    *nodeID,
		BindAddr:  *raftAddr,
		DataDir:   *dataDir,
		Bootstrap: *bootstrap,
		Peers:     peers,
	})
	if err != nil {
		log.Fatalf("failed to create Raft KV: %v", err)
	}
	defer raftKV.Shutdown()

	lis, err := net.Listen("tcp", *grpcAddr)
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}

	s := grpc.NewServer()
	pb.RegisterKeyValueStoreServer(s, newServer(raftKV, *nodeID))

	go func() {
		sigChan := make(chan os.Signal, 1)
		signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
		<-sigChan
		log.Println("Shutting down server...")
		raftKV.Shutdown()
		s.GracefulStop()
	}()

	go func() {
		log.Printf("Node %s state: %s", *nodeID, raftKV.State())
	}()

	log.Printf("gRPC server listening at %v", lis.Addr())
	if err := s.Serve(lis); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
}
