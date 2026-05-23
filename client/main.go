package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"strings"
	"time"

	pb "kvstore/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type KVClient struct {
	conn   *grpc.ClientConn
	client pb.KeyValueStoreClient
	addr   string
}

func NewKVClient(addr string) (*KVClient, error) {
	conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	return &KVClient{
		conn:   conn,
		client: pb.NewKeyValueStoreClient(conn),
		addr:   addr,
	}, nil
}

func (c *KVClient) Close() {
	c.conn.Close()
}

func (c *KVClient) reconnect(addr string) error {
	c.conn.Close()
	conn, err := grpc.Dial(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	c.conn = conn
	c.client = pb.NewKeyValueStoreClient(conn)
	c.addr = addr
	log.Printf("Reconnected to leader: %s", addr)
	return nil
}

func extractLeaderAddr(err error) (string, bool) {
	st, ok := status.FromError(err)
	if !ok {
		return "", false
	}
	if st.Code() != codes.FailedPrecondition {
		return "", false
	}
	msg := st.Message()
	if strings.Contains(msg, "not leader") {
		parts := strings.Split(msg, "current leader: ")
		if len(parts) == 2 {
			leaderAddr := strings.TrimSpace(parts[1])
			if leaderAddr != "" {
				host := strings.Split(leaderAddr, ":")[0]
				if host == "127.0.0.1" || host == "localhost" {
					return "localhost:50051", true
				}
			}
		}
	}
	return "", false
}

func (c *KVClient) Put(ctx context.Context, key string, value []byte) (*pb.PutResponse, error) {
	for {
		resp, err := c.client.Put(ctx, &pb.PutRequest{Key: key, Value: value})
		if err == nil {
			return resp, nil
		}
		if leaderAddr, ok := extractLeaderAddr(err); ok {
			if err := c.reconnect(leaderAddr); err != nil {
				return nil, err
			}
			continue
		}
		return nil, err
	}
}

func (c *KVClient) Get(ctx context.Context, key string) (*pb.GetResponse, error) {
	return c.client.Get(ctx, &pb.GetRequest{Key: key})
}

func (c *KVClient) Delete(ctx context.Context, key string) (*pb.DeleteResponse, error) {
	for {
		resp, err := c.client.Delete(ctx, &pb.DeleteRequest{Key: key})
		if err == nil {
			return resp, nil
		}
		if leaderAddr, ok := extractLeaderAddr(err); ok {
			if err := c.reconnect(leaderAddr); err != nil {
				return nil, err
			}
			continue
		}
		return nil, err
	}
}

func main() {
	addr := flag.String("addr", "localhost:50051", "the address to connect to")
	flag.Parse()

	client, err := NewKVClient(*addr)
	if err != nil {
		log.Fatalf("did not connect: %v", err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	fmt.Println("=== Raft KV Store Client ===")
	fmt.Printf("Connected to: %s\n", client.addr)
	fmt.Println()

	fmt.Println("1. Testing Put (key=hello, value=world)")
	putResp, err := client.Put(ctx, "hello", []byte("world"))
	if err != nil {
		log.Fatalf("could not put: %v", err)
	}
	fmt.Printf("   Put success: %v\n\n", putResp.GetSuccess())

	fmt.Println("2. Testing Get (key=hello)")
	getResp, err := client.Get(ctx, "hello")
	if err != nil {
		log.Fatalf("could not get: %v", err)
	}
	if getResp.GetFound() {
		fmt.Printf("   Found: value=%s\n\n", string(getResp.GetValue()))
	} else {
		fmt.Println("   Not found\n")
	}

	fmt.Println("3. Testing Get (key=nonexistent)")
	getResp2, err := client.Get(ctx, "nonexistent")
	if err != nil {
		log.Fatalf("could not get: %v", err)
	}
	if getResp2.GetFound() {
		fmt.Printf("   Found: value=%s\n\n", string(getResp2.GetValue()))
	} else {
		fmt.Println("   Not found (expected)\n")
	}

	fmt.Println("4. Testing Put (key=foo, value=bar)")
	putResp2, err := client.Put(ctx, "foo", []byte("bar"))
	if err != nil {
		log.Fatalf("could not put: %v", err)
	}
	fmt.Printf("   Put success: %v\n\n", putResp2.GetSuccess())

	fmt.Println("5. Testing Delete (key=hello)")
	delResp, err := client.Delete(ctx, "hello")
	if err != nil {
		log.Fatalf("could not delete: %v", err)
	}
	fmt.Printf("   Delete success: %v\n\n", delResp.GetSuccess())

	fmt.Println("6. Testing Get after Delete (key=hello)")
	getResp3, err := client.Get(ctx, "hello")
	if err != nil {
		log.Fatalf("could not get: %v", err)
	}
	if getResp3.GetFound() {
		fmt.Printf("   Found: value=%s\n\n", string(getResp3.GetValue()))
	} else {
		fmt.Println("   Not found (as expected)\n")
	}

	fmt.Println("7. Testing Get (key=foo) - should still exist")
	getResp4, err := client.Get(ctx, "foo")
	if err != nil {
		log.Fatalf("could not get: %v", err)
	}
	if getResp4.GetFound() {
		fmt.Printf("   Found: value=%s\n\n", string(getResp4.GetValue()))
	} else {
		fmt.Println("   Not found\n")
	}

	fmt.Println("=== All tests completed ===")
}
