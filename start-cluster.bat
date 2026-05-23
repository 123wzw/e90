@echo off
echo Starting 3-node Raft KV cluster...

echo.
echo Cleaning up old data...
rmdir /s /q data-node1 2>nul
rmdir /s /q data-node2 2>nul
rmdir /s /q data-node3 2>nul

echo.
echo Starting Node 1 (bootstrap, gRPC :50051, Raft :12000)...
start "Node1" cmd /k "go run server/main.go --node-id node1 --grpc-addr :50051 --raft-addr 127.0.0.1:12000 --data-dir data-node1 --bootstrap --peers node1=127.0.0.1:12000,node2=127.0.0.1:12001,node3=127.0.0.1:12002"

timeout /t 3 /nobreak >nul

echo.
echo Starting Node 2 (gRPC :50052, Raft :12001)...
start "Node2" cmd /k "go run server/main.go --node-id node2 --grpc-addr :50052 --raft-addr 127.0.0.1:12001 --data-dir data-node2"

echo.
echo Starting Node 3 (gRPC :50053, Raft :12002)...
start "Node3" cmd /k "go run server/main.go --node-id node3 --grpc-addr :50053 --raft-addr 127.0.0.1:12002 --data-dir data-node3"

echo.
echo Cluster starting!
echo Node 1 gRPC: :50051
echo Node 2 gRPC: :50052
echo Node 3 gRPC: :50053
echo.
echo Run client with: go run client/main.go --addr localhost:50051
pause
