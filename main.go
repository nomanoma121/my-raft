package main

import (
	"fmt"
	"log"
	"my-raft/raft"
	"time"
)

const numServers = 3

func main() {
	servers := make([]*raft.Server, numServers)
	commitChans := make([]chan raft.CommitEntry, numServers)
	ready := make(chan any)

	fmt.Println("Starting servers...")
	for i := 0; i < numServers; i++ {
		// 自分以外のpeerIds
		peers := []int{}
		for j := 0; j < numServers; j++ {
			if j != i {
				peers = append(peers, j)
			}
		}

		commitChans[i] = make(chan raft.CommitEntry)
		servers[i] = raft.NewServer(i, peers, ready, commitChans[i])
		servers[i].Serve()
		fmt.Printf("Server %d started\n", i)
	}

	fmt.Println("Connecting servers...")
	for i := 0; i < numServers; i++ {
		for j := 0; j < numServers; j++ {
			if i != j {
				servers[i].ConnectToPeer(j, servers[j].GetListenAddr())
			}
		}
	}

	close(ready)
	fmt.Println("All servers are ready")

	for i := 0; i < numServers; i++ {
		go func(id int) {
			for commit := range commitChans[id] {
				log.Printf("Server %d committed: %v", id, commit.Command)
			}
		}(i)
	}

	ticker := time.NewTicker(5 * time.Second)
	for {
		<-ticker.C
		for i := 0; i < numServers; i++ {
			fmt.Println("Submitting command to server", i)
			success := servers[i].Submit(fmt.Sprintf("command from server %d", i))
			if success {
				log.Printf("Server %d successfully submitted command", i)
			} else {
				log.Printf("Server %d failed to submit command", i)
			}
		}
	}
}
