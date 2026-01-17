package raft

import (
	"fmt"
	"math/rand"
	"net/rpc"
	"os"
	"sync"
	"time"
)

type Server struct {
	mu sync.Mutex

	serverId int
	peerIds  []int

	cm       *ConsensusModule
	storage  Storage
	rpcProxy *RPCProxy

	rpcServer   chan<- CommitEntry
	peerClients map[int]*rpc.Client

	ready <-chan any
	quit  chan any
	wg    sync.WaitGroup
}

func NewServer(serverId int, peerIds []int, storage Storage, ready <-chan any, commitChan chan<- CommitEntry) *Server {
	s := new(Server)
	s.serverId = serverId
	s.peerIds = peerIds
	s.storage = storage
	s.ready = ready
	s.quit = make(chan any)
	s.rpcServer = commitChan
	s.peerClients = make(map[int]*rpc.Client)

	return s
}

func (s *Server) Call(id int, serverMethod string, args any, reply any) error {
	s.mu.Lock()
	peer := s.peerClients[id]
	s.mu.Unlock()

	if peer == nil {
		return fmt.Errorf("no rpc client for server %d", id)
	} else {
		return peer.Call(serverMethod, args, reply)
	}
}

type RPCProxy struct {
	cm *ConsensusModule
}

func (rpp *RPCProxy) RequestVote(args RequestVoteArgs, reply *RequestVoteReply) error {
	if len(os.Getenv("RAFT_UNRELIABLE_RPC")) > 0 {
		dice := rand.Intn(10)
		if dice == 9 {
			rpp.cm.dlog("RPCProxy: dropping RequestVote RPC")
			return fmt.Errorf("RPC failed")
		} else if dice == 8 {
			rpp.cm.dlog("RPCProxy: delaying RequestVote RPC")
			time.Sleep(75 * time.Millisecond)
		}
	} else {
		time.Sleep(time.Duration(1+rand.Intn(5)) * time.Millisecond)
	}
	return rpp.cm.RequestVote(args, reply)
}

func (rpp *RPCProxy) AppendEntries(args AppendEntriesArgs, reply *AppendEntriesReply) error {
	if len(os.Getenv("RAFT_UNRELIABLE_RPC")) > 0 {
		dice := rand.Intn(10)
		if dice == 9 {
			rpp.cm.dlog("RPCProxy: dropping AppendEntries RPC")
			return fmt.Errorf("RPC failed")
		} else if dice == 8 {
			rpp.cm.dlog("RPCProxy: delaying AppendEntries RPC")
			time.Sleep(75 * time.Millisecond)
		}
	} else {
		time.Sleep(time.Duration(1+rand.Intn(5)) * time.Millisecond)
	}
	return rpp.cm.AppendEntries(args, reply)
}
