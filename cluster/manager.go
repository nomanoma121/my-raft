package cluster

import (
	"fmt"
	"my-raft/raft"
	"sync"
	"time"
)

type NodeState struct {
	ID          int
	State       string // "FOLLOWER", "CANDIDATE", "LEADER", "DOWN"
	Term        int
	CommitIndex int
}

type Event struct {
	Timestamp time.Time
	Message   string
}

type Manager struct {
	mu          sync.RWMutex
	servers     []*raft.Server
	commitChans []chan raft.CommitEntry
	logChans    []chan string
	ready       chan any
	numNodes    int
	eventChan   chan Event
	events      []Event
	maxEvents   int
	downUntil   map[int]time.Time
	logQueue    chan Event
	logQuit     chan struct{}
}

func NewManager(initialNodes int) *Manager {
	m := &Manager{
		numNodes:  initialNodes,
		eventChan: make(chan Event, 100),
		events:    make([]Event, 0, 100),
		maxEvents: 100,
		downUntil: make(map[int]time.Time),
		logQueue:  make(chan Event, 100),
		logQuit:   make(chan struct{}),
	}
	go m.logProcessor()
	return m
}

func (m *Manager) Start() error {
	m.mu.Lock()
	if m.servers != nil {
		m.mu.Unlock()
		return fmt.Errorf("cluster already running")
	}

	m.servers = make([]*raft.Server, m.numNodes)
	m.commitChans = make([]chan raft.CommitEntry, m.numNodes)
	m.logChans = make([]chan string, m.numNodes)
	m.ready = make(chan any)
	m.downUntil = make(map[int]time.Time)
	numNodes := m.numNodes
	m.mu.Unlock()

	for i := 0; i < numNodes; i++ {
		peers := []int{}
		for j := 0; j < numNodes; j++ {
			if j != i {
				peers = append(peers, j)
			}
		}

		m.commitChans[i] = make(chan raft.CommitEntry)
		m.logChans[i] = make(chan string, 50)
		m.servers[i] = raft.NewServer(i, peers, m.ready, m.commitChans[i], m.logChans[i])
		m.servers[i].Serve()
	}

	for i := 0; i < numNodes; i++ {
		for j := 0; j < numNodes; j++ {
			if i != j {
				m.servers[i].ConnectToPeer(j, m.servers[j].GetListenAddr())
			}
		}
	}

	close(m.ready)

	for i := 0; i < numNodes; i++ {
		go m.commitListener(i)
		go m.raftLogListener(i)
	}

	m.logEvent("Starting cluster with %d nodes", numNodes)
	m.logEvent("All nodes connected and ready")

	return nil
}

func (m *Manager) Shutdown() {
	m.mu.Lock()

	if m.servers == nil {
		m.mu.Unlock()
		return
	}

	servers := m.servers
	commitChans := m.commitChans
	logChans := m.logChans
	m.servers = nil
	m.commitChans = nil
	m.logChans = nil
	m.mu.Unlock()

	// First, disconnect all peer connections to break the deadlock
	for i := 0; i < len(servers); i++ {
		if servers[i] != nil {
			servers[i].DisconnectAll()
		}
	}

	// Now shutdown servers (ServeConn will return after connections are closed)
	for i := 0; i < len(servers); i++ {
		if servers[i] != nil {
			servers[i].Shutdown()
		}
	}

	for i := 0; i < len(commitChans); i++ {
		if commitChans[i] != nil {
			close(commitChans[i])
		}
	}

	for i := 0; i < len(logChans); i++ {
		if logChans[i] != nil {
			close(logChans[i])
		}
	}

	m.logEvent("Cluster shutdown")
}

func (m *Manager) Close() {
	close(m.logQuit)
}

func (m *Manager) Restart() error {
	m.logEvent("Restarting cluster...")
	m.Shutdown()
	time.Sleep(1000 * time.Millisecond)

	err := m.Start()
	if err != nil {
		m.logEvent("Restart failed: %v", err)
		return err
	}

	m.logEvent("Cluster restarted successfully")
	return nil
}

func (m *Manager) AddNode() error {
	m.mu.Lock()
	m.numNodes++
	newNum := m.numNodes
	m.mu.Unlock()

	m.logEvent("Adding node (total will be %d)", newNum)
	return m.Restart()
}

func (m *Manager) RemoveNode(nodeID int) error {
	m.mu.Lock()
	if nodeID < 0 || nodeID >= m.numNodes {
		m.mu.Unlock()
		return fmt.Errorf("invalid node ID: %d", nodeID)
	}

	newNum := m.numNodes - 1
	m.numNodes = newNum
	m.mu.Unlock()

	m.logEvent("Removing node %d (total will be %d)", nodeID, newNum)
	return m.Restart()
}

func (m *Manager) DownNode(nodeID int, durationMs int) error {
	m.mu.Lock()
	if m.servers == nil || nodeID < 0 || nodeID >= len(m.servers) || m.servers[nodeID] == nil {
		m.mu.Unlock()
		return fmt.Errorf("invalid node ID: %d", nodeID)
	}
	m.downUntil[nodeID] = time.Now().Add(time.Duration(durationMs) * time.Millisecond)
	server := m.servers[nodeID]
	m.mu.Unlock()

	server.DisconnectAll()
	m.logEvent("Node %d disconnected for %dms", nodeID, durationMs)

	go func() {
		time.Sleep(time.Duration(durationMs) * time.Millisecond)

		m.mu.Lock()
		delete(m.downUntil, nodeID)
		if m.servers == nil || nodeID >= len(m.servers) || m.servers[nodeID] == nil {
			m.mu.Unlock()
			return
		}
		numNodes := len(m.servers)
		m.mu.Unlock()

		for j := 0; j < numNodes; j++ {
			if j != nodeID {
				m.mu.RLock()
				if m.servers != nil && j < len(m.servers) && m.servers[j] != nil {
					addr := m.servers[j].GetListenAddr()
					m.mu.RUnlock()
					m.servers[nodeID].ConnectToPeer(j, addr)
				} else {
					m.mu.RUnlock()
				}
			}
		}
		m.logEvent("Node %d reconnected", nodeID)
	}()

	return nil
}

func (m *Manager) Submit(command string) error {
	m.mu.RLock()
	if m.servers == nil {
		m.mu.RUnlock()
		return fmt.Errorf("cluster not running")
	}

	leaderId := 0
	servers := m.servers
	m.mu.RUnlock()

	for {
		ok, nextLeader, _ := servers[leaderId].Submit(command)
		if ok {
			m.logEvent("Command submitted to leader %d: %s", leaderId, command)
			return nil
		}
		if nextLeader == -1 {
			return fmt.Errorf("no leader available")
		}
		leaderId = nextLeader
	}
}

func (m *Manager) GetNodeStates() []NodeState {
	m.mu.RLock()

	if m.servers == nil {
		m.mu.RUnlock()
		return []NodeState{}
	}

	numNodes := m.numNodes
	serversCopy := make([]*raft.Server, numNodes)
	copy(serversCopy, m.servers)
	downUntilCopy := make(map[int]time.Time)
	for k, v := range m.downUntil {
		downUntilCopy[k] = v
	}
	m.mu.RUnlock()

	states := make([]NodeState, 0, numNodes)
	for i := 0; i < numNodes; i++ {
		if serversCopy[i] == nil {
			continue
		}

		until, isDown := downUntilCopy[i]
		if isDown && time.Now().Before(until) {
			states = append(states, NodeState{
				ID:    i,
				State: "DOWN",
			})
			continue
		}

		id, term, isLeader := serversCopy[i].Report()
		state := "FOLLOWER"
		if isLeader {
			state = "LEADER"
		}

		states = append(states, NodeState{
			ID:    id,
			State: state,
			Term:  term,
		})
	}

	return states
}

func (m *Manager) GetEvents() []Event {
	m.mu.RLock()
	defer m.mu.RUnlock()

	events := make([]Event, len(m.events))
	copy(events, m.events)
	return events
}

func (m *Manager) EventChannel() <-chan Event {
	return m.eventChan
}

func (m *Manager) logProcessor() {
	for {
		select {
		case event := <-m.logQueue:
			m.mu.Lock()
			m.events = append(m.events, event)
			if len(m.events) > m.maxEvents {
				m.events = m.events[1:]
			}
			m.mu.Unlock()

			select {
			case m.eventChan <- event:
			default:
			}
		case <-m.logQuit:
			return
		}
	}
}

func (m *Manager) logEvent(format string, args ...any) {
	event := Event{
		Timestamp: time.Now(),
		Message:   fmt.Sprintf(format, args...),
	}

	select {
	case m.logQueue <- event:
	default:
		// Drop event if queue is full
	}
}

func (m *Manager) commitListener(nodeID int) {
	for commit := range m.commitChans[nodeID] {
		m.logEvent("Node %d committed: %v (index=%d, term=%d)", nodeID, commit.Command, commit.Index, commit.Term)
	}
}

func (m *Manager) raftLogListener(nodeID int) {
	for msg := range m.logChans[nodeID] {
		m.logEvent("%s", msg)
	}
}

func (m *Manager) GetNumNodes() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.numNodes
}
