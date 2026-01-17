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
	mu            sync.RWMutex
	servers       []*raft.Server
	commitChans   []chan raft.CommitEntry
	ready         chan any
	numNodes      int
	eventChan     chan Event
	events        []Event
	maxEvents     int
	downUntil     map[int]time.Time
	nodeStates    map[int]NodeState
}

func NewManager(initialNodes int) *Manager {
	return &Manager{
		numNodes:   initialNodes,
		eventChan:  make(chan Event, 100),
		events:     make([]Event, 0, 100),
		maxEvents:  100,
		downUntil:  make(map[int]time.Time),
		nodeStates: make(map[int]NodeState),
	}
}

func (m *Manager) Start() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.servers != nil {
		return fmt.Errorf("cluster already running")
	}

	m.servers = make([]*raft.Server, m.numNodes)
	m.commitChans = make([]chan raft.CommitEntry, m.numNodes)
	m.ready = make(chan any)

	m.logEvent("Starting cluster with %d nodes", m.numNodes)

	for i := 0; i < m.numNodes; i++ {
		peers := []int{}
		for j := 0; j < m.numNodes; j++ {
			if j != i {
				peers = append(peers, j)
			}
		}

		m.commitChans[i] = make(chan raft.CommitEntry)
		m.servers[i] = raft.NewServer(i, peers, m.ready, m.commitChans[i])
		m.servers[i].Serve()

		m.nodeStates[i] = NodeState{
			ID:    i,
			State: "FOLLOWER",
			Term:  0,
		}
	}

	for i := 0; i < m.numNodes; i++ {
		for j := 0; j < m.numNodes; j++ {
			if i != j {
				m.servers[i].ConnectToPeer(j, m.servers[j].GetListenAddr())
			}
		}
	}

	close(m.ready)
	m.logEvent("All nodes connected and ready")

	for i := 0; i < m.numNodes; i++ {
		go m.commitListener(i)
	}

	return nil
}

func (m *Manager) Shutdown() {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.servers == nil {
		return
	}

	m.logEvent("Shutting down cluster")

	for i := 0; i < m.numNodes; i++ {
		if m.servers[i] != nil {
			m.servers[i].Shutdown()
			close(m.commitChans[i])
		}
	}

	m.servers = nil
	m.commitChans = nil
}

func (m *Manager) Restart() error {
	m.Shutdown()
	time.Sleep(100 * time.Millisecond)
	return m.Start()
}

func (m *Manager) AddNode() error {
	m.mu.Lock()
	m.numNodes++
	m.mu.Unlock()

	return m.Restart()
}

func (m *Manager) RemoveNode(nodeID int) error {
	m.mu.Lock()
	if nodeID < 0 || nodeID >= m.numNodes {
		m.mu.Unlock()
		return fmt.Errorf("invalid node ID: %d", nodeID)
	}
	m.numNodes--
	m.mu.Unlock()

	return m.Restart()
}

func (m *Manager) DownNode(nodeID int, durationMs int) error {
	m.mu.RLock()
	if nodeID < 0 || nodeID >= m.numNodes || m.servers[nodeID] == nil {
		m.mu.RUnlock()
		return fmt.Errorf("invalid node ID: %d", nodeID)
	}
	m.mu.RUnlock()

	m.mu.Lock()
	m.downUntil[nodeID] = time.Now().Add(time.Duration(durationMs) * time.Millisecond)
	m.mu.Unlock()

	m.servers[nodeID].DisconnectAll()
	m.logEvent("Node %d down for %dms", nodeID, durationMs)

	go func() {
		time.Sleep(time.Duration(durationMs) * time.Millisecond)
		m.mu.Lock()
		delete(m.downUntil, nodeID)
		m.mu.Unlock()

		// 再接続
		m.mu.RLock()
		defer m.mu.RUnlock()
		for j := 0; j < m.numNodes; j++ {
			if j != nodeID && m.servers[nodeID] != nil && m.servers[j] != nil {
				m.servers[nodeID].ConnectToPeer(j, m.servers[j].GetListenAddr())
			}
		}
		m.logEvent("Node %d recovered", nodeID)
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
	defer m.mu.RUnlock()

	states := make([]NodeState, 0, m.numNodes)
	for i := 0; i < m.numNodes; i++ {
		if m.servers[i] == nil {
			continue
		}

		_, downUntil := m.downUntil[i]
		if downUntil && time.Now().Before(m.downUntil[i]) {
			states = append(states, NodeState{
				ID:    i,
				State: "DOWN",
			})
			continue
		}

		id, term, isLeader := m.servers[i].Report()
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

func (m *Manager) logEvent(format string, args ...any) {
	event := Event{
		Timestamp: time.Now(),
		Message:   fmt.Sprintf(format, args...),
	}

	m.events = append(m.events, event)
	if len(m.events) > m.maxEvents {
		m.events = m.events[1:]
	}

	select {
	case m.eventChan <- event:
	default:
	}
}

func (m *Manager) commitListener(nodeID int) {
	for commit := range m.commitChans[nodeID] {
		m.logEvent("Node %d committed: %v (index=%d, term=%d)", nodeID, commit.Command, commit.Index, commit.Term)
	}
}

func (m *Manager) GetNumNodes() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.numNodes
}
