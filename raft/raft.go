package raft

import (
	"fmt"
	"log"
	"math/rand"
	"os"
	"sync"
	"time"
)

const isDebug = false

var logMode = "normal"

func SetLogMode(mode string) {
	logMode = mode
}

type CommitEntry struct {
	Command any
	Index   int
	Term    int
}

type CMState int

const (
	Follower CMState = iota
	Candidate
	Leader
	Dead
)

func (s CMState) String() string {
	switch s {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	case Dead:
		return "Dead"
	default:
		return "Unknown"
	}
}

type LogEntry struct {
	Command any
	Term    int
}

type ConsensusModule struct {
	mu         sync.Mutex
	id         int
	peerIds    []int
	server     *Server
	storage    Storage
	commitChan chan<- CommitEntry
	logChan    chan<- string

	newCommitReadyChan   chan struct{}
	newCommitReadyChanWg sync.WaitGroup

	triggerAEChan chan struct{}

	currentTerm int
	votedFor    int
	log         []LogEntry

	commitIndex        int
	lastApplied        int
	state              CMState
	electionResetEvent time.Time

	nextIndex  map[int]int
	matchIndex map[int]int

	leaderId int
}

/*
		イメージ
	  Index:  0      1      2      3      4      5
	  Entry: [cmd1] [cmd2] [cmd3] [cmd4] [cmd5] [cmd6]
	  Term:   [1]    [1]    [1]    [2]    [2]    [3]
*/
type RequestVoteArgs struct {
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
}

func NewConsensusModule(id int, peerIds []int, server *Server, ready <-chan any, commitChan chan<- CommitEntry, logChan chan<- string) *ConsensusModule {
	cm := ConsensusModule{
		id:                 id,
		peerIds:            peerIds,
		server:             server,
		commitChan:         commitChan,
		logChan:            logChan,
		newCommitReadyChan: make(chan struct{}, 16),
		triggerAEChan:      make(chan struct{}, 1),
		state:              Follower,
		votedFor:           -1,
		commitIndex:        -1,
		lastApplied:        -1,
		leaderId:           -1,
		nextIndex:          make(map[int]int),
		matchIndex:         make(map[int]int),
	}

	go func() {
		<-ready

		cm.mu.Lock()
		cm.electionResetEvent = time.Now()
		cm.mu.Unlock()
		cm.runElectionTimer()
	}()

	cm.newCommitReadyChanWg.Add(1)
	go cm.commitChanSender()

	return &cm
}

func (cm *ConsensusModule) Report() (id int, term int, isLeader bool) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	return cm.id, cm.currentTerm, cm.state == Leader
}

func (cm *ConsensusModule) Submit(command any) (bool, int) {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	if cm.state == Leader {
		cm.log = append(cm.log, LogEntry{Command: command, Term: cm.currentTerm})
		cm.slog(Info, "Received command: %v (index=%d)", command, len(cm.log)-1)
		return true, -1
	}
	return false, cm.leaderId
}

func (cm *ConsensusModule) Stop() {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	cm.state = Dead
	close(cm.newCommitReadyChan)
}

// RPC
func (cm *ConsensusModule) RequestVote(args RequestVoteArgs, reply *RequestVoteReply) error {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if cm.state == Dead {
		return nil
	}

	lastLogIndex, lastLogTerm := cm.lastLogIndexAndTerm()

	if args.Term > cm.currentTerm {
		cm.becomeFollower(args.Term)
	}

	if cm.currentTerm == args.Term &&
		(cm.votedFor == -1 || cm.votedFor == args.CandidateId) &&
		(args.LastLogTerm > lastLogTerm ||
			(args.LastLogTerm == lastLogTerm && args.LastLogIndex >= lastLogIndex)) {
		reply.VoteGranted = true
		cm.votedFor = args.CandidateId
		cm.electionResetEvent = time.Now()
		cm.slog(Info, "Voted for %d in term %d", args.CandidateId, cm.currentTerm)
	} else {
		reply.VoteGranted = false
		cm.slog(Info, "Denied vote for %d in term %d", args.CandidateId, cm.currentTerm)
	}
	reply.Term = cm.currentTerm
	cm.slog(Debug, "... RequestVote reply: %+v", reply)
	return nil
}

// RPC
func (cm *ConsensusModule) AppendEntries(args AppendEntriesArgs, reply *AppendEntriesReply) error {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if cm.state == Dead {
		return nil
	}
	cm.slog(Debug, "AppendEntries: %+v", args)

	if args.Term > cm.currentTerm {
		cm.slog(Debug, "... term out of date in AppendEntries")
		cm.becomeFollower(args.Term)
	}

	reply.Success = false
	if args.Term == cm.currentTerm {
		if cm.state != Follower {
			cm.becomeFollower(args.Term)
		}
		if cm.leaderId != args.LeaderId {
			cm.slog(Info, "Recognized leader %d in term %d", args.LeaderId, cm.currentTerm)
		}
		cm.leaderId = args.LeaderId
		cm.electionResetEvent = time.Now()

		if args.PrevLogIndex == -1 ||
			(args.PrevLogIndex < len(cm.log) && args.PrevLogTerm == cm.log[args.PrevLogIndex].Term) {
			reply.Success = true

			logInsertIndex := args.PrevLogIndex + 1
			newEntriesIndex := 0

			for {
				if logInsertIndex >= len(cm.log) || newEntriesIndex >= len(args.Entries) {
					break
				}
				if cm.log[logInsertIndex].Term != args.Entries[newEntriesIndex].Term {
					break
				}
				logInsertIndex++
				newEntriesIndex++
			}

			if newEntriesIndex < len(args.Entries) {
				cm.slog(Debug, "... inserting entries %v from index %d", args.Entries[newEntriesIndex:], logInsertIndex)
				cm.log = append(cm.log[:logInsertIndex], args.Entries[newEntriesIndex:]...)
				cm.slog(Debug, "... log is now: %v", cm.log)
			}

			// Set commit index.
			if args.LeaderCommit > cm.commitIndex {
				// Leaderに合わせるが、自分が持っているログまで
				cm.commitIndex = min(args.LeaderCommit, len(cm.log)-1)
				cm.slog(Info, "Setting commitIndex=%d", cm.commitIndex)
				cm.newCommitReadyChan <- struct{}{}
			}
		}
	}

	reply.Term = cm.currentTerm
	cm.slog(Debug, "AppendEntries reply: %+v", *reply)
	return nil
}

type LogLevel int

const (
	Debug LogLevel = iota
	Info
)

func (cm *ConsensusModule) slog(level LogLevel, format string, args ...any) {
	if !isDebug && level == Debug {
		return
	}
	if logMode == "silent" {
		// Send to log channel if available
		format = fmt.Sprintf("[Node %d] ", cm.id) + format
		msg := fmt.Sprintf(format, args...)
		if cm.logChan != nil {
			select {
			case cm.logChan <- msg:
			default:
				// Drop if channel is full
			}
		}
		return
	}

	log.Printf(format, args...)
}

func (cm *ConsensusModule) runElectionTimer() {
	timeoutDuration := cm.electionTimeout()
	cm.mu.Lock()
	termStarted := cm.currentTerm
	cm.mu.Unlock()
	cm.slog(Debug, "election timer started for term %d", termStarted)

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		<-ticker.C

		cm.mu.Lock()
		if cm.state != Candidate && cm.state != Follower {
			cm.slog(Debug, "in election timer state=%s, bailing out", cm.state)
			cm.mu.Unlock()
			return
		}

		if termStarted != cm.currentTerm {
			cm.slog(Debug, "term changed from %d to %d, bailing out", termStarted, cm.currentTerm)
			cm.mu.Unlock()
			return
		}

		if elapsed := time.Since(cm.electionResetEvent); elapsed >= timeoutDuration {
			cm.slog(Info, "Election timeout, starting election")
			cm.startElection()
			cm.mu.Unlock()
			return
		}
		cm.mu.Unlock()
	}
}

func (cm *ConsensusModule) electionTimeout() time.Duration {
	if len(os.Getenv("RAFT_FORCE_MORE_REFLECTION")) > 0 && rand.Intn(3) == 0 {
		return time.Duration(150) * time.Millisecond
	} else {
		return time.Duration(150+rand.Intn(150)) * time.Millisecond
	}
}

func (cm *ConsensusModule) startElection() {
	cm.state = Candidate
	cm.currentTerm += 1
	savedCurrentTerm := cm.currentTerm // for文の途中で値が変わらないようにスナップショットとして保存
	cm.electionResetEvent = time.Now()
	cm.votedFor = cm.id
	cm.slog(Info, "Becomes Candidate for term %d", cm.currentTerm)

	votesReceived := 1

	for _, peerId := range cm.peerIds {
		go func() {
			cm.mu.Lock()
			savedLastLogIndex, savedLastLogTerm := cm.lastLogIndexAndTerm()
			cm.mu.Unlock()

			args := RequestVoteArgs{
				Term:         savedCurrentTerm,
				CandidateId:  cm.id,
				LastLogIndex: savedLastLogIndex,
				LastLogTerm:  savedLastLogTerm,
			}

			cm.slog(Debug, "sending RequestVote to %d: %+v", peerId, args)
			var reply RequestVoteReply
			if err := cm.server.Call(peerId, "ConsensusModule.RequestVote", args, &reply); err == nil {
				cm.mu.Lock()
				defer cm.mu.Unlock()
				cm.slog(Debug, "error calling RequestVote RPC to %d: %v", peerId, err)

				if cm.state != Candidate {
					cm.slog(Debug, "not Candidate anymore, bailing out")
					return
				}

				if reply.Term > savedCurrentTerm {
					cm.slog(Debug, "term out of date in RequestVote reply from %d: got %d, have %d", peerId, reply.Term, savedCurrentTerm)
					cm.becomeFollower(reply.Term)
					return
				} else if reply.Term == savedCurrentTerm {
					if reply.VoteGranted {
						votesReceived += 1
						if cm.state == Candidate && votesReceived > len(cm.peerIds)/2 {
							cm.slog(Info, "Wins election for term %d with %d votes", savedCurrentTerm, votesReceived)
							cm.startLeader()
							return
						}
					}
				}
			}
		}()
	}
}

func (cm *ConsensusModule) lastLogIndexAndTerm() (savedLastLogIndex int, savedLastLogTerm int) {
	if len(cm.log) > 0 {
		savedLastLogIndex = len(cm.log) - 1
		savedLastLogTerm = cm.log[savedLastLogIndex].Term
	} else {
		savedLastLogIndex = -1
		savedLastLogTerm = -1
	}

	return savedLastLogIndex, savedLastLogTerm
}

func (cm *ConsensusModule) leaderSendHeartbeats() {
	cm.mu.Lock()
	if cm.state != Leader {
		cm.mu.Unlock()
		return
	}
	savedCurrentTerm := cm.currentTerm
	cm.mu.Unlock()

	for _, peerId := range cm.peerIds {
		go func() {
			cm.mu.Lock()
			ni := cm.nextIndex[peerId]
			prevLogIndex := ni - 1
			prevLogTerm := -1
			if prevLogIndex >= 0 {
				prevLogTerm = cm.log[prevLogIndex].Term
			}
			entries := cm.log[ni:]

			args := AppendEntriesArgs{
				Term:         savedCurrentTerm,
				LeaderId:     cm.id,
				PrevLogIndex: prevLogIndex,
				PrevLogTerm:  prevLogTerm,
				Entries:      entries,
				LeaderCommit: cm.commitIndex,
			}
			cm.mu.Unlock()
			var reply AppendEntriesReply
			if err := cm.server.Call(peerId, "ConsensusModule.AppendEntries", args, &reply); err == nil {
				cm.mu.Lock()
				defer cm.mu.Unlock()
				cm.slog(Debug, "Call AppendEntries to %d got reply %+v", peerId, reply)

				if reply.Term > cm.currentTerm {
					cm.becomeFollower(reply.Term)
					return
				}

				if cm.state == Leader && reply.Term == savedCurrentTerm {
					if reply.Success {
						cm.nextIndex[peerId] = ni + len(entries) // 成功したら追加した分だけ進める
						cm.matchIndex[peerId] = cm.nextIndex[peerId] - 1

						savedCommitIndex := cm.commitIndex
						for i := cm.commitIndex + 1; i < len(cm.log); i++ {
							if cm.log[i].Term == cm.currentTerm {
								matchCount := 1
								for _, peerId := range cm.peerIds {
									if cm.matchIndex[peerId] >= i {
										matchCount += 1
									}
								}
								if matchCount > len(cm.peerIds)/2 {
									savedCommitIndex = i
								}
							}
						}

						if savedCommitIndex != cm.commitIndex {
							cm.commitIndex = savedCommitIndex
							cm.newCommitReadyChan <- struct{}{}
						}
					} else {
						cm.nextIndex[peerId] = ni - 1
					}
				}
			}
		}()
	}
}

func (cm *ConsensusModule) becomeFollower(term int) {
	cm.state = Follower
	cm.currentTerm = term
	cm.votedFor = -1
	cm.leaderId = -1
	cm.slog(Info, "Becomes Follower for term %d", cm.currentTerm)
	cm.electionResetEvent = time.Now()

	go cm.runElectionTimer()
}

func (cm *ConsensusModule) startLeader() {
	cm.state = Leader
	cm.leaderId = cm.id
	cm.slog(Info, "Becomes Leader for term %d", cm.currentTerm)

	// 初期化処理
	for _, peerId := range cm.peerIds {
		cm.nextIndex[peerId] = len(cm.log) // すべてのサーバーが自分と一致していると仮定しておく
		cm.matchIndex[peerId] = -1
	}

	go func() {
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()

		for {
			<-ticker.C
			cm.leaderSendHeartbeats()

			cm.mu.Lock()
			if cm.state != Leader {
				cm.mu.Unlock()
				return
			}
			cm.mu.Unlock()
		}
	}()
}

func (cm *ConsensusModule) commitChanSender() {
	for range cm.newCommitReadyChan {
		cm.mu.Lock()
		savedTerm := cm.currentTerm
		savedLastApplied := cm.lastApplied
		var entries []LogEntry
		if cm.commitIndex > cm.lastApplied {
			entries = cm.log[cm.lastApplied+1 : cm.commitIndex+1]
			cm.lastApplied = cm.commitIndex
		}
		cm.mu.Unlock()

		for i, entry := range entries {
			cm.commitChan <- CommitEntry{
				Command: entry.Command,
				Index:   savedLastApplied + 1 + i,
				Term:    savedTerm,
			}
		}
	}
}
