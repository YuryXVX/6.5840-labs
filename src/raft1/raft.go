package raft

// The file ../raftapi/raftapi.go defines the interface that raft must
// expose to servers (or the tester), but see comments below for each
// of these functions for more details.
//
// In addition,  Make() creates a new raft peer that implements the
// raft interface.

import (
	//	"bytes"

	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	//	"6.5840/labgob"

	"6.5840/labrpc"
	"6.5840/raftapi"
	tester "6.5840/tester1"
)

type LogEntry struct {
	Term    int
	Command interface{}
}

type RequestVoteArgs struct {
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

// example RequestVote RPC reply structure.
// field names must start with capital letters!
type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         int
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool

	// для быстрого отката nextIndex (conflict optimization)
	ConflictIndex int
	ConflictTerm  int
}

type State = int

const (
	Leader State = iota
	Follower
	Candidate
)

// A Go object implementing a single Raft peer.
type Raft struct {
	mu        sync.Mutex          // Lock to protect shared access to this peer's state
	peers     []*labrpc.ClientEnd // RPC end points of all peers
	persister *tester.Persister   // Object to hold this peer's persisted state
	me        int                 // this peer's index into peers[]

	// Persistent state on all servers:
	currentTerm int
	votedFor    int
	log         []LogEntry

	// Volatile state on all servers:
	commitIndex int
	lastApplied int

	// Volatile state on leaders
	nextIndex  []int
	matchIndex []int

	// states
	// Your data here (3A, 3B, 3C).
	// Look at the paper's Figure 2 for a description of what
	// state a Raft server must maintain.
	state State
	dead  int32 // 1 = dead, 0 = life

	killCh         chan struct{}
	resetTimeoutCh chan struct{}
	applyNotifyCh  chan struct{}
	stopCh         chan struct{}
	applyCond      sync.Cond
	applyChan      chan raftapi.ApplyMsg
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	return rf.currentTerm, rf.state == Leader
}

func (r *Raft) lastLogIndex() int {
	return len(r.log) - 1
}

func (r *Raft) lastLogTerm() int {
	return r.log[r.lastLogIndex()].Term
}

// save Raft's persistent state to stable storage,
// where it can later be retrieved after a crash and restart.
// see paper's Figure 2 for a description of what should be persistent.
// before you've implemented snapshots, you should pass nil as the
// second argument to persister.Save().
// after you've implemented snapshots, pass the current snapshot
// (or nil if there's not yet a snapshot).
func (rf *Raft) persist() {
	// Your code here (3C).
	// Example:
	// w := new(bytes.Buffer)
	// e := labgob.NewEncoder(w)
	// e.Encode(rf.xxx)
	// e.Encode(rf.yyy)
	// raftstate := w.Bytes()
	// rf.persister.Save(raftstate, nil)
}

// restore previously persisted state.
func (rf *Raft) readPersist(data []byte) {
	if data == nil || len(data) < 1 { // bootstrap without any state?
		return
	}
	// Your code here (3C).
	// Example:
	// r := bytes.NewBuffer(data)
	// d := labgob.NewDecoder(r)
	// var xxx
	// var yyy
	// if d.Decode(&xxx) != nil ||
	//    d.Decode(&yyy) != nil {
	//   error...
	// } else {
	//   rf.xxx = xxx
	//   rf.yyy = yyy
	// }
}

// how many bytes in Raft's persisted log?
func (rf *Raft) PersistBytes() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.persister.RaftStateSize()
}

// the service says it has created a snapshot that has
// all info up to and including index. this means the
// service no longer needs the log through (and including)
// that index. Raft should now trim its log as much as possible.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// Your code here (3D).

}

// example RequestVote RPC arguments structure.
// field names must start with capital letters!

// example RequestVote RPC handler.
func (r *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	r.mu.Lock()
	defer r.mu.Unlock()

	reply.Term = r.currentTerm
	reply.VoteGranted = false

	if args.Term < r.currentTerm {
		return
	}

	if args.Term > r.currentTerm {
		r.becomeFollowerLocked(args.Term)
	}

	canVote := r.votedFor == -1 || r.votedFor == args.CandidateId

	myLastLogIndex := r.lastLogIndex()
	myLastTerm := r.lastLogTerm()

	logIsUpToDate := args.LastLogTerm > myLastTerm || (args.LastLogTerm == myLastTerm && args.LastLogIndex >= myLastLogIndex)

	if canVote && logIsUpToDate {
		reply.VoteGranted = true
		r.votedFor = args.CandidateId
		r.resetElectionTimer()
	}
}

func (rf *Raft) resetElectionTimer() {
	select {
	case rf.resetTimeoutCh <- struct{}{}:
	default:
	}
}

// example code to send a RequestVote RPC to a server.
// server is the index of the target server in rf.peers[].
// expects RPC arguments in args.
// fills in *reply with RPC reply, so caller should
// pass &reply.
// the types of the args and reply passed to Call() must be
// the same as the types of the arguments declared in the
// handler function (including whether they are pointers).
//
// The labrpc package simulates a lossy network, in which servers
// may be unreachable, and in which requests and replies may be lost.
// Call() sends a request and waits for a reply. If a reply arrives
// within a timeout interval, Call() returns true; otherwise
// Call() returns false. Thus Call() may not return for a while.
// A false return can be caused by a dead server, a live server that
// can't be reached, a lost request, or a lost reply.
//
// Call() is guaranteed to return (perhaps after a delay) *except* if the
// handler function on the server side does not return.  Thus there
// is no need to implement your own timeouts around Call().
//
// look at the comments in ../labrpc/labrpc.go for more details.
//
// if you're having trouble getting RPC to work, check that you've
// capitalized all field names in structs passed over RPC, and
// that the caller passes the address of the reply struct with &, not
// the struct itself.

// the service using Raft (e.g. a k/v server) wants to start
// agreement on the next command to be appended to Raft's log. if this
// server isn't the leader, returns false. otherwise start the
// agreement and return immediately. there is no guarantee that this
// command will ever be committed to the Raft log, since the leader
// may fail or lose an election.
//
// the first return value is the index that the command will appear at
// if it's ever committed. the second return value is the current
// term. the third return value is true if this server believes it is
// the leader.
func (rf *Raft) Start(command interface{}) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	term := rf.currentTerm
	isLeader := rf.state == Leader

	if !isLeader {
		return -1, -1, false
	}

	rf.log = append(rf.log, LogEntry{Term: term, Command: command})
	rf.matchIndex[rf.me] = rf.lastLogIndex()
	rf.nextIndex[rf.me] = rf.lastLogIndex() + 1

	rf.broadcastHeartbeatLocked()

	return rf.lastLogIndex(), term, isLeader
}

func randomElectionTimeout() time.Duration {
	return time.Duration(300+rand.Intn(200)) * time.Millisecond
}

func (r *Raft) startElectionLocked() {
	if r.state == Leader {
		return
	}

	r.state = Candidate
	r.votedFor = r.me
	r.currentTerm++
	term := r.currentTerm

	lastLogIndex := r.lastLogIndex()
	lastLogTerm := r.lastLogTerm()

	args := RequestVoteArgs{
		Term:         term,
		CandidateId:  r.me,
		LastLogIndex: lastLogIndex,
		LastLogTerm:  lastLogTerm,
	}
	r.resetElectionTimer()

	vote := 1

	for i := range r.peers {
		if i == r.me {
			continue
		}

		go r.sendRequestElectionVote(&args, &vote, i)
	}
}

func (r *Raft) becomeFollowerLocked(term int) {
	r.currentTerm = term
	r.state = Follower
	r.votedFor = -1
}

func (r *Raft) becomeLeaderLocked() {
	r.state = Leader
	r.votedFor = -1

	r.nextIndex = make([]int, len(r.peers))
	r.matchIndex = make([]int, len(r.peers))

	nextIndex := r.lastLogIndex() + 1

	for i := range r.peers {
		r.nextIndex[i] = nextIndex
		r.matchIndex[i] = 0
	}

	r.broadcastHeartbeatLocked()
}

func (r *Raft) broadcastHeartbeatLocked() {
	term := r.currentTerm

	for i, peer := range r.peers {
		if i == r.me {
			continue
		}

		nextIndex := r.nextIndex[i]

		prevLogIndex := nextIndex - 1
		prevLogTerm := r.log[prevLogIndex].Term

		entries := make([]LogEntry, len(r.log)-nextIndex)
		copy(entries, r.log[nextIndex:])

		args := AppendEntriesArgs{
			Term:         term,
			LeaderID:     r.me,
			PrevLogIndex: prevLogIndex,
			PrevLogTerm:  prevLogTerm,
			LeaderCommit: r.commitIndex,
			Entries:      entries,
		}

		go func(peer *labrpc.ClientEnd) {
			reply := &AppendEntriesReply{}

			if ok := peer.Call("Raft.AppendEntries", &args, &reply); !ok {
				return
			}

			r.mu.Lock()
			defer r.mu.Unlock()

			// устаревший ответ (терм/состояние уже сменились)
			if r.state != Leader || r.currentTerm != term {
				if reply.Term > r.currentTerm {
					r.becomeFollowerLocked(reply.Term)
					r.resetElectionTimer()
				}
				return
			}

			if reply.Term > r.currentTerm {
				r.becomeFollowerLocked(reply.Term)
				r.resetElectionTimer()
				return
			}

			if reply.Success {
				match := prevLogIndex + len(args.Entries)
				if match > r.matchIndex[i] {
					r.matchIndex[i] = match
				}
				r.nextIndex[i] = r.matchIndex[i] + 1
				r.advanceCommitIndex()
			} else {
				r.backupNextIndex(i, reply)
			}
		}(peer)
	}
}

// backupNextIndex быстро откатывает nextIndex для peer i по информации о
// конфликте из ответа follower'а (conflict optimization из Raft paper).
func (r *Raft) backupNextIndex(i int, reply *AppendEntriesReply) {
	if reply.ConflictTerm == -1 {
		r.nextIndex[i] = reply.ConflictIndex
	} else {
		idx := -1
		for j := r.lastLogIndex(); j >= 1; j-- {
			if r.log[j].Term == reply.ConflictTerm {
				idx = j
				break
			}
			if r.log[j].Term < reply.ConflictTerm {
				break
			}
		}
		if idx != -1 {
			r.nextIndex[i] = idx + 1
		} else {
			r.nextIndex[i] = reply.ConflictIndex
		}
	}

	if r.nextIndex[i] < 1 {
		r.nextIndex[i] = 1
	}
	if r.nextIndex[i] > r.lastLogIndex()+1 {
		r.nextIndex[i] = r.lastLogIndex() + 1
	}
}

func (r *Raft) sendRequestElectionVote(args *RequestVoteArgs, vote *int, peer int) {
	reply := RequestVoteReply{}

	if ok := r.peers[peer].Call("Raft.RequestVote", args, &reply); !ok {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if reply.Term > r.currentTerm {
		r.becomeFollowerLocked(reply.Term)
		r.resetElectionTimer()
		return
	}

	if r.state != Candidate || r.currentTerm != args.Term {
		return
	}

	if reply.VoteGranted {
		*vote++

		if r.state == Candidate && *vote > (len(r.peers)/2) {
			r.becomeLeaderLocked()
		}
	}
}

func (r *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	r.mu.Lock()
	defer r.mu.Unlock()

	reply.Term = r.currentTerm
	reply.Success = false
	reply.ConflictIndex = -1
	reply.ConflictTerm = -1

	// если лидер старый то отклоняем
	if args.Term < r.currentTerm {
		return
	}

	// если терм лидера больше — становимся фолловером и принимаем его терм
	if args.Term > r.currentTerm {
		r.becomeFollowerLocked(args.Term)
	} else if r.state != Follower {
		r.state = Follower
	}
	reply.Term = r.currentTerm

	r.resetElectionTimer()

	// у фолловера нет записи по PrevLogIndex — просим лидера откатиться
	if args.PrevLogIndex > r.lastLogIndex() {
		reply.ConflictIndex = r.lastLogIndex() + 1
		reply.ConflictTerm = -1
		return
	}

	// терм в PrevLogIndex не совпал — отдаём первый индекс этого терма
	if r.log[args.PrevLogIndex].Term != args.PrevLogTerm {
		reply.ConflictTerm = r.log[args.PrevLogIndex].Term
		idx := args.PrevLogIndex
		for idx > 1 && r.log[idx-1].Term == reply.ConflictTerm {
			idx--
		}
		reply.ConflictIndex = idx
		return
	}

	// дозапись/обрезка лога: режем только при реальном конфликте термов
	for i := range args.Entries {
		idx := args.PrevLogIndex + 1 + i

		if idx <= r.lastLogIndex() {
			if r.log[idx].Term != args.Entries[i].Term {
				r.log = r.log[:idx]
				r.log = append(r.log, args.Entries[i:]...)
				break
			}
		} else {
			r.log = append(r.log, args.Entries[i:]...)
			break
		}
	}

	if args.LeaderCommit > r.commitIndex {
		lastNewIdx := args.PrevLogIndex + len(args.Entries)

		if args.LeaderCommit < lastNewIdx {
			r.commitIndex = args.LeaderCommit
		} else {
			r.commitIndex = lastNewIdx
		}

		r.signalApplyLocked()
	}

	reply.Success = true
}

func (r *Raft) advanceCommitIndex() {
	for N := r.lastLogIndex(); N > r.commitIndex; N-- {
		if r.log[N].Term != r.currentTerm {
			continue
		}

		count := 1 // лидер сам уже имеет запись N
		for i := range r.peers {
			if i == r.me {
				continue
			}
			if r.matchIndex[i] >= N {
				count++
			}
		}

		totalNodes := len(r.peers)
		if count > totalNodes/2 {
			r.commitIndex = N
			r.signalApplyLocked()
			break
		}
	}
}

type ApplyMsg struct {
	CommandValid bool
	Command      interface{}
	CommandIndex int
}

func (r *Raft) flushCommittedEntries() {
	for {
		r.mu.Lock()

		if r.lastApplied >= r.commitIndex {
			r.mu.Unlock()
			return
		}

		r.lastApplied++

		msg := raftapi.ApplyMsg{
			CommandValid: true,
			Command:      r.log[r.lastApplied].Command,
			CommandIndex: r.lastApplied,
		}

		r.mu.Unlock()

		select {
		case r.applyChan <- msg:
		case <-r.stopCh:
			return
		case <-r.killCh:
			return
		}
	}
}

func (r *Raft) signalApplyLocked() {
	select {
	case r.applyNotifyCh <- struct{}{}:
	default:
	}
}

func (r *Raft) applyLogs() {
	for {
		select {
		case <-r.stopCh:
			return
		case <-r.applyNotifyCh:
			r.flushCommittedEntries()
		}
	}
}

func (r *Raft) heartbeat() {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-r.killCh:
			return
		case <-ticker.C:
			r.mu.Lock()
			if r.state == Leader {
				r.broadcastHeartbeatLocked()
			}
			r.mu.Unlock()
		}
	}
}

func (r *Raft) ticker() {
	timer := time.NewTimer(randomElectionTimeout())
	defer timer.Stop()

	for !r.killed() {
		select {
		case <-timer.C:
			r.mu.Lock()
			if r.state != Leader {
				r.startElectionLocked()
			}
			r.mu.Unlock()
			timer.Reset(randomElectionTimeout())
		case <-r.resetTimeoutCh:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}

			timer.Reset(randomElectionTimeout())
		}
	}
}

func (rf *Raft) killed() bool {
	return atomic.LoadInt32(&rf.dead) == 1
}

// the service or tester wants to create a Raft server. the ports
// of all the Raft servers (including this one) are in peers[]. this
// server's port is peers[me]. all the servers' peers[] arrays
// have the same order. persister is a place for this server to
// save its persistent state, and also initially holds the most
// recent saved state, if any. applyCh is a channel on which the
// tester or service expects Raft to send ApplyMsg messages.
// Make() must return quickly, so it should start goroutines
// for any long-running work.
func Make(peers []*labrpc.ClientEnd,
	me int,
	persister *tester.Persister,
	applyCh chan raftapi.ApplyMsg,
) raftapi.Raft {

	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.state = Follower
	rf.me = me
	rf.votedFor = -1
	rf.log = []LogEntry{{Term: 0}}
	rf.resetTimeoutCh = make(chan struct{}, 1)
	rf.killCh = make(chan struct{}, 1)
	rf.stopCh = make(chan struct{}, 1)
	rf.applyNotifyCh = make(chan struct{}, 1)
	rf.applyChan = applyCh

	// Your initialization code here (3A, 3B, 3C).

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	if len(rf.log) == 0 {
		rf.log = []LogEntry{{Term: 0}}
	}

	// фоновые горутины
	// 1 ticker - контроль таймаута выборов (Election Timeout)
	// 2 heartbeat - поддержание лидерства и репликация логов
	// 3 applyLogs - применение подтверждённых записей к конечному автомату (State Machine)
	go rf.ticker()
	go rf.heartbeat()
	go rf.applyLogs()

	return rf
}
