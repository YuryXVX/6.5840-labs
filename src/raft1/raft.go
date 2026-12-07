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

type LogEntry struct{ Term int }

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
	logs        []LogEntry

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

	resetTimeoutCh chan struct{}
	applyCond      sync.Cond
}

// return currentTerm and whether this server
// believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	return rf.currentTerm, rf.state == Leader
}

func (r *Raft) lastLogIndex() int {
	return len(r.logs) - 1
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
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.state = Follower
		rf.votedFor = -1
		rf.persist()
	}

	reply.Term = rf.currentTerm
	reply.VoteGranted = false

	if args.Term < rf.currentTerm {
		return
	}

	lastLogIndex := len(rf.logs) - 1
	lastLogTerm := rf.logs[lastLogIndex].Term

	if rf.votedFor != -1 && rf.votedFor != args.CandidateId {
		return
	}

	if args.LastLogTerm < lastLogTerm || (args.LastLogTerm == lastLogTerm && args.LastLogIndex < lastLogIndex) {
		return
	}

	rf.votedFor = args.CandidateId
	rf.persist()
	reply.VoteGranted = true
	rf.resetElectionTimer()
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
func (rf *Raft) sendRequestVote(server int, args *RequestVoteArgs, reply *RequestVoteReply) bool {
	ok := rf.peers[server].Call("Raft.RequestVote", args, reply)
	return ok
}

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
	index := rf.commitIndex
	term := rf.currentTerm
	isLeader := rf.state == Leader

	// Your code here (3B).

	return index, term, isLeader
}

func randomElectionTimeout() time.Duration {
	return time.Duration(300+rand.Intn(200)) * time.Millisecond
}

func (r *Raft) startElection() {
	r.mu.Lock()

	if r.state == Leader {
		r.mu.Unlock()
		return
	}

	r.currentTerm++
	r.state = Candidate
	r.votedFor = r.me

	term := r.currentTerm

	args := RequestVoteArgs{
		Term:         r.currentTerm,
		CandidateId:  r.me,
		LastLogIndex: len(r.logs) - 1,
		LastLogTerm:  r.logs[len(r.logs)-1].Term,
	}

	r.mu.Unlock()

	votes := 1

	for i := range r.peers {
		if i == r.me {
			continue
		}

		go func(serverId int) {
			reply := RequestVoteReply{}

			ok := r.sendRequestVote(serverId, &args, &reply)

			if !ok {
				return
			}

			r.mu.Lock()
			defer r.mu.Unlock()

			if args.Term > term {
				r.becomeFollower(args.Term)
				return
			}

			if r.state != Candidate || r.currentTerm != args.Term {
				return
			}

			if reply.VoteGranted {
				votes++
			}

			if votes > len(r.peers)/2 {
				r.becomeLeader()
				return
			}
		}(i)
	}
}

func (r *Raft) becomeFollower(term int) {
	r.currentTerm = term
	r.votedFor = -1
	r.state = Follower
}

func (r *Raft) becomeLeader() {
	r.state = Leader

	r.nextIndex = make([]int, len(r.peers))
	r.matchIndex = make([]int, len(r.peers))

	next := r.lastLogIndex() + 1

	for i := range r.peers {
		r.nextIndex[i] = next
		r.matchIndex[i] = 0
	}

	r.matchIndex[r.me] = r.lastLogIndex()

	r.broadcastEntries()
}

func (r *Raft) broadcastEntries() {
	if r.state != Leader {
		return
	}

	for server := range r.peers {
		if server == r.me {
			continue
		}

		args := AppendEntriesArgs{
			Term:         r.currentTerm,
			LeaderId:     r.me,
			PrevLogIndex: r.nextIndex[server] - 1,
			LeaderCommit: r.commitIndex,
		}

		args.PrevLogIndex = r.logs[args.PrevLogIndex].Term
		entries := r.logs[r.nextIndex[server]:]
		args.Entries = make([]LogEntry, len(entries))

		copy(args.Entries, entries)

		go r.sendAppendEntries(server, &args, &AppendEntriesReply{})
	}
}

func (r *Raft) sendAppendEntries(peer int, args *AppendEntriesArgs, reply *AppendEntriesReply) {
	ok := r.peers[peer].Call("Raft.AppendEntries", args, reply)

	if !ok {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	defer r.persist()

	// если term фолловера выше чем текущий term лидера -> лидер становится фолловером
	if reply.Term > r.currentTerm {
		r.becomeFollower(reply.Term)
		return
	}

	// если текущая нода уже НЕ лидер и аргументы term НЕ равен текущему term -> выходим
	if r.state != Leader && args.Term != r.currentTerm {
		return
	}

	if reply.Success {
		//получаем нового матчера
		newMatch := args.PrevLogIndex + len(args.Entries)

		if newMatch > r.matchIndex[peer] {
			r.matchIndex[peer] = newMatch
			r.nextIndex[peer] = newMatch + 1
		}

		r.updateCommitIndex()
	} else {
		if r.nextIndex[peer] > 1 {
			r.nextIndex[peer]--
		}
	}
}

func (r *Raft) updateCommitIndex() {
	for n := r.lastLogIndex(); n >= r.commitIndex; n-- {
		count := 1
		if r.logs[n].Term == r.currentTerm {
			for i := 0; i < len(r.peers); i++ {
				if i != r.me && r.matchIndex[i] >= n {
					count++
				}
			}
		}
		if count > len(r.peers)/2 {
			r.commitIndex = n
			r.applyCond.Signal()
			break
		}
	}
}

func (f *Raft) applyLogs() {
	for {

	}
}

func (rf *Raft) ticker() {
	timer := time.NewTimer(randomElectionTimeout())
	defer timer.Stop()

	for !rf.killed() {
		select {
		case <-timer.C:
			rf.mu.Lock()
			if rf.state == Leader {
				rf.startElection()
			}
			rf.mu.Unlock()
		case <-rf.resetTimeoutCh:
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
	z := atomic.LoadInt32(&rf.dead)
	return z == 1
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
	var null = LogEntry{0}

	rf := &Raft{}
	rf.peers = peers
	rf.persister = persister
	rf.me = me
	rf.votedFor = -1
	rf.logs = []LogEntry{null}
	rf.resetTimeoutCh = make(chan struct{}, 1)

	rf.applyCond = *sync.NewCond(&rf.mu)

	// Your initialization code here (3A, 3B, 3C).

	// initialize from state persisted before a crash
	rf.readPersist(persister.ReadRaftState())

	// start ticker goroutine to start elections
	go rf.ticker()
	go rf.applyLogs()

	return rf
}
