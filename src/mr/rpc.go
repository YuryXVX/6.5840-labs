package mr

import "time"

type TaskState = int

const (
	TaskIdle TaskState = iota
	TaskInProgress
	TaskCompleted
)

type ActionType int

const (
	ActionMap ActionType = iota
	ActionReduce
	ActionWait
	ActionExit
)

type GetTaskArgs struct {
	ID int
}

type GetTaskReply struct {
	Action   ActionType
	Filename string
	TaskID   int
	NReduce  int
	NMap     int
}

type ReportTaskArgs struct {
	ID   int
	Type ActionType
}

type ReportTaskReply struct{}

type Task struct {
	ID        int
	State     TaskState
	Filename  string
	StartTime time.Time
}
