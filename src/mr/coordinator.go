package mr

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

const TaskTimeout = time.Second * 10

type Phase = int

const (
	MapPhase Phase = iota
	ReducePhase
	DonePhase
)

type Coordinator struct {
	mu sync.Mutex

	files []string

	mapTasks    []Task
	reduceTasks []Task

	nReduce int
	nMap    int

	phase Phase

	mapFulfilled    int
	reduceFulfilled int
}

func (c *Coordinator) GetTask(args *GetTaskArgs, reply *GetTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	switch c.phase {
	case MapPhase:
		if id := c.getTaskID(c.mapTasks); id >= 0 {
			c.mapTasks[id].State = TaskInProgress
			c.mapTasks[id].StartTime = time.Now()

			*reply = GetTaskReply{
				NReduce:  c.nReduce,
				NMap:     c.nMap,
				TaskID:   id,
				Action:   ActionMap,
				Filename: c.mapTasks[id].Filename,
			}
		} else {
			*reply = GetTaskReply{Action: ActionWait}
		}

	case ReducePhase:
		if id := c.getTaskID(c.reduceTasks); id >= 0 {
			c.reduceTasks[id].State = TaskInProgress
			c.reduceTasks[id].StartTime = time.Now()

			*reply = GetTaskReply{
				NReduce:  c.nReduce,
				NMap:     c.nMap,
				TaskID:   id,
				Action:   ActionReduce,
			}
		} else {
			*reply = GetTaskReply{Action: ActionWait}
		}
	case DonePhase:
		*reply = GetTaskReply{Action: ActionExit}
		return nil
	}

	return nil
}

func (c *Coordinator) ReportTask(args *ReportTaskArgs, reply *ReportTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.phase == MapPhase && args.Type == ActionMap {
		if c.mapTasks[args.ID].State != TaskCompleted {
			c.mapTasks[args.ID].State = TaskCompleted
			c.mapFulfilled++

			if c.mapFulfilled == c.nMap {
				c.phase = ReducePhase
			}
		}
	}

	if c.phase == ReducePhase && args.Type == ActionReduce {
		if c.reduceTasks[args.ID].State != TaskCompleted {
			c.reduceTasks[args.ID].State = TaskCompleted
			c.reduceFulfilled++

			if c.reduceFulfilled == c.nReduce {
				c.phase = DonePhase
			}
		}
	}

	return nil
}

func (c *Coordinator) getTaskID(tasks []Task) int {
	now := time.Now()

	for i, task := range tasks {
		checkOverdue := task.State == TaskInProgress && now.Sub(task.StartTime) > TaskTimeout
		if task.State == TaskIdle || checkOverdue {
			return i
		}
	}

	return -1
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server(sockname string) {
	rpc.Register(c)
	rpc.HandleHTTP()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatalf("listen error %s: %v", sockname, e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.phase == DonePhase
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(sockname string, files []string, nReduce int) *Coordinator {
	c := Coordinator{
		files: files,

		mapTasks:    mapTasksDefault(files),
		reduceTasks: reduceTasksDefault(nReduce),

		nReduce: nReduce,
		nMap:    len(files),

		phase: MapPhase,
	}

	c.server(sockname)
	return &c
}

func mapTasksDefault(filename []string) []Task {
	m := make([]Task, 0, len(filename))

	for id, file := range filename {
		m = append(m, Task{
			Filename:  file,
			State:     TaskIdle,
			ID:        id,
			StartTime: time.Now(),
		})
	}

	return m
}

func reduceTasksDefault(n int) []Task {
	r := make([]Task, 0, n)

	for id := range n {
		r = append(r, Task{
			ID:        id,
			StartTime: time.Now(),
			State:     TaskIdle,
		})
	}

	return r
}
