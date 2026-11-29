package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net/rpc"
	"os"
	"slices"
	"time"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

var coordSockName string // socket for coordinator

func doMap(
	task *GetTaskReply,
	mapf func(string, string) []KeyValue,
) error {
	file, err := os.Open(task.Filename)

	if err != nil {
		return fmt.Errorf("can't open file %v", err)
	}

	content, err := io.ReadAll(file)

	file.Close()

	if err != nil {
		return fmt.Errorf("can't read file %v", err)
	}

	kva := mapf(task.Filename, string(content))

	buckets := make([][]KeyValue, task.NReduce)

	for _, kv := range kva {
		index := ihash(kv.Key) % task.NReduce
		buckets[index] = append(buckets[index], kv)
	}

	for i := 0; i < task.NReduce; i++ {
		tmpName := fmt.Sprintf(".mr-map-tmp-%d-%d-%d", os.Getpid(), task.TaskID, i)

		tmp, err := os.Create(tmpName)

		if err != nil {
			log.Fatalf("cannot create map tmp file %v", err.Error())
		}

		enc := json.NewEncoder(tmp)

		for _, kv := range buckets[i] {
			if err := enc.Encode(kv); err != nil {
				log.Fatalf("encoding error %v", err)
			}
		}

		tmp.Close()

		final := fmt.Sprintf("mr-%d-%d", task.TaskID, i)

		if err := os.Rename(tmpName, final); err != nil {
			log.Fatalf("cannot rename %v->%v: %v", tmpName, final, err)
		}
	}

	return nil
}

func doReduce(
	reply *GetTaskReply,
	reducef func(string, []string) string,
) error {
	var intermediate []KeyValue

	for i := 0; i < reply.NMap; i++ {
		filename := fmt.Sprintf("mr-%d-%d", i, reply.TaskID)

		file, err := os.Open(filename)

		if err != nil {
			return fmt.Errorf("cannot open file %v", err)
		}

		dec := json.NewDecoder(file)

		for {
			var kv KeyValue

			if err := dec.Decode(&kv); err != nil {
				break
			}

			intermediate = append(intermediate, kv)
		}

		file.Close()
	}

	grouped := make(map[string][]string)

	for _, kv := range intermediate {
		grouped[kv.Key] = append(grouped[kv.Key], kv.Value)
	}

	keys := make([]string, 0, len(grouped))

	for k := range grouped {
		keys = append(keys, k)
	}

	slices.Sort(keys)

	tmpFile, err := os.CreateTemp(".", fmt.Sprintf("mr-out-%d-*", reply.TaskID))

	if err != nil {
		return fmt.Errorf("cannot create temp file: %w", err)
	}

	for _, k := range keys {
		output := reducef(k, grouped[k])

		if _, err := fmt.Fprintf(tmpFile, "%v %v\n", k, output); err != nil {
			tmpFile.Close()
			os.Remove(tmpFile.Name())
			return fmt.Errorf("cannot write to temp file: %w", err)
		}
	}

	if err := tmpFile.Close(); err != nil {
		return fmt.Errorf("cannot close temp file: %w", err)
	}

	outName := fmt.Sprintf("mr-out-%d", reply.TaskID)
	if err := os.Rename(tmpFile.Name(), outName); err != nil {
		return fmt.Errorf("cannot rename temp file: %w", err)
	}

	return nil
}

// main/mrworker.go calls this function.
func Worker(sockname string,
	mapf func(string, string) []KeyValue,
	reducef func(string, []string) string,
) {

	coordSockName = sockname

	for {
		task, ok := getTask()

		if !ok {
			return
		}

		switch task.Action {
		case ActionMap:
			if err := doMap(task, mapf); err != nil {
				continue
			}

			reportTask(&ReportTaskArgs{ID: task.TaskID, Type: ActionMap})
		case ActionReduce:
			if err := doReduce(task, reducef); err != nil {
				continue
			}

			reportTask(&ReportTaskArgs{ID: task.TaskID, Type: ActionReduce})
		case ActionWait:
			time.Sleep(200 * time.Millisecond)
		case ActionExit:
			return
		}
	}

}

// example function to show how to make an RPC call to the coordinator.

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	c, err := rpc.DialHTTP("unix", coordSockName)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	if err := c.Call(rpcname, args, reply); err == nil {
		return true
	}
	log.Printf("%d: call failed err %v", os.Getpid(), err)
	return false
}

func getTask() (*GetTaskReply, bool) {
	args := &GetTaskArgs{}
	reply := &GetTaskReply{}

	ok := call("Coordinator.GetTask", args, reply)

	if !ok {
		return nil, false
	}

	return reply, true
}

func reportTask(args *ReportTaskArgs) bool {
	var reply ReportTaskReply
	return call("Coordinator.ReportTask", args, &reply)
}
