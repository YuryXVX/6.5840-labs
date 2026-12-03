package lock

import (
	"math/rand/v2"
	"strings"
	"time"

	"6.5840/kvsrv1/rpc"
	kvtest "6.5840/kvtest1"
)

type Lock struct {
	// IKVClerk is a go interface for k/v clerks: the interface hides
	// the specific Clerk type of ck but promises that ck supports
	// Put and Get.  The tester passes the clerk in when calling
	// MakeLock().
	ck       kvtest.IKVClerk
	lockKey  string
	clientID string
	// You may add code here
}

func randomString(length int) string {
	const charset = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	var sb strings.Builder
	sb.Grow(length)
	for i := 0; i < length; i++ {
		idx := rand.IntN(len(charset))
		sb.WriteByte(charset[idx])
	}
	return sb.String()
}

// The tester calls MakeLock() and passes in a k/v clerk; your code can
// perform a Put or Get by calling lk.ck.Put() or lk.ck.Get().
//
// This interface supports multiple locks by means of the
// lockname argument; locks with different names should be
// independent.
func MakeLock(ck kvtest.IKVClerk, lockname string) *Lock {
	lk := &Lock{ck: ck, lockKey: lockname, clientID: randomString(8)}
	// You may add code here
	return lk
}

func (lk *Lock) Acquire() {
	for {
		val, ver, err := lk.ck.Get(lk.lockKey)

		switch err {
		case rpc.ErrNoKey:
			putErr := lk.ck.Put(lk.lockKey, lk.clientID, 0)

			if putErr == rpc.OK {
				return
			}
		case rpc.OK:
			if val == lk.clientID {
				return
			}
			if val == "" {
				putErr := lk.ck.Put(lk.lockKey, lk.clientID, ver)
				if putErr == rpc.OK {
					return
				}
			}
		}

		time.Sleep(10 * time.Millisecond)
	}
}

func (lk *Lock) Release() {
	for {
		val, ver, err := lk.ck.Get(lk.lockKey)
		if err == rpc.ErrNoKey || val != lk.clientID {
			return
		}

		putErr := lk.ck.Put(lk.lockKey, "", ver)
		if putErr == rpc.OK {
			return
		}

		time.Sleep(10 * time.Millisecond)
	}
}
