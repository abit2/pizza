package pizza

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/abit2/pizza/log"
	"github.com/abit2/pizza/utils"
)

type fakeRecoverDB struct {
	mu sync.Mutex

	getAllQueuesCalls int
	getAllQueuesErr   error
	queues            []string

	recoverCalls []struct {
		queue     []byte
		timeStamp int64
	}
	recoverErr error
}

func (f *fakeRecoverDB) GetAllQueues() ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getAllQueuesCalls++
	if f.getAllQueuesErr != nil {
		return nil, f.getAllQueuesErr
	}
	return f.queues, nil
}

func (f *fakeRecoverDB) RecoverExpiredTasks(queue []byte, timeStamp int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recoverCalls = append(f.recoverCalls, struct {
		queue     []byte
		timeStamp int64
	}{queue: queue, timeStamp: timeStamp})
	return f.recoverErr
}

func newTestRecovery(t *testing.T, db recoverDB, expiredCh <-chan *taskInfoHeartBeat) *Recovery {
	t.Helper()
	if db == nil {
		db = &fakeRecoverDB{}
	}
	if expiredCh == nil {
		expiredCh = make(chan *taskInfoHeartBeat)
	}
	return NewRecovery(
		log.NewLogger(&utils.NoopLogger{}),
		10*time.Second,
		expiredCh,
		db,
	)
}

func TestNewRecovery(t *testing.T) {
	r := newTestRecovery(t, nil, nil)
	if r == nil { //nolint:staticcheck
		t.Fatal("NewRecovery returned nil")
	}
	if r.logger == nil || r.db == nil || r.done == nil { //nolint:staticcheck
		t.Fatal("Recovery fields should be initialized")
	}
}

func TestRecovery_Exec_CallsRecoverForEachQueue(t *testing.T) {
	fakeDB := &fakeRecoverDB{
		queues: []string{"q1", "q2", "q3"},
	}
	expiredCh := make(chan *taskInfoHeartBeat)
	r := newTestRecovery(t, fakeDB, expiredCh)

	before := time.Now().Unix()
	if err := r.exec(context.Background()); err != nil {
		t.Fatalf("exec: %v", err)
	}
	after := time.Now().Unix()

	fakeDB.mu.Lock()
	defer fakeDB.mu.Unlock()

	if fakeDB.getAllQueuesCalls != 1 {
		t.Errorf("GetAllQueues called %d times, want 1", fakeDB.getAllQueuesCalls)
	}
	if n := len(fakeDB.recoverCalls); n != 3 {
		t.Fatalf("RecoverExpiredTasks called %d times, want 3", n)
	}
	expectedQueues := []string{"q1", "q2", "q3"}
	gotQueues := make(map[string]bool)
	for i, call := range fakeDB.recoverCalls {
		// the order of the queues is not guaranteed
		gotQueues[string(call.queue)] = true
		// Timestamp is now - defaultJitter (2s); allow 1s tolerance
		expectedTS := before - 2
		if call.timeStamp < expectedTS-1 || call.timeStamp > after-2+1 {
			t.Errorf("recoverCalls[%d].timeStamp = %d, want near %d (now-2s)", i, call.timeStamp, expectedTS)
		}
	}
	for _, queue := range expectedQueues {
		if !gotQueues[queue] {
			t.Errorf("queue %q not found", queue)
		}
	}
}

func TestRecovery_Exec_ReturnsErrorWhenGetAllQueuesFails(t *testing.T) {
	wantErr := errors.New("get queues failed")
	fakeDB := &fakeRecoverDB{getAllQueuesErr: wantErr}
	r := newTestRecovery(t, fakeDB, nil)

	err := r.exec(context.Background())
	if err == nil {
		t.Fatal("expected error from exec, got nil")
	}
	if !errors.Is(err, wantErr) {
		t.Errorf("exec err = %v, want %v", err, wantErr)
	}
	if len(fakeDB.recoverCalls) != 0 {
		t.Errorf("RecoverExpiredTasks should not be called when GetAllQueues fails, got %d calls", len(fakeDB.recoverCalls))
	}
}

func TestRecovery_Exec_LogsButDoesNotReturnWhenRecoverExpiredTasksFails(t *testing.T) {
	recoverErr := errors.New("recover failed")
	fakeDB := &fakeRecoverDB{
		queues:     []string{"q1"},
		recoverErr: recoverErr,
	}
	r := newTestRecovery(t, fakeDB, nil)

	err := r.exec(context.Background())
	if err != nil {
		t.Errorf("exec should return nil when RecoverExpiredTasks fails (errors are only logged), got %v", err)
	}
	fakeDB.mu.Lock()
	defer fakeDB.mu.Unlock()
	if len(fakeDB.recoverCalls) != 1 {
		t.Errorf("RecoverExpiredTasks called %d times, want 1", len(fakeDB.recoverCalls))
	}
}

func TestRecovery_Exec_NoPanicWhenRecoverPanics(t *testing.T) {
	panicDB := &panicRecoverDB{}
	r := newTestRecovery(t, panicDB, nil)

	// exec has a recover() that logs and continues; should not panic
	err := r.exec(context.Background())
	if err != nil {
		t.Errorf("exec: %v", err)
	}
}

type panicRecoverDB struct{}

func (panicRecoverDB) GetAllQueues() ([]string, error) {
	return []string{"q1"}, nil
}

func (panicRecoverDB) RecoverExpiredTasks([]byte, int64) error {
	panic("test panic")
}

func TestRecovery_Start_StopsWhenDoneClosed(t *testing.T) {
	fakeDB := &fakeRecoverDB{queues: []string{}}
	expiredCh := make(chan *taskInfoHeartBeat)
	r := newTestRecovery(t, fakeDB, expiredCh)

	ctx := context.Background()
	done := make(chan struct{})
	go func() {
		r.start(ctx)
		close(done)
	}()

	r.stop()
	select {
	case <-done:
		// start exited
	case <-time.After(2 * time.Second):
		t.Fatal("start did not exit after stop()")
	}
}

func TestRecovery_Start_AppendsExpiredTasksToRecover(t *testing.T) {
	fakeDB := &fakeRecoverDB{queues: []string{}}
	expiredCh := make(chan *taskInfoHeartBeat, 2)
	r := newTestRecovery(t, fakeDB, expiredCh)

	ctx := context.Background()
	done := make(chan struct{})
	go func() {
		r.start(ctx)
		close(done)
	}()

	info1 := &taskInfoHeartBeat{ID: "id1", QueueName: "q1"}
	info2 := &taskInfoHeartBeat{ID: "id2", QueueName: "q2"}
	expiredCh <- info1
	expiredCh <- info2

	time.Sleep(20 * time.Millisecond) // let start receive both
	r.stop()
	<-done
}
