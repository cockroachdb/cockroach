// Copyright 2020 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package concurrency

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"testing"
	"time"

	"github.com/cockroachdb/cockroach/pkg/kv/kvpb"
	"github.com/cockroachdb/cockroach/pkg/kv/kvserver/concurrency/lock"
	"github.com/cockroachdb/cockroach/pkg/kv/kvserver/intentresolver"
	"github.com/cockroachdb/cockroach/pkg/kv/kvserver/lockspanset"
	"github.com/cockroachdb/cockroach/pkg/roachpb"
	"github.com/cockroachdb/cockroach/pkg/settings/cluster"
	"github.com/cockroachdb/cockroach/pkg/storage/enginepb"
	"github.com/cockroachdb/cockroach/pkg/testutils"
	"github.com/cockroachdb/cockroach/pkg/testutils/skip"
	"github.com/cockroachdb/cockroach/pkg/util/hlc"
	"github.com/cockroachdb/cockroach/pkg/util/leaktest"
	"github.com/cockroachdb/cockroach/pkg/util/log"
	"github.com/cockroachdb/cockroach/pkg/util/stop"
	"github.com/cockroachdb/cockroach/pkg/util/timeutil"
	"github.com/cockroachdb/cockroach/pkg/util/tracing"
	"github.com/cockroachdb/cockroach/pkg/util/tracing/tracingpb"
	"github.com/cockroachdb/cockroach/pkg/util/uuid"
	"github.com/stretchr/testify/require"
)

type mockIntentResolver struct {
	pushTxn        func(context.Context, *enginepb.TxnMeta, kvpb.Header, kvpb.PushTxnType) (*roachpb.Transaction, bool, *Error)
	resolveIntent  func(context.Context, roachpb.LockUpdate, intentresolver.ResolveOptions) *Error
	resolveIntents func(context.Context, []roachpb.LockUpdate, intentresolver.ResolveOptions) *Error
}

// mockIntentResolver implements the IntentResolver interface.
func (m *mockIntentResolver) PushTransaction(
	ctx context.Context, txn *enginepb.TxnMeta, h kvpb.Header, pushType kvpb.PushTxnType,
) (*roachpb.Transaction, bool, *Error) {
	return m.pushTxn(ctx, txn, h, pushType)
}

func (m *mockIntentResolver) ResolveIntent(
	ctx context.Context, intent roachpb.LockUpdate, opts intentresolver.ResolveOptions,
) *Error {
	return m.resolveIntent(ctx, intent, opts)
}

func (m *mockIntentResolver) ResolveIntents(
	ctx context.Context, intents []roachpb.LockUpdate, opts intentresolver.ResolveOptions,
) *Error {
	return m.resolveIntents(ctx, intents, opts)
}

type mockLockTableGuard struct {
	state                   waitingState
	signal                  chan struct{}
	stateObserved           chan struct{}
	toResolve               []roachpb.LockUpdate
	virtuallyResolveIntents bool
	waitDeadlines           lockWaitDeadlines
	// onCurState, if set, is called by CurState with the state it returns,
	// before it returns it.
	onCurState func(waitingState)
}

var _ lockTableGuard = &mockLockTableGuard{}

// mockLockTableGuard implements the lockTableGuard interface.
func (g *mockLockTableGuard) ShouldWait() bool            { return true }
func (g *mockLockTableGuard) NewStateChan() chan struct{} { return g.signal }
func (g *mockLockTableGuard) CurState() (waitingState, error) {
	s := g.state
	if g.onCurState != nil {
		g.onCurState(s)
	}
	if g.stateObserved != nil {
		g.stateObserved <- struct{}{}
	}
	return s, nil
}
func (g *mockLockTableGuard) ResolveBeforeScanning() []roachpb.LockUpdate {
	if g.virtuallyResolveIntents {
		return nil
	}
	return g.toResolve
}
func (g *mockLockTableGuard) IntentsToResolveVirtually() []roachpb.LockUpdate {
	if g.virtuallyResolveIntents {
		return g.toResolve
	}
	return nil
}
func (g *mockLockTableGuard) VirtuallyResolvesIntents() bool {
	return g.virtuallyResolveIntents
}
func (g *mockLockTableGuard) HasCondensedIntents() bool { return false }
func (g *mockLockTableGuard) AddReplicatedToResolveAndSignal(up roachpb.LockUpdate) {
	g.toResolve = append(g.toResolve, up)
	// Use non-blocking send, matching the real lockTableGuardImpl.notify().
	select {
	case g.signal <- struct{}{}:
	default:
	}
}
func (g *mockLockTableGuard) CheckOptimisticNoConflicts(*lockspanset.LockSpanSet) (ok bool) {
	return true
}
func (g *mockLockTableGuard) IsKeyLockedByConflictingTxn(
	context.Context, roachpb.Key, lock.Strength,
) (bool, *enginepb.TxnMeta, error) {
	panic("unimplemented")
}
func (g *mockLockTableGuard) WaitDeadlines() *lockWaitDeadlines { return &g.waitDeadlines }
func (g *mockLockTableGuard) notify()                           { g.signal <- struct{}{} }

// mockLockTable overrides TransactionIsFinalized, which is the only LockTable
// method that should be called in this test.
type mockLockTable struct {
	lockTableImpl
	txnFinalizedFn func(txn *roachpb.Transaction)
}

func (lt *mockLockTable) TransactionUpdated(txn *roachpb.Transaction) {
	lt.txnFinalizedFn(txn)
}

var lockTableWaiterTestClock = hlc.Timestamp{WallTime: 12}

func setupLockTableWaiterTest() (
	*lockTableWaiterImpl,
	*mockIntentResolver,
	*mockLockTableGuard,
	*timeutil.ManualTime,
) {
	ir := &mockIntentResolver{}
	st := cluster.MakeTestingClusterSettings()
	LockTableDeadlockOrLivenessDetectionPushDelay.Override(context.Background(), &st.SV, 0)
	manual := timeutil.NewManualTime(lockTableWaiterTestClock.GoTime())
	guard := &mockLockTableGuard{
		signal: make(chan struct{}, 1),
	}
	w := &lockTableWaiterImpl{
		nodeDesc: &roachpb.NodeDescriptor{NodeID: 1},
		st:       st,
		clock:    hlc.NewClockForTesting(manual),
		stopper:  stop.NewStopper(),
		ir:       ir,
		lt:       &mockLockTable{},
	}
	return w, ir, guard, manual
}

func makeTxnProto(name string) roachpb.Transaction {
	return roachpb.MakeTransaction(name, []byte("key"), 0, 0, hlc.Timestamp{WallTime: 10}, 0, 6, 0, false /* omitInRangefeeds */)
}

// TestLockTableWaiterWithTxn tests the lockTableWaiter's behavior under
// different waiting states while a transactional request is waiting.
func TestLockTableWaiterWithTxn(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)
	ctx := context.Background()

	uncertaintyLimit := hlc.Timestamp{WallTime: 15}
	makeReq := func() Request {
		txn := makeTxnProto("request")
		txn.GlobalUncertaintyLimit = uncertaintyLimit
		ba := &kvpb.BatchRequest{}
		ba.Txn = &txn
		ba.Timestamp = txn.ReadTimestamp
		return Request{
			Txn:       &txn,
			Timestamp: ba.Timestamp,
			Batch:     ba,
		}
	}

	expPushTS := func() hlc.Timestamp {
		// The waiter uses the local clock to bound its push timestamp, with the
		// assumption that it will be able to use its local uncertainty limit to
		// ignore the intent. For more, see lockTableWaiterImpl.pushHeader.
		//
		// NOTE: lockTableWaiterTestClock < uncertaintyLimit
		return lockTableWaiterTestClock
	}

	t.Run("state", func(t *testing.T) {
		t.Run("waitFor", func(t *testing.T) {
			testWaitPush(t, waitFor, makeReq, expPushTS())
		})

		t.Run("waitElsewhere", func(t *testing.T) {
			testWaitPush(t, waitElsewhere, makeReq, expPushTS())
		})

		t.Run("waitSelf", func(t *testing.T) {
			testWaitNoopUntilDone(t, waitSelf, makeReq)
		})

		t.Run("waitQueueMaxLengthExceeded", func(t *testing.T) {
			testErrorWaitPush(t, waitQueueMaxLengthExceeded, makeReq, dontExpectPush, reasonWaitQueueMaxLengthExceeded)
		})

		t.Run("doneWaiting", func(t *testing.T) {
			w, _, g, _ := setupLockTableWaiterTest()
			defer w.stopper.Stop(ctx)

			g.state = waitingState{kind: doneWaiting}
			g.notify()

			err := w.WaitOn(ctx, makeReq(), g)
			require.Nil(t, err)
		})
	})

	t.Run("ctx done", func(t *testing.T) {
		w, _, g, _ := setupLockTableWaiterTest()
		defer w.stopper.Stop(ctx)

		ctxWithCancel, cancel := context.WithCancel(ctx)
		go cancel()

		err := w.WaitOn(ctxWithCancel, makeReq(), g)
		require.NotNil(t, err)
		require.Equal(t, context.Canceled.Error(), err.GoError().Error())
	})

	t.Run("stopper quiesce", func(t *testing.T) {
		w, _, g, _ := setupLockTableWaiterTest()
		defer w.stopper.Stop(ctx)

		go func() {
			w.stopper.Quiesce(ctx)
		}()

		err := w.WaitOn(ctx, makeReq(), g)
		require.NotNil(t, err)
		require.IsType(t, &kvpb.NodeUnavailableError{}, err.GetDetail())
	})
}

// TestLockTableWaiterWithNonTxn tests the lockTableWaiter's behavior under
// different waiting states while a non-transactional request is waiting.
func TestLockTableWaiterWithNonTxn(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)
	ctx := context.Background()

	reqHeaderTS := hlc.Timestamp{WallTime: 10}
	makeReq := func() Request {
		ba := &kvpb.BatchRequest{}
		ba.Timestamp = reqHeaderTS
		ba.UserPriority = roachpb.NormalUserPriority
		return Request{
			Timestamp:      ba.Timestamp,
			NonTxnPriority: ba.UserPriority,
			Batch:          ba,
		}
	}

	t.Run("state", func(t *testing.T) {
		t.Run("waitFor", func(t *testing.T) {
			testWaitPush(t, waitFor, makeReq, reqHeaderTS)
		})

		t.Run("waitElsewhere", func(t *testing.T) {
			testWaitPush(t, waitElsewhere, makeReq, reqHeaderTS)
		})

		t.Run("waitSelf", func(t *testing.T) {
			t.Log("waitSelf is not possible for non-transactional request")
		})

		t.Run("waitQueueMaxLengthExceeded", func(t *testing.T) {
			testErrorWaitPush(t, waitQueueMaxLengthExceeded, makeReq, dontExpectPush, reasonWaitQueueMaxLengthExceeded)
		})

		t.Run("doneWaiting", func(t *testing.T) {
			w, _, g, _ := setupLockTableWaiterTest()
			defer w.stopper.Stop(ctx)

			g.state = waitingState{kind: doneWaiting}
			g.notify()

			err := w.WaitOn(ctx, makeReq(), g)
			require.Nil(t, err)
		})
	})

	t.Run("ctx done", func(t *testing.T) {
		w, _, g, _ := setupLockTableWaiterTest()
		defer w.stopper.Stop(ctx)

		ctxWithCancel, cancel := context.WithCancel(ctx)
		go cancel()

		err := w.WaitOn(ctxWithCancel, makeReq(), g)
		require.NotNil(t, err)
		require.Equal(t, context.Canceled.Error(), err.GoError().Error())
	})

	t.Run("stopper quiesce", func(t *testing.T) {
		w, _, g, _ := setupLockTableWaiterTest()
		defer w.stopper.Stop(ctx)

		go func() {
			w.stopper.Quiesce(ctx)
		}()

		err := w.WaitOn(ctx, makeReq(), g)
		require.NotNil(t, err)
		require.IsType(t, &kvpb.NodeUnavailableError{}, err.GetDetail())
	})
}

func testWaitPush(t *testing.T, k waitKind, makeReq func() Request, expPushTS hlc.Timestamp) {
	ctx := context.Background()
	keyA := roachpb.Key("keyA")
	testutils.RunTrueAndFalse(t, "lockHeld", func(t *testing.T, lockHeld bool) {
		testutils.RunTrueAndFalse(t, "waitAsWrite", func(t *testing.T, waitAsWrite bool) {
			w, ir, g, _ := setupLockTableWaiterTest()
			defer w.stopper.Stop(ctx)
			pusheeTxn := makeTxnProto("pushee")

			req := makeReq()
			g.state = waitingState{
				kind:          k,
				txn:           &pusheeTxn.TxnMeta,
				key:           keyA,
				held:          lockHeld,
				guardStrength: lock.None,
			}
			if waitAsWrite {
				g.state.guardStrength = lock.Intent
			}
			g.notify()

			// waitElsewhere does not cause a push if the lock is not held.
			// It returns immediately.
			if k == waitElsewhere && !lockHeld {
				err := w.WaitOn(ctx, req, g)
				require.Nil(t, err)
				return
			}

			// Non-transactional requests without a timeout do not push transactions
			// that have claimed a lock; they only push lock holders. Instead, they
			// wait for doneWaiting.
			if req.Txn == nil && !lockHeld {
				defer notifyUntilDone(t, g)()
				err := w.WaitOn(ctx, req, g)
				require.Nil(t, err)
				return
			}

			ir.pushTxn = func(
				_ context.Context,
				pusheeArg *enginepb.TxnMeta,
				h kvpb.Header,
				pushType kvpb.PushTxnType,
			) (*roachpb.Transaction, bool, *Error) {
				require.Equal(t, &pusheeTxn.TxnMeta, pusheeArg)
				require.Equal(t, req.Txn, h.Txn)
				require.Equal(t, expPushTS, h.Timestamp)
				if waitAsWrite || !lockHeld {
					require.Equal(t, kvpb.PUSH_ABORT, pushType)
				} else {
					require.Equal(t, kvpb.PUSH_TIMESTAMP, pushType)
				}

				resp := &roachpb.Transaction{TxnMeta: *pusheeArg, Status: roachpb.ABORTED}

				// If the lock is held, we'll try to resolve it now that
				// we know the holder is ABORTED. Otherwise, immediately
				// tell the request to stop waiting.
				if lockHeld {
					w.lt.(*mockLockTable).txnFinalizedFn = func(txn *roachpb.Transaction) {
						require.Equal(t, pusheeTxn.ID, txn.ID)
						require.Equal(t, roachpb.ABORTED, txn.Status)
					}
					ir.resolveIntent = func(_ context.Context, intent roachpb.LockUpdate, opts intentresolver.ResolveOptions) *Error {
						require.Equal(t, keyA, intent.Key)
						require.Equal(t, pusheeTxn.ID, intent.Txn.ID)
						require.Equal(t, roachpb.ABORTED, intent.Status)
						require.Zero(t, intent.ClockWhilePending)
						require.True(t, opts.Poison)
						require.Equal(t, hlc.Timestamp{}, opts.MinTimestamp)
						g.state = waitingState{kind: doneWaiting}
						g.notify()
						return nil
					}
				} else {
					g.state = waitingState{kind: doneWaiting}
					g.notify()
				}
				return resp, false, nil
			}

			err := w.WaitOn(ctx, req, g)
			require.Nil(t, err)
		})
	})
}

// TestLockTableWaiterSkipsResolveWithVIR verifies that pushLockTxn does not
// physically resolve the intent when the guard has virtual intent resolution
// enabled.
func TestLockTableWaiterSkipsResolveWithVIR(t *testing.T) {
	ctx := context.Background()
	w, ir, g, _ := setupLockTableWaiterTest()
	defer w.stopper.Stop(ctx)

	g.virtuallyResolveIntents = true

	pusheeTxn := makeTxnProto("pushee")
	pusherTxn := makeTxnProto("pusher")
	req := Request{
		Txn:       &pusherTxn,
		Timestamp: pusherTxn.ReadTimestamp,
	}
	keyA := roachpb.Key("keyA")

	g.state = waitingState{
		kind:          waitFor,
		txn:           &pusheeTxn.TxnMeta,
		key:           keyA,
		held:          true,
		guardStrength: lock.None,
	}
	g.notify()

	ir.pushTxn = func(
		_ context.Context,
		pusheeArg *enginepb.TxnMeta,
		h kvpb.Header,
		pushType kvpb.PushTxnType,
	) (*roachpb.Transaction, bool, *Error) {
		resp := &roachpb.Transaction{TxnMeta: *pusheeArg, Status: roachpb.ABORTED}
		w.lt.(*mockLockTable).txnFinalizedFn = func(txn *roachpb.Transaction) {}
		// With VIR, AddReplicatedToResolveAndSignal will be called after
		// pushTxn returns, which handles signaling the guard. Transition
		// to doneWaiting so the next CurState returns doneWaiting.
		g.state = waitingState{kind: doneWaiting}
		return resp, false, nil
	}
	ir.resolveIntent = func(context.Context, roachpb.LockUpdate, intentresolver.ResolveOptions) *Error {
		t.Fatal("ResolveIntent should not be called when VIR is enabled")
		return nil
	}

	err := w.WaitOn(ctx, req, g)
	require.Nil(t, err)
}

func testWaitNoopUntilDone(t *testing.T, k waitKind, makeReq func() Request) {
	ctx := context.Background()
	w, _, g, _ := setupLockTableWaiterTest()
	defer w.stopper.Stop(ctx)

	txn := makeTxnProto("noop-wait-txn")
	g.state = waitingState{
		kind: k,
		txn:  &txn.TxnMeta,
	}
	g.notify()
	defer notifyUntilDone(t, g)()

	err := w.WaitOn(ctx, makeReq(), g)
	require.Nil(t, err)
}

func notifyUntilDone(t *testing.T, g *mockLockTableGuard) func() {
	// Set up an observer channel to detect when the current
	// waiting state is observed.
	g.stateObserved = make(chan struct{})
	done := make(chan struct{})
	go func() {
		<-g.stateObserved
		g.notify()
		<-g.stateObserved
		g.state = waitingState{kind: doneWaiting}
		g.notify()
		<-g.stateObserved
		close(done)
	}()
	return func() { <-done }
}

// TestLockTableWaiterWithErrorWaitPolicy tests the lockTableWaiter's behavior
// under different waiting states with an Error wait policy.
func TestLockTableWaiterWithErrorWaitPolicy(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)
	ctx := context.Background()

	uncertaintyLimit := hlc.Timestamp{WallTime: 15}
	makeReq := func() Request {
		txn := makeTxnProto("request")
		txn.GlobalUncertaintyLimit = uncertaintyLimit
		ba := &kvpb.BatchRequest{}
		ba.Txn = &txn
		ba.Timestamp = txn.ReadTimestamp
		ba.WaitPolicy = lock.WaitPolicy_Error
		return Request{
			Txn:        &txn,
			Timestamp:  ba.Timestamp,
			WaitPolicy: ba.WaitPolicy,
			Batch:      ba,
		}
	}
	makeHighPriReq := func() Request {
		req := makeReq()
		req.Txn.Priority = enginepb.MaxTxnPriority
		return req
	}

	// NOTE: lockTableWaiterTestClock < uncertaintyLimit
	expPushTS := lockTableWaiterTestClock

	t.Run("state", func(t *testing.T) {
		t.Run("waitFor", func(t *testing.T) {
			testErrorWaitPush(t, waitFor, makeReq, expPushTS, reasonWaitPolicy)
		})

		t.Run("waitFor high priority", func(t *testing.T) {
			testErrorWaitPush(t, waitFor, makeHighPriReq, expPushTS, reasonWaitPolicy)
		})

		t.Run("waitElsewhere", func(t *testing.T) {
			testErrorWaitPush(t, waitElsewhere, makeReq, expPushTS, reasonWaitPolicy)
		})

		t.Run("waitSelf", func(t *testing.T) {
			testWaitNoopUntilDone(t, waitSelf, makeReq)
		})

		t.Run("waitQueueMaxLengthExceeded", func(t *testing.T) {
			testErrorWaitPush(t, waitQueueMaxLengthExceeded, makeReq, dontExpectPush, reasonWaitQueueMaxLengthExceeded)
		})

		t.Run("doneWaiting", func(t *testing.T) {
			w, _, g, _ := setupLockTableWaiterTest()
			defer w.stopper.Stop(ctx)

			g.state = waitingState{kind: doneWaiting}
			g.notify()

			err := w.WaitOn(ctx, makeReq(), g)
			require.Nil(t, err)
		})
	})
}

var dontExpectPush = hlc.Timestamp{}

func testErrorWaitPush(
	t *testing.T,
	k waitKind,
	makeReq func() Request,
	expPushTS hlc.Timestamp,
	errReason kvpb.WriteIntentError_Reason,
) {
	ctx := context.Background()
	keyA := roachpb.Key("keyA")
	testutils.RunTrueAndFalse(t, "lockHeld", func(t *testing.T, lockHeld bool) {
		testutils.RunTrueAndFalse(t, "pusheeActive", func(t *testing.T, pusheeActive bool) {
			if !lockHeld && !pusheeActive {
				// !lockHeld means a lock claim, so is only possible when
				// pusheeActive is true.
				skip.IgnoreLint(t, "incompatible params")
			}

			w, ir, g, _ := setupLockTableWaiterTest()
			defer w.stopper.Stop(ctx)
			pusheeTxn := makeTxnProto("pushee")

			req := makeReq()
			g.state = waitingState{
				kind:          k,
				txn:           &pusheeTxn.TxnMeta,
				key:           keyA,
				held:          lockHeld,
				guardStrength: lock.None,
			}
			g.notify()

			// If expPushTS is empty, expect an error immediately.
			if expPushTS == dontExpectPush {
				err := w.WaitOn(ctx, req, g)
				require.NotNil(t, err)
				wiErr := new(kvpb.WriteIntentError)
				require.True(t, errors.As(err.GoError(), &wiErr))
				require.Equal(t, errReason, wiErr.Reason)
				return
			}

			// waitElsewhere does not cause a push if the lock is not held.
			// It returns immediately.
			if k == waitElsewhere && !lockHeld {
				err := w.WaitOn(ctx, req, g)
				require.Nil(t, err)
				return
			}

			ir.pushTxn = func(
				_ context.Context,
				pusheeArg *enginepb.TxnMeta,
				h kvpb.Header,
				pushType kvpb.PushTxnType,
			) (*roachpb.Transaction, bool, *Error) {
				require.Equal(t, &pusheeTxn.TxnMeta, pusheeArg)
				require.Equal(t, req.Txn, h.Txn)
				require.Equal(t, expPushTS, h.Timestamp)
				require.Equal(t, kvpb.PUSH_TIMESTAMP, pushType)

				resp := &roachpb.Transaction{TxnMeta: *pusheeArg, Status: roachpb.PENDING}
				if pusheeActive {
					return nil, false, kvpb.NewError(&kvpb.TransactionPushError{
						PusheeTxn: *resp,
					})
				}

				// Next, we'll try to resolve the lock now that we know the
				// holder is ABORTED.
				w.lt.(*mockLockTable).txnFinalizedFn = func(txn *roachpb.Transaction) {
					require.Equal(t, pusheeTxn.ID, txn.ID)
					require.Equal(t, roachpb.ABORTED, txn.Status)
				}
				ir.resolveIntent = func(_ context.Context, intent roachpb.LockUpdate, opts intentresolver.ResolveOptions) *Error {
					require.Equal(t, keyA, intent.Key)
					require.Equal(t, pusheeTxn.ID, intent.Txn.ID)
					require.Equal(t, roachpb.ABORTED, intent.Status)
					require.Zero(t, intent.ClockWhilePending)
					require.True(t, opts.Poison)
					require.Equal(t, hlc.Timestamp{}, opts.MinTimestamp)
					g.state = waitingState{kind: doneWaiting}
					g.notify()
					return nil
				}
				resp.Status = roachpb.ABORTED
				return resp, false, nil
			}

			err := w.WaitOn(ctx, req, g)
			if pusheeActive {
				require.NotNil(t, err)
				wiErr := new(kvpb.WriteIntentError)
				require.True(t, errors.As(err.GoError(), &wiErr))
				require.Equal(t, errReason, wiErr.Reason)
			} else {
				require.Nil(t, err)
			}
		})
	})
}

// TestLockTableWaiterWithLockTimeout tests the lockTableWaiter's behavior under
// different waiting states with a lock timeout.
func TestLockTableWaiterWithLockTimeout(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)
	ctx := context.Background()

	testutils.RunTrueAndFalse(t, "txn", func(t *testing.T, txn bool) {
		const lockTimeout = 1 * time.Millisecond
		makeReq := func() Request {
			txn := makeTxnProto("request")
			ba := &kvpb.BatchRequest{}
			ba.Txn = &txn
			ba.Timestamp = txn.ReadTimestamp
			ba.LockTimeout = lockTimeout
			return Request{
				Txn:         ba.Txn,
				Timestamp:   ba.Timestamp,
				LockTimeout: ba.LockTimeout,
				Batch:       ba,
			}
		}
		if !txn {
			makeReq = func() Request {
				ba := &kvpb.BatchRequest{}
				ba.Timestamp = hlc.Timestamp{WallTime: 10}
				ba.LockTimeout = lockTimeout
				return Request{
					Timestamp:   ba.Timestamp,
					LockTimeout: ba.LockTimeout,
					Batch:       ba,
				}
			}
		}

		t.Run("state", func(t *testing.T) {
			t.Run("waitFor", func(t *testing.T) {
				testWaitPushWithTimeout(t, waitFor, makeReq)
			})

			t.Run("waitElsewhere", func(t *testing.T) {
				testWaitPushWithTimeout(t, waitElsewhere, makeReq)
			})

			t.Run("waitSelf", func(t *testing.T) {
				testWaitNoopUntilDone(t, waitSelf, makeReq)
			})

			t.Run("waitQueueMaxLengthExceeded", func(t *testing.T) {
				testErrorWaitPush(t, waitQueueMaxLengthExceeded, makeReq, dontExpectPush, reasonWaitQueueMaxLengthExceeded)
			})

			t.Run("doneWaiting", func(t *testing.T) {
				w, _, g, _ := setupLockTableWaiterTest()
				defer w.stopper.Stop(ctx)

				g.state = waitingState{kind: doneWaiting}
				g.notify()

				err := w.WaitOn(ctx, makeReq(), g)
				require.Nil(t, err)
			})
		})
	})
}

func testWaitPushWithTimeout(t *testing.T, k waitKind, makeReq func() Request) {
	ctx := context.Background()
	keyA := roachpb.Key("keyA")
	testutils.RunTrueAndFalse(t, "lockHeld", func(t *testing.T, lockHeld bool) {
		testutils.RunTrueAndFalse(t, "pusheeActive", func(t *testing.T, pusheeActive bool) {
			testutils.RunTrueAndFalse(t, "timeoutBeforePush", func(t *testing.T, timeoutBeforePush bool) {
				if k == waitElsewhere && timeoutBeforePush {
					// waitElsewhere pushes immediately, so timeoutBeforePush is
					// irrelevant.
					skip.IgnoreLint(t, "incompatible params")
				}
				if !lockHeld && !pusheeActive {
					// !lockHeld means a lock is claimed, so is only possible when
					// pusheeActive is true.
					skip.IgnoreLint(t, "incompatible params")
				}

				w, ir, g, manual := setupLockTableWaiterTest()
				defer w.stopper.Stop(ctx)
				pusheeTxn := makeTxnProto("pushee")

				req := makeReq()
				g.state = waitingState{
					kind:          k,
					txn:           &pusheeTxn.TxnMeta,
					key:           keyA,
					held:          lockHeld,
					guardStrength: lock.Intent,
				}
				g.notify()

				// If the timeout should already be expired by the time that the
				// push is initiated, install a hook to manipulate the clock.
				if timeoutBeforePush {
					w.onPushTimer = func() {
						manual.Advance(req.LockTimeout)
					}
				}

				// waitElsewhere does not cause a push if the lock is not held.
				// It returns immediately.
				if !lockHeld && k == waitElsewhere {
					err := w.WaitOn(ctx, req, g)
					require.Nil(t, err)
					return
				}

				expBlockingPush := !timeoutBeforePush
				sawBlockingPush := false
				sawNonBlockingPush := false
				ir.pushTxn = func(
					ctx context.Context,
					pusheeArg *enginepb.TxnMeta,
					h kvpb.Header,
					pushType kvpb.PushTxnType,
				) (*roachpb.Transaction, bool, *Error) {
					require.Equal(t, &pusheeTxn.TxnMeta, pusheeArg)
					require.Equal(t, req.Txn, h.Txn)

					if expBlockingPush {
						require.Equal(t, kvpb.PUSH_ABORT, pushType)
						_, hasDeadline := ctx.Deadline()
						require.True(t, hasDeadline)
						sawBlockingPush = true
						expBlockingPush = false

						// Wait for the context to hit its timeout.
						<-ctx.Done()
						return nil, false, kvpb.NewError(ctx.Err())
					}

					require.Equal(t, kvpb.PUSH_ABORT, pushType)
					_, hasDeadline := ctx.Deadline()
					require.False(t, hasDeadline)
					sawNonBlockingPush = true
					require.Equal(t, lock.WaitPolicy_Error, h.WaitPolicy)

					resp := &roachpb.Transaction{TxnMeta: *pusheeArg, Status: roachpb.PENDING}
					if pusheeActive {
						return nil, false, kvpb.NewError(&kvpb.TransactionPushError{
							PusheeTxn: *resp,
						})
					}

					// Next, we'll try to resolve the lock now that we know the
					// holder is ABORTED.
					w.lt.(*mockLockTable).txnFinalizedFn = func(txn *roachpb.Transaction) {
						require.Equal(t, pusheeTxn.ID, txn.ID)
						require.Equal(t, roachpb.ABORTED, txn.Status)
					}
					ir.resolveIntent = func(_ context.Context, intent roachpb.LockUpdate, opts intentresolver.ResolveOptions) *Error {
						require.Equal(t, keyA, intent.Key)
						require.Equal(t, pusheeTxn.ID, intent.Txn.ID)
						require.Equal(t, roachpb.ABORTED, intent.Status)
						require.Zero(t, intent.ClockWhilePending)
						require.True(t, opts.Poison)
						require.Equal(t, hlc.Timestamp{}, opts.MinTimestamp)
						g.state = waitingState{kind: doneWaiting}
						g.notify()
						return nil
					}
					resp.Status = roachpb.ABORTED
					return resp, false, nil
				}

				err := w.WaitOn(ctx, req, g)
				if pusheeActive {
					require.NotNil(t, err)
					wiErr := new(kvpb.WriteIntentError)
					require.True(t, errors.As(err.GoError(), &wiErr))
					require.Equal(t, reasonLockTimeout, wiErr.Reason)
				} else {
					require.Nil(t, err)
				}
				require.Equal(t, !timeoutBeforePush, sawBlockingPush)
				require.True(t, sawNonBlockingPush)
			})
		})
	})
}

// churnHarness drives a lockTableWaiter through a series of waitFor states, as
// seen by a request whose lock wait-queue state keeps changing, for the
// TestLockTableWaiter*SurvivesChurn tests.
//
// The waiter's deadlock/liveness push delay and lock timeouts in these tests
// are an hour or more, so a real timer armed for (any part of) one never fires
// during a test. Instead, the manual clock is advanced by churnInterval every
// time the waiter observes a waitFor state (except the first). The waiter acts
// on a deadline during a test only if it determines that the deadline has
// passed, in which case it acts without arming a timer.
type churnHarness struct {
	w *lockTableWaiterImpl
	g *mockLockTableGuard
	// conflict returns the conflict that the waiter waits on at waitFor
	// observation obs, counting from 0.
	conflict func(obs int) churnConflict
	// obs is the number of waitFor observations so far.
	obs int
	// pushes are the indexes of the waitFor observations at which the waiter
	// pushed.
	pushes []int
	// pushStarted is signaled when a blocking push starts.
	pushStarted chan struct{}
}

type churnConflict struct {
	txn *roachpb.Transaction
	key roachpb.Key
}

const (
	churnInterval = 15 * time.Minute
	churnTimeout  = 45 * time.Second
	// churnPushedMsg is the error message of the final push in the push tests.
	churnPushedMsg = "test push completed"
)

func newChurnHarness(
	t *testing.T, pushDelay time.Duration, conflict func(obs int) churnConflict,
) (*churnHarness, *mockIntentResolver) {
	w, ir, g, manual := setupLockTableWaiterTest()
	LockTableDeadlockOrLivenessDetectionPushDelay.Override(context.Background(), &w.st.SV, pushDelay)
	h := &churnHarness{w: w, g: g, conflict: conflict, pushStarted: make(chan struct{}, 1)}
	g.stateObserved = make(chan struct{})
	g.onCurState = func(s waitingState) {
		if s.kind != waitFor {
			return
		}
		if h.obs > 0 {
			manual.Advance(churnInterval)
		}
		h.obs++
	}
	return h, ir
}

// blockingPushes makes the waiter's first n pushes block until a lock
// wait-queue state transition cancels them, like a push waiting in the txn
// wait-queue would, and its next push fail with churnPushedMsg, so that WaitOn
// returns.
func (h *churnHarness) blockingPushes(t *testing.T, ir *mockIntentResolver, n int) {
	ir.pushTxn = func(
		ctx context.Context, pushee *enginepb.TxnMeta, _ kvpb.Header, _ kvpb.PushTxnType,
	) (*roachpb.Transaction, bool, *Error) {
		obs := h.obs - 1
		require.Equal(t, h.conflict(obs).txn.ID, pushee.ID, "observation %d", obs)
		h.pushes = append(h.pushes, obs)
		if len(h.pushes) <= n {
			h.pushStarted <- struct{}{}
			<-ctx.Done()
			return nil, false, kvpb.NewError(ctx.Err())
		}
		return nil, false, kvpb.NewError(errors.New(churnPushedMsg))
	}
}

func (h *churnHarness) setState(obs int) {
	c := h.conflict(obs)
	h.g.state = waitingState{
		kind:          waitFor,
		txn:           &c.txn.TxnMeta,
		key:           c.key,
		held:          true,
		guardStrength: lock.Intent,
	}
}

// startWaitOn runs WaitOn on a separate goroutine. The returned cleanup
// function cancels it and waits for it to exit.
func (h *churnHarness) startWaitOn(req Request) (errC chan *Error, cleanup func()) {
	ctx, cancel := context.WithCancel(context.Background())
	errC = make(chan *Error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		errC <- h.w.WaitOn(ctx, req, h.g)
	}()
	return errC, func() {
		cancel()
		for {
			select {
			case <-h.g.stateObserved:
			case <-done:
				return
			}
		}
	}
}

// awaitObs waits for WaitOn to observe the guard's state, failing if it
// returns first.
func (h *churnHarness) awaitObs(t *testing.T, errC chan *Error) {
	select {
	case <-h.g.stateObserved:
	case err := <-errC:
		t.Fatalf("WaitOn returned after %d waitFor observations, pushes at %v: %v",
			h.obs, h.pushes, err)
	case <-time.After(churnTimeout):
		t.Fatalf("timed out waiting for state observation")
	}
}

// awaitReturn waits for WaitOn to return without further state transitions.
func (h *churnHarness) awaitReturn(t *testing.T, errC chan *Error) *Error {
	select {
	case err := <-errC:
		return err
	case <-time.After(churnTimeout):
		t.Fatalf("WaitOn still waiting after %d waitFor observations spanning %s; pushes at %v",
			h.obs, time.Duration(h.obs-1)*churnInterval, h.pushes)
		return nil
	}
}

// runInOneWaitOn runs a single WaitOn call that observes a waitFor state on
// h.conflict(i) for each observation i, up to and including observation last.
// The waiter is expected to start a blocking push (see blockingPushes) right
// after each observation in blockingPushObs, and to return right after
// observation last. It returns WaitOn's result.
func (h *churnHarness) runInOneWaitOn(
	t *testing.T, req Request, blockingPushObs []int, last int,
) *Error {
	h.setState(0)
	h.g.notify()
	errC, cleanup := h.startWaitOn(req)
	defer cleanup()
	for i := 0; i <= last; i++ {
		if i > 0 {
			h.setState(i)
			h.g.notify()
		}
		h.awaitObs(t, errC)
		if slices.Contains(blockingPushObs, i) {
			select {
			case <-h.pushStarted:
			case <-time.After(churnTimeout):
				t.Fatalf("no push after %d waitFor observations spanning %s; pushes at %v",
					h.obs, time.Duration(h.obs-1)*churnInterval, h.pushes)
			}
		}
	}
	return h.awaitReturn(t, errC)
}

// runAcrossWaitOn runs a WaitOn call for each observation i, up to and
// including observation last, on the same guard. Each call observes a waitFor
// state on h.conflict(i). Before observation last, the request then stops
// waiting (doneWaiting) and WaitOn returns, as if the request were sequenced
// again and found the conflict again. The call for observation last is
// expected to return on its own. It returns that call's result.
func (h *churnHarness) runAcrossWaitOn(t *testing.T, req Request, last int) *Error {
	var res *Error
	for i := 0; i <= last; i++ {
		func() {
			h.setState(i)
			h.g.notify()
			errC, cleanup := h.startWaitOn(req)
			defer cleanup()
			h.awaitObs(t, errC)
			if i == last {
				res = h.awaitReturn(t, errC)
				return
			}
			h.g.state = waitingState{kind: doneWaiting}
			h.g.notify()
			h.awaitObs(t, errC)
			require.Nil(t, <-errC)
		}()
	}
	return res
}

func makeChurnReq(lockTimeout time.Duration) Request {
	txn := makeTxnProto("request")
	ba := &kvpb.BatchRequest{}
	ba.Txn = &txn
	ba.Timestamp = txn.ReadTimestamp
	return Request{
		Txn:         &txn,
		Timestamp:   ba.Timestamp,
		LockTimeout: lockTimeout,
		Batch:       ba,
	}
}

// TestLockTableWaiterPushDeadlineSurvivesChurn tests that a waiting request
// pushes the transaction it is waiting on once the deadlock/liveness push delay
// has elapsed since it started waiting on that transaction, even if it sees
// lock wait-queue state transitions more often than once per delay. This is a
// regression test for #176187, where a request waiting on a lock re-entered the
// lock's wait-queue every 15-20ms, restarted its 100ms push delay each time,
// and never pushed, so a deadlock between its transaction and the lock holder
// was never detected.
func TestLockTableWaiterPushDeadlineSurvivesChurn(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	const pushDelay = time.Hour
	// The index of the waitFor observation, counting from 0, at which pushDelay
	// has elapsed since the first observation.
	const pushObs = int(pushDelay / churnInterval)
	keyA := roachpb.Key("keyA")
	pusheeA := makeTxnProto("pusheeA")
	pusheeB := makeTxnProto("pusheeB")
	onA := func(int) churnConflict { return churnConflict{txn: &pusheeA, key: keyA} }

	// run runs the waiter with the given conflicts and checks that it pushes
	// exactly at the observations in expPushObs. All pushes but the last block
	// until cancelled by the next state transition.
	run := func(
		t *testing.T, conflict func(int) churnConflict, acrossWaitOn bool, expPushObs []int,
	) {
		h, ir := newChurnHarness(t, pushDelay, conflict)
		defer h.w.stopper.Stop(context.Background())
		blocking := expPushObs[:len(expPushObs)-1]
		h.blockingPushes(t, ir, len(blocking))
		last := expPushObs[len(expPushObs)-1]
		var err *Error
		if acrossWaitOn {
			err = h.runAcrossWaitOn(t, makeChurnReq(0), last)
		} else {
			err = h.runInOneWaitOn(t, makeChurnReq(0), blocking, last)
		}
		require.NotNil(t, err)
		require.ErrorContains(t, err.GoError(), churnPushedMsg)
		require.Equal(t, expPushObs, h.pushes)
	}

	// The request is woken up repeatedly while waiting on the same transaction,
	// within a single WaitOn call.
	t.Run("same WaitOn call", func(t *testing.T) {
		run(t, onA, false /* acrossWaitOn */, []int{pushObs})
	})

	// The request stops waiting (doneWaiting) after each observation, is
	// sequenced again with the same guard, finds the same transaction's lock
	// and calls WaitOn again. This is the sequence seen in #176187.
	t.Run("across WaitOn calls", func(t *testing.T) {
		run(t, onA, true /* acrossWaitOn */, []int{pushObs})
	})

	// The request waits on txn A for less than the push delay, then on txn B.
	// B is pushed one push delay after the request started waiting on it.
	t.Run("new txn gets a full delay", func(t *testing.T) {
		const switchObs = pushObs - 1
		conflict := func(obs int) churnConflict {
			if obs < switchObs {
				return churnConflict{txn: &pusheeA, key: keyA}
			}
			return churnConflict{txn: &pusheeB, key: keyA}
		}
		run(t, conflict, false /* acrossWaitOn */, []int{switchObs + pushObs})
	})

	// The request alternates between waiting on txns A and B, e.g. between a
	// lock holder and a request that has claimed the lock after the lock was
	// removed from the lock table. A is pushed one push delay after the request
	// first started waiting on it.
	t.Run("alternating txns", func(t *testing.T) {
		conflict := func(obs int) churnConflict {
			if obs%2 == 0 {
				return churnConflict{txn: &pusheeA, key: keyA}
			}
			return churnConflict{txn: &pusheeB, key: keyA}
		}
		require.Zero(t, pushObs%2)
		run(t, conflict, true /* acrossWaitOn */, []int{pushObs})
	})

	// The request pushes, the push is cancelled by a state transition, and the
	// request keeps waiting on the same transaction. It waits a full push
	// delay, counted from that state transition, before pushing again.
	t.Run("full delay after push", func(t *testing.T) {
		run(t, onA, false /* acrossWaitOn */, []int{pushObs, 2*pushObs + 1})
	})
}

// TestLockTableWaiterLockTimeoutSurvivesChurn tests that a waiting request with
// a lock timeout stops waiting on a lock once the lock timeout has elapsed since
// it started waiting on that lock, even if it sees lock wait-queue state
// transitions more often than once per lock timeout. See
// TestLockTableWaiterPushDeadlineSurvivesChurn.
func TestLockTableWaiterLockTimeoutSurvivesChurn(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	const lockTimeout = time.Hour
	// Longer than any test runs on the manual clock, so that the waiter never
	// pushes for deadlock or liveness detection.
	const pushDelay = 100 * time.Hour
	// The index of the waitFor observation, counting from 0, at which
	// lockTimeout has elapsed since the first observation.
	const timeoutObs = int(lockTimeout / churnInterval)
	keyA, keyB := roachpb.Key("keyA"), roachpb.Key("keyB")
	pusheeA := makeTxnProto("pusheeA")
	pusheeB := makeTxnProto("pusheeB")
	onA := func(int) churnConflict { return churnConflict{txn: &pusheeA, key: keyA} }

	// run runs the waiter with the given conflicts and checks that it times
	// out at observation expTimeoutObs.
	run := func(
		t *testing.T, conflict func(int) churnConflict, acrossWaitOn bool, expTimeoutObs int,
	) {
		h, ir := newChurnHarness(t, pushDelay, conflict)
		defer h.w.stopper.Stop(context.Background())
		// When the lock timeout expires, the waiter pushes the conflicting txn
		// without waiting, finds it active, and returns a lock timeout error.
		ir.pushTxn = func(
			_ context.Context, pushee *enginepb.TxnMeta, hdr kvpb.Header, _ kvpb.PushTxnType,
		) (*roachpb.Transaction, bool, *Error) {
			obs := h.obs - 1
			require.Equal(t, h.conflict(obs).txn.ID, pushee.ID, "observation %d", obs)
			require.Equal(t, lock.WaitPolicy_Error, hdr.WaitPolicy)
			h.pushes = append(h.pushes, obs)
			return nil, false, kvpb.NewError(&kvpb.TransactionPushError{
				PusheeTxn: roachpb.Transaction{TxnMeta: *pushee, Status: roachpb.PENDING},
			})
		}
		req := makeChurnReq(lockTimeout)
		var err *Error
		if acrossWaitOn {
			err = h.runAcrossWaitOn(t, req, expTimeoutObs)
		} else {
			err = h.runInOneWaitOn(t, req, nil /* blockingPushObs */, expTimeoutObs)
		}
		require.NotNil(t, err)
		wiErr := new(kvpb.WriteIntentError)
		require.True(t, errors.As(err.GoError(), &wiErr), "%v", err)
		require.Equal(t, reasonLockTimeout, wiErr.Reason)
		require.Equal(t, []int{expTimeoutObs}, h.pushes)
	}

	t.Run("same WaitOn call", func(t *testing.T) {
		run(t, onA, false /* acrossWaitOn */, timeoutObs)
	})

	t.Run("across WaitOn calls", func(t *testing.T) {
		run(t, onA, true /* acrossWaitOn */, timeoutObs)
	})

	// The request waits on txn A at keyA, then on txn A at keyB. The lock at
	// keyB times out one lock timeout after the request started waiting on it.
	t.Run("new key gets a full timeout", func(t *testing.T) {
		const switchObs = timeoutObs - 1
		conflict := func(obs int) churnConflict {
			if obs < switchObs {
				return churnConflict{txn: &pusheeA, key: keyA}
			}
			return churnConflict{txn: &pusheeA, key: keyB}
		}
		run(t, conflict, true /* acrossWaitOn */, switchObs+timeoutObs)
	})

	// The request alternates between waiting on txns A and B at keyA. The lock
	// held by A times out one lock timeout after the request first started
	// waiting on it.
	t.Run("alternating txns", func(t *testing.T) {
		conflict := func(obs int) churnConflict {
			if obs%2 == 0 {
				return churnConflict{txn: &pusheeA, key: keyA}
			}
			return churnConflict{txn: &pusheeB, key: keyA}
		}
		require.Zero(t, timeoutObs%2)
		run(t, conflict, false /* acrossWaitOn */, timeoutObs)
	})
}

// TestWaitDeadlines tests that waitDeadlines remembers deadlines per conflict,
// unsets them on reset, and overwrites entries when full.
func TestWaitDeadlines(t *testing.T) {
	defer leaktest.AfterTest(t)()
	var d waitDeadlines
	t0 := timeutil.Unix(1000, 0)
	const timeout = time.Second
	txns := make([]uuid.UUID, len(d.entries)+1)
	for i := range txns {
		txns[i] = uuid.MakeV4()
	}
	keyA, keyB := roachpb.Key("a"), roachpb.Key("b")

	// A new conflict gets a deadline of now plus timeout. The same conflict keeps
	// its deadline; another key or txn is another conflict.
	require.Equal(t, t0.Add(timeout), d.get(txns[0], keyA, t0, timeout))
	require.Equal(t, t0.Add(timeout), d.get(txns[0], keyA, t0.Add(time.Hour), timeout))
	require.Equal(t, t0.Add(2*timeout), d.get(txns[0], keyB, t0.Add(timeout), timeout))
	require.Equal(t, t0.Add(2*timeout), d.get(txns[1], keyA, t0.Add(timeout), timeout))
	require.Equal(t, t0.Add(timeout), d.get(txns[0], keyA, t0.Add(time.Hour), timeout))

	// Reset unsets the deadline for one conflict only.
	d.reset(txns[0], keyA)
	require.Equal(t, t0.Add(time.Hour+timeout), d.get(txns[0], keyA, t0.Add(time.Hour), timeout))
	require.Equal(t, t0.Add(2*timeout), d.get(txns[1], keyA, t0.Add(time.Hour), timeout))
	d.reset(txns[2], keyA) // not tracked; no-op

	// When full, a new conflict overwrites the entries in round-robin order,
	// starting with the first one set.
	d = waitDeadlines{}
	for i := range d.entries {
		d.get(txns[i], nil /* key */, t0, timeout)
	}
	later := t0.Add(time.Hour)
	require.Equal(t, later.Add(timeout), d.get(txns[len(d.entries)], nil /* key */, later, timeout))
	require.Nil(t, d.find(txns[0], nil /* key */))
	for _, txnID := range txns[1:] {
		require.NotNil(t, d.find(txnID, nil /* key */))
	}
}

// TestLockTableWaiterIntentResolverError tests that the lockTableWaiter
// propagates errors from its intent resolver when it pushes transactions
// or resolves their intents.
func TestLockTableWaiterIntentResolverError(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)
	ctx := context.Background()
	w, ir, g, _ := setupLockTableWaiterTest()
	defer w.stopper.Stop(ctx)

	err1 := kvpb.NewErrorf("error1")
	err2 := kvpb.NewErrorf("error2")

	txn := makeTxnProto("request")
	ba := &kvpb.BatchRequest{}
	ba.Txn = &txn
	ba.Timestamp = txn.ReadTimestamp
	req := Request{
		Txn:       ba.Txn,
		Timestamp: ba.Timestamp,
		Batch:     ba,
	}

	// Test with both synchronous and asynchronous pushes.
	// See the comments on pushLockTxn and pushRequestTxn.
	testutils.RunTrueAndFalse(t, "sync", func(t *testing.T, sync bool) {
		keyA := roachpb.Key("keyA")
		pusheeTxn := makeTxnProto("pushee")
		lockHeld := sync
		g.state = waitingState{
			kind:          waitFor,
			txn:           &pusheeTxn.TxnMeta,
			key:           keyA,
			held:          lockHeld,
			guardStrength: lock.Intent,
		}

		// Errors are propagated when observed while pushing transactions.
		g.notify()
		ir.pushTxn = func(
			_ context.Context, _ *enginepb.TxnMeta, _ kvpb.Header, _ kvpb.PushTxnType,
		) (*roachpb.Transaction, bool, *Error) {
			return nil, false, err1
		}
		err := w.WaitOn(ctx, req, g)
		require.Equal(t, err1, err)

		if lockHeld {
			// Errors are propagated when observed while resolving intents.
			g.notify()
			ir.pushTxn = func(
				_ context.Context, _ *enginepb.TxnMeta, _ kvpb.Header, _ kvpb.PushTxnType,
			) (*roachpb.Transaction, bool, *Error) {
				return &pusheeTxn, false, nil
			}
			ir.resolveIntent = func(_ context.Context, intent roachpb.LockUpdate, opts intentresolver.ResolveOptions) *Error {
				return err2
			}
			err = w.WaitOn(ctx, req, g)
			require.Equal(t, err2, err)
		}
	})
}

// TestLockTableWaiterDeferredIntentResolverError tests that the lockTableWaiter
// propagates errors from its intent resolver when it resolves intent batches.
func TestLockTableWaiterDeferredIntentResolverError(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)
	ctx := context.Background()
	w, ir, g, _ := setupLockTableWaiterTest()
	defer w.stopper.Stop(ctx)

	txn := makeTxnProto("request")
	ba := &kvpb.BatchRequest{}
	ba.Txn = &txn
	ba.Timestamp = txn.ReadTimestamp
	req := Request{
		Txn:       ba.Txn,
		Timestamp: ba.Timestamp,
		Batch:     ba,
	}
	keyA := roachpb.Key("keyA")
	pusheeTxn := makeTxnProto("pushee")
	// Make the pusheeTxn ABORTED so that the request avoids the transaction
	// record push and defers the intent resolution.
	pusheeTxn.Status = roachpb.ABORTED

	g.state = waitingState{
		kind:          doneWaiting,
		guardStrength: lock.Intent,
	}
	g.toResolve = []roachpb.LockUpdate{
		roachpb.MakeLockUpdate(&pusheeTxn, roachpb.Span{Key: keyA}),
	}
	g.notify()

	// Errors are propagated when observed while resolving batches of intents.
	err1 := kvpb.NewErrorf("error1")
	ir.resolveIntents = func(_ context.Context, intents []roachpb.LockUpdate, opts intentresolver.ResolveOptions) *Error {
		require.Len(t, intents, 1)
		require.Equal(t, keyA, intents[0].Key)
		require.Equal(t, pusheeTxn.ID, intents[0].Txn.ID)
		require.Equal(t, roachpb.ABORTED, intents[0].Status)
		require.Zero(t, intents[0].ClockWhilePending)
		require.True(t, opts.Poison)
		require.Equal(t, hlc.Timestamp{}, opts.MinTimestamp)
		return err1
	}
	err := w.WaitOn(ctx, req, g)
	require.Equal(t, err1, err)
}

func TestPendingTxnCache(t *testing.T) {
	var c pendingTxnCache
	const overflow = 4
	var txns [len(c.txns) + overflow]roachpb.Transaction
	for i := range txns {
		txns[i] = makeTxnProto(fmt.Sprintf("txn %d", i))
	}
	obs := roachpb.ObservedTimestamp{
		NodeID:    1,
		Timestamp: hlc.ClockTimestamp{WallTime: 1},
	}

	// Add each txn to the cache. Observe LRU eviction policy.
	for i := range txns {
		txn := &txns[i]
		c.add(txn, obs)
		for j, entryInCache := range c.txns {
			if j <= i {
				require.Equal(t, &txns[i-j], entryInCache.Txn)
			} else {
				require.Nil(t, entryInCache)
			}
		}
	}

	// Access each txn in the cache in reverse order.
	// Should reverse the order of the cache because of LRU policy.
	for i := len(txns) - 1; i >= 0; i-- {
		txn := &txns[i]
		entryInCache, ok := c.get(txn.ID)
		if i < overflow {
			// Expect overflow.
			require.Nil(t, entryInCache)
			require.False(t, ok)
		} else {
			// Should be in cache.
			require.Equal(t, txn, entryInCache.Txn)
			require.True(t, ok)
		}
	}

	// Cache should be in order again.
	for i, entryInCache := range c.txns {
		require.Equal(t, &txns[i+overflow], entryInCache.Txn)
	}
}

func TestPendingTxnCacheUpdatesTxn(t *testing.T) {
	var c pendingTxnCache
	obs := roachpb.ObservedTimestamp{
		NodeID:    1,
		Timestamp: hlc.ClockTimestamp{WallTime: 1},
	}

	// Add txn to cache.
	txnOrig := makeTxnProto("txn")
	c.add(txnOrig.Clone(), obs)
	entryInCache, ok := c.get(txnOrig.ID)
	require.True(t, ok)
	require.Equal(t, txnOrig.WriteTimestamp, entryInCache.Txn.WriteTimestamp)

	// Add pushed txn with higher write timestamp.
	txnPushed := txnOrig.Clone()
	txnPushed.WriteTimestamp.Forward(txnPushed.WriteTimestamp.Add(1, 0))
	c.add(txnPushed, obs)
	entryInCache, ok = c.get(txnOrig.ID)
	require.True(t, ok)
	require.NotEqual(t, txnOrig.WriteTimestamp, entryInCache.Txn.WriteTimestamp)
	require.Equal(t, txnPushed.WriteTimestamp, entryInCache.Txn.WriteTimestamp)

	// Re-add txn with lower timestamp. Timestamp should not regress.
	c.add(txnOrig.Clone(), obs)
	entryInCache, ok = c.get(txnOrig.ID)
	require.True(t, ok)
	require.NotEqual(t, txnOrig.WriteTimestamp, entryInCache.Txn.WriteTimestamp)
	require.Equal(t, txnPushed.WriteTimestamp, entryInCache.Txn.WriteTimestamp)
}

func TestPendingTxnCacheClockWhilePending(t *testing.T) {
	defer leaktest.AfterTest(t)()
	defer log.Scope(t).Close(t)

	makeObs := func(nodeID roachpb.NodeID, wallTime int64) roachpb.ObservedTimestamp {
		return roachpb.ObservedTimestamp{
			NodeID:    nodeID,
			Timestamp: hlc.ClockTimestamp{WallTime: wallTime},
		}
	}

	t.Run("new txn stores clock observation", func(t *testing.T) {
		var c pendingTxnCache
		txn := makeTxnProto("txn")
		obs := makeObs(1, 100)

		c.add(txn.Clone(), obs)
		entry, ok := c.get(txn.ID)
		require.True(t, ok)
		require.Equal(t, obs, entry.ClockWhilePending)
	})

	t.Run("empty observation panics", func(t *testing.T) {
		var c pendingTxnCache
		txn := makeTxnProto("txn")

		require.Panics(t, func() {
			c.add(txn.Clone(), roachpb.ObservedTimestamp{})
		})
	})

	t.Run("mismatched NodeID panics", func(t *testing.T) {
		var c pendingTxnCache
		txn1 := makeTxnProto("txn1")
		txn2 := makeTxnProto("txn2")

		c.add(txn1.Clone(), makeObs(1, 100))
		require.Panics(t, func() {
			c.add(txn2.Clone(), makeObs(2, 100))
		})
	})

	t.Run("newest ClockWhilePending observation is preserved when WriteTimestamp advances", func(t *testing.T) {
		var c pendingTxnCache
		txn := makeTxnProto("txn")
		obs1 := makeObs(1, 100)
		obs2 := makeObs(1, 200)

		// Add txn with older observation.
		c.add(txn.Clone(), obs1)

		// Add same txn with higher write timestamp but newer observation.
		// WriteTimestamp updates, and newer observation is kept.
		txnPushed := txn.Clone()
		txnPushed.WriteTimestamp = txnPushed.WriteTimestamp.Add(1, 0)
		c.add(txnPushed, obs2)

		entry, ok := c.get(txn.ID)
		require.True(t, ok)
		require.Equal(t, txnPushed.WriteTimestamp, entry.Txn.WriteTimestamp)
		require.Equal(t, obs2, entry.ClockWhilePending)
	})

	t.Run("newest ClockWhilePending wins when transaction doesn't change", func(t *testing.T) {
		var c pendingTxnCache
		txn := makeTxnProto("txn")
		obs1 := makeObs(1, 200)
		obs2 := makeObs(1, 100)

		// Add txn with newer observation.
		c.add(txn.Clone(), obs1)

		// Add same txn with older observation. Newer observation stays.
		c.add(txn.Clone(), obs2)

		entry, ok := c.get(txn.ID)
		require.True(t, ok)
		require.Equal(t, obs1, entry.ClockWhilePending)
	})
}

func BenchmarkPendingTxnCache(b *testing.B) {
	rng := rand.New(rand.NewSource(timeutil.Now().UnixNano()))
	var c pendingTxnCache
	var txns [len(c.txns) + 4]roachpb.Transaction
	for i := range txns {
		txns[i] = makeTxnProto(fmt.Sprintf("txn %d", i))
	}
	txnOps := make([]*roachpb.Transaction, b.N)
	for i := range txnOps {
		txnOps[i] = &txns[rng.Intn(len(txns))]
	}
	obs := roachpb.ObservedTimestamp{
		NodeID:    1,
		Timestamp: hlc.ClockTimestamp{WallTime: 1},
	}
	b.ResetTimer()
	for i, txnOp := range txnOps {
		if i%2 == 0 {
			c.add(txnOp, obs)
		} else {
			_, _ = c.get(txnOp.ID)
		}
	}
}

func TestFinalizedTxnCache(t *testing.T) {
	var c finalizedTxnCache
	const overflow = 4
	var txns [len(c.txns) + overflow]roachpb.Transaction
	for i := range txns {
		txns[i] = makeTxnProto(fmt.Sprintf("txn %d", i))
	}

	// Add each txn to the cache. Observe LRU eviction policy.
	for i := range txns {
		txn := &txns[i]
		c.add(txn)
		for j, txn := range c.txns {
			if j <= i {
				require.Equal(t, &txns[i-j], txn)
			} else {
				require.Nil(t, txn)
			}
		}
	}

	// Access each txn in the cache in reverse order.
	// Should reverse the order of the cache because of LRU policy.
	for i := len(txns) - 1; i >= 0; i-- {
		txn := &txns[i]
		entryInCache, ok := c.get(txn.ID)
		if i < overflow {
			// Expect overflow.
			require.Nil(t, entryInCache)
			require.False(t, ok)
		} else {
			// Should be in cache.
			require.Equal(t, txn, entryInCache)
			require.True(t, ok)
		}
	}

	// Cache should be in order again.
	for i, entryInCache := range c.txns {
		require.Equal(t, &txns[i+overflow], entryInCache)
	}
}

func TestFinalizedTxnCacheUpdatesTxn(t *testing.T) {
	var c finalizedTxnCache

	// Add txn to cache.
	txnOrig := makeTxnProto("txn")
	c.add(txnOrig.Clone())
	entryInCache, ok := c.get(txnOrig.ID)
	require.True(t, ok)
	require.Equal(t, txnOrig.WriteTimestamp, entryInCache.WriteTimestamp)

	// Add pushed txn with higher write timestamp.
	txnPushed := txnOrig.Clone()
	txnPushed.WriteTimestamp.Forward(txnPushed.WriteTimestamp.Add(1, 0))
	c.add(txnPushed)
	entryInCache, ok = c.get(txnOrig.ID)
	require.True(t, ok)
	require.NotEqual(t, txnOrig.WriteTimestamp, entryInCache.WriteTimestamp)
	require.Equal(t, txnPushed.WriteTimestamp, entryInCache.WriteTimestamp)

	// Re-add txn with lower timestamp. Timestamp should not regress.
	c.add(txnOrig.Clone())
	entryInCache, ok = c.get(txnOrig.ID)
	require.True(t, ok)
	require.NotEqual(t, txnOrig.WriteTimestamp, entryInCache.WriteTimestamp)
	require.Equal(t, txnPushed.WriteTimestamp, entryInCache.WriteTimestamp)
}

func BenchmarkFinalizedTxnCache(b *testing.B) {
	rng := rand.New(rand.NewSource(timeutil.Now().UnixNano()))
	var c finalizedTxnCache
	var txns [len(c.txns) + 4]roachpb.Transaction
	for i := range txns {
		txns[i] = makeTxnProto(fmt.Sprintf("txn %d", i))
	}
	txnOps := make([]*roachpb.Transaction, b.N)
	for i := range txnOps {
		txnOps[i] = &txns[rng.Intn(len(txns))]
	}
	b.ResetTimer()
	for i, txnOp := range txnOps {
		if i%2 == 0 {
			c.add(txnOp)
		} else {
			_, _ = c.get(txnOp.ID)
		}
	}
}

func TestContentionEventTracer(t *testing.T) {
	tr := tracing.NewTracer()
	ctx, sp := tr.StartSpanCtx(context.Background(), "foo", tracing.WithRecording(tracingpb.RecordingVerbose))
	defer sp.Finish()
	manual := timeutil.NewManualTime(timeutil.Unix(0, 123))
	clock := hlc.NewClockForTesting(manual)

	txn1 := makeTxnProto("foo")
	txn2 := makeTxnProto("bar")

	var events []*kvpb.ContentionEvent

	h := newContentionEventTracer(sp, clock)
	h.SetOnContentionEvent(func(ev *kvpb.ContentionEvent) {
		events = append(events, ev)
	})
	h.notify(ctx, waitingState{
		kind: waitFor,
		key:  roachpb.Key("a"),
		txn:  &txn1.TxnMeta,
	})
	require.Zero(t, h.tag.mu.lockWait)
	require.NotZero(t, h.tag.mu.waitStart)
	require.Empty(t, events)
	rec := sp.GetRecording(tracingpb.RecordingVerbose)
	lockTagGroup := rec[0].FindTagGroup(tagContentionTracer)
	require.NotNil(t, lockTagGroup)
	val, ok := lockTagGroup.FindTag(tagNumLocks)
	require.True(t, ok)
	require.Equal(t, "1", val)
	_, ok = lockTagGroup.FindTag(tagWaited)
	require.False(t, ok)
	val, ok = lockTagGroup.FindTag(tagWaitKey)
	require.True(t, ok)
	require.Equal(t, "\"a\"", val)
	val, ok = lockTagGroup.FindTag(tagWaitStart)
	require.True(t, ok)
	require.Equal(t, "00:00:00.1112", val)
	val, ok = lockTagGroup.FindTag(tagLockHolderTxn)
	require.True(t, ok)
	require.Equal(t, txn1.ID.String(), val)

	// Another event for the same txn/key should not mutate
	// or emit an event.
	prevNumLocks := h.tag.mu.numLocks
	manual.Advance(10)
	h.notify(ctx, waitingState{
		kind: waitFor,
		key:  roachpb.Key("a"),
		txn:  &txn1.TxnMeta,
	})
	require.Empty(t, events)
	require.Zero(t, h.tag.mu.lockWait)
	require.Equal(t, prevNumLocks, h.tag.mu.numLocks)

	// Another event for the same key but different txn should
	// emitLocked an event.
	manual.Advance(11)
	h.notify(ctx, waitingState{
		kind: waitFor,
		key:  roachpb.Key("a"),
		txn:  &txn2.TxnMeta,
	})
	require.Equal(t, time.Duration(21) /* 10+11 */, h.tag.mu.lockWait)
	require.Len(t, events, 1)
	ev := events[0]
	require.Equal(t, txn1.TxnMeta, ev.TxnMeta)
	require.Equal(t, roachpb.Key("a"), ev.Key)
	require.Equal(t, time.Duration(21) /* 10+11 */, ev.Duration)

	// Another event for the same txn but different key should
	// emit an event.
	manual.Advance(12)
	h.notify(ctx, waitingState{
		kind: waitFor,
		key:  roachpb.Key("b"),
		txn:  &txn2.TxnMeta,
	})
	require.Equal(t, time.Duration(33) /* 10+11+12 */, h.tag.mu.lockWait)
	require.Len(t, events, 2)
	ev = events[1]
	require.Equal(t, txn2.TxnMeta, ev.TxnMeta)
	require.Equal(t, roachpb.Key("a"), ev.Key)
	require.Equal(t, time.Duration(12), ev.Duration)

	manual.Advance(13)
	h.notify(ctx, waitingState{kind: doneWaiting})
	require.Equal(t, time.Duration(46) /* 10+11+12+13 */, h.tag.mu.lockWait)
	require.Len(t, events, 3)

	h.notify(ctx, waitingState{
		kind: waitFor,
		key:  roachpb.Key("b"),
		txn:  &txn1.TxnMeta,
	})
	manual.Advance(14)
	h.notify(ctx, waitingState{
		kind: doneWaiting,
	})
	require.Equal(t, time.Duration(60) /* 10+11+12+13+14 */, h.tag.mu.lockWait)
	require.Len(t, events, 4)
	rec = sp.GetRecording(tracingpb.RecordingVerbose)
	lockTagGroup = rec[0].FindTagGroup(tagContentionTracer)
	require.NotNil(t, lockTagGroup)
	val, ok = lockTagGroup.FindTag(tagNumLocks)
	require.True(t, ok)
	require.Equal(t, "4", val)
	_, ok = lockTagGroup.FindTag(tagWaited)
	require.True(t, ok)
	_, ok = lockTagGroup.FindTag(tagWaitKey)
	require.False(t, ok)
	_, ok = lockTagGroup.FindTag(tagWaitStart)
	require.False(t, ok)
	_, ok = lockTagGroup.FindTag(tagLockHolderTxn)
	require.False(t, ok)

	// Create a new tracer on the same span and check that the new tracer
	// incorporates the info of the old one.
	anotherTracer := newContentionEventTracer(sp, clock)
	require.NotZero(t, anotherTracer.tag.mu.numLocks)
	require.Equal(t, h.tag.mu.numLocks, anotherTracer.tag.mu.numLocks)
	require.Equal(t, h.tag.mu.lockWait, anotherTracer.tag.mu.lockWait)
}
