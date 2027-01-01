/*
Copyright 2027 The Dapr Authors
Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at
    http://www.apache.org/licenses/LICENSE-2.0
Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package orchestrator

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	actorapi "github.com/dapr/dapr/pkg/actors/api"
	remindersfake "github.com/dapr/dapr/pkg/actors/reminders/fake"
	routerfake "github.com/dapr/dapr/pkg/actors/router/fake"
	statefake "github.com/dapr/dapr/pkg/actors/state/fake"
	internalsv1pb "github.com/dapr/dapr/pkg/proto/internals/v1"
	wferrors "github.com/dapr/dapr/pkg/runtime/wfengine/errors"
	wfenginestate "github.com/dapr/dapr/pkg/runtime/wfengine/state"
	"github.com/dapr/dapr/pkg/runtime/wfengine/todo"
	"github.com/dapr/durabletask-go/api"
	"github.com/dapr/durabletask-go/api/protos"
	"github.com/dapr/durabletask-go/backend"
	"github.com/dapr/durabletask-go/backend/runtimestate"
)

// turnSteps records what a turn does to the outside, in order.
type turnSteps struct {
	lock  sync.Mutex
	steps []string

	saveErr, sendErr, janitorErr error
}

func (s *turnSteps) add(step string) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.steps = append(s.steps, step)
}

func (s *turnSteps) get() []string {
	s.lock.Lock()
	defer s.lock.Unlock()
	return append([]string{}, s.steps...)
}

// saveFirstTurn is durableTurn with every step recorded and saveFirst on.
func saveFirstTurn(t *testing.T, engine func(*backend.WorkflowWorkItem) bool) (*orchestrator, *turnSteps) {
	t.Helper()
	s := new(turnSteps)
	var o *orchestrator
	var durables <-chan *todo.Durable
	o, durables = durableTurn(t, func(wi *backend.WorkflowWorkItem) bool {
		<-durables // holds one turn's
		s.add("run")
		return engine(wi)
	}, func(context.Context) error {
		s.add("save")
		return s.saveErr
	})
	o.saveFirst = true
	o.router = routerfake.New().WithCallFn(func(_ context.Context, req *internalsv1pb.InternalInvokeRequest) (*internalsv1pb.InternalInvokeResponse, error) {
		step := "send " + req.GetMessage().GetMethod()
		if _, ok := req.GetMetadata()[todo.MetadataActivityLocalDrive]; ok {
			step += " without a reminder"
		}
		s.add(step)
		return new(internalsv1pb.InternalInvokeResponse), s.sendErr
	})
	o.messages.Router = o.router
	o.reminders = remindersfake.New().WithCreate(func(_ context.Context, req *actorapi.CreateReminderRequest) error {
		s.add("create " + req.Name)
		return s.janitorErr
	})
	return o, s
}

func schedulesTasks(ids ...int32) func(*backend.WorkflowWorkItem) bool {
	return func(wi *backend.WorkflowWorkItem) bool {
		for _, id := range ids {
			e := taskScheduledEvent(id)
			wi.State.NewEvents = append(wi.State.NewEvents, e)
			wi.State.PendingTasks = append(wi.State.PendingTasks, e)
		}
		return true
	}
}

func startsChild(wi *backend.WorkflowWorkItem) bool {
	wi.State.PendingMessages = append(wi.State.PendingMessages, &protos.WorkflowRuntimeStateMessage{
		HistoryEvent:     startedEvent(),
		TargetInstanceId: "child",
	})
	return true
}

func completesWorkflow(wi *backend.WorkflowWorkItem) bool {
	return runtimestate.AddEvent(wi.State, &protos.HistoryEvent{
		EventId:   -1,
		Timestamp: timestamppb.Now(),
		EventType: &protos.HistoryEvent_ExecutionCompleted{ExecutionCompleted: &protos.ExecutionCompletedEvent{
			WorkflowStatus: protos.OrchestrationStatus_ORCHESTRATION_STATUS_COMPLETED,
		}},
	}) == nil
}

// wake runs the turn of a new-event reminder.
func wake(t *testing.T, o *orchestrator) error {
	t.Helper()
	_, err := o.runWorkflow(t.Context(), &actorapi.Reminder{Name: "new-event-durable"})
	return err
}

// reload caches the state that a load of the saved rows would give.
func reload(o *orchestrator, history, inbox []*backend.HistoryEvent) {
	st := wfenginestate.NewState(wfenginestate.Options{AppID: "testapp", WorkflowActorType: "workflow", ActivityActorType: "activity"})
	for _, e := range history {
		st.AddToHistory(e)
	}
	for _, e := range inbox {
		st.AddToInbox(e)
	}
	o.state = st
	o.rstate = runtimestate.NewWorkflowRuntimeState(o.actorID, nil, history)
	o.ometa = o.ometaFromState(o.rstate, startedEvent().GetExecutionStarted())
}

const (
	sendActivity = "send " + todo.ExecuteActivityMethod
	sendChild    = "send " + todo.CreateWorkflowInstanceMethod
	armJanitor   = "create " + janitorReminderName
)

func raised() *backend.HistoryEvent {
	return &protos.HistoryEvent{
		EventId: -1, Timestamp: timestamppb.Now(),
		EventType: &protos.HistoryEvent_EventRaised{EventRaised: &protos.EventRaisedEvent{Name: "go"}},
	}
}

func Test_runWorkflow_saveFirst_order(t *testing.T) {
	t.Parallel()

	both := func(fns ...func(*backend.WorkflowWorkItem) bool) func(*backend.WorkflowWorkItem) bool {
		return func(wi *backend.WorkflowWorkItem) bool {
			for _, fn := range fns {
				if !fn(wi) {
					return false
				}
			}
			return true
		}
	}

	for name, tc := range map[string]struct {
		off      bool
		fastPath bool
		janitor  error
		engine   func(*backend.WorkflowWorkItem) bool
		exp      []string
	}{
		"activities": {
			engine: schedulesTasks(0, 1),
			exp:    []string{"run", "save", sendActivity, sendActivity},
		},
		"activities with the switch off": {
			off: true, engine: schedulesTasks(0, 1),
			exp: []string{"run", sendActivity, sendActivity, "save"},
		},
		"nothing to send": {
			engine: schedulesTasks(),
			exp:    []string{"run", "save"},
		},
		"activity and child workflow keep the old order": {
			engine: both(schedulesTasks(0), startsChild),
			exp:    []string{"run", sendActivity, sendChild, "save"},
		},
		"child workflow keeps the old order": {
			engine: startsChild,
			exp:    []string{"run", sendChild, "save"},
		},
		"activity of a completing turn keeps the old order": {
			engine: both(schedulesTasks(0), completesWorkflow),
			exp:    []string{"run", sendActivity, "save"},
		},
		"the fast path arms the janitor before the save": {
			fastPath: true, engine: schedulesTasks(0),
			exp: []string{"run", armJanitor, "save", sendActivity + " without a reminder"},
		},
		"the fast path without a janitor keeps the old order": {
			fastPath: true, janitor: status.Error(codes.ResourceExhausted, "no"), engine: schedulesTasks(0),
			exp: []string{"run", armJanitor, sendActivity, "save"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			o, s := saveFirstTurn(t, tc.engine)
			o.saveFirst = !tc.off
			o.fastPath = tc.fastPath
			s.janitorErr = tc.janitor
			require.NoError(t, wake(t, o))
			assert.Equal(t, tc.exp, s.get())
			assert.Zero(t, o.unsavedSince)
			assert.Equal(t, tc.off, o.dispatchInDoubt, "every send was accepted, so nothing is in doubt")
		})
	}
}

// The time without a save counts from the first send, over failed saves.
func Test_runWorkflow_sendFirst_unsavedSince(t *testing.T) {
	t.Parallel()

	o, s := saveFirstTurn(t, schedulesTasks(0))
	o.saveFirst = false
	s.saveErr = errors.New("state store unavailable")
	require.Error(t, wake(t, o))
	first := o.unsavedSince
	require.False(t, first.IsZero())

	reload(o, []*backend.HistoryEvent{startedEvent()}, []*backend.HistoryEvent{raised()})
	require.Error(t, wake(t, o))
	assert.Equal(t, first, o.unsavedSince)

	reload(o, []*backend.HistoryEvent{startedEvent()}, []*backend.HistoryEvent{raised()})
	s.saveErr = nil
	require.NoError(t, o.signAndSaveState(t.Context(), o.state), "a save of the inbox does not save the sends")
	assert.Equal(t, first, o.unsavedSince)
	require.NoError(t, wake(t, o))
	assert.Zero(t, o.unsavedSince)
}

func Test_runWorkflow_saveFirst_failedSave(t *testing.T) {
	t.Parallel()

	t.Run("nothing is sent when the save fails", func(t *testing.T) {
		t.Parallel()
		o, s := saveFirstTurn(t, schedulesTasks(0))
		o.dispatchInDoubt = false
		s.saveErr = errors.New("state store unavailable")
		require.ErrorIs(t, wake(t, o), s.saveErr)
		assert.Equal(t, []string{"run", "save"}, s.get())
		assert.True(t, o.dispatchInDoubt, "the save may have landed")
	})

	// The row reads back empty after the save and the read that confirms it
	// fails: saved, with an error.
	t.Run("a save whose answer is lost leaves its activity to the janitor", func(t *testing.T) {
		t.Parallel()
		o, s := saveFirstTurn(t, schedulesTasks(0))
		o.dispatchInDoubt = false
		var reads int
		o.actorState.(*statefake.Fake).WithGetFn(func(context.Context, *actorapi.GetStateRequest, bool) (*actorapi.StateResponse, error) {
			if reads++; reads == 1 {
				return new(actorapi.StateResponse), nil
			}
			return nil, errors.New("state store unavailable")
		})
		o.state.SetMetadataETag(new("1"))
		require.ErrorContains(t, wake(t, o), "failed to confirm the metadata row after save")

		o.actorState.(*statefake.Fake).WithGetFn(func(context.Context, *actorapi.GetStateRequest, bool) (*actorapi.StateResponse, error) {
			return nil, nil
		})
		reload(o, []*backend.HistoryEvent{startedEvent(), taskScheduledEvent(0)}, nil)
		cached(t, o)
		require.NoError(t, wake(t, o))
		assert.Equal(t, []string{"run", "save", armJanitor}, s.get())
		assert.False(t, o.dispatchInDoubt)
	})
}

// cached serves the metadata row that matches the cached state, so an
// empty-inbox wake does not reload.
func cached(t *testing.T, o *orchestrator) {
	t.Helper()
	md, err := o.state.GetSaveRequest(o.actorID)
	require.NoError(t, err)
	for _, op := range md.Operations {
		if up, ok := op.Request.(actorapi.TransactionalUpsert); ok && up.Key == wfenginestate.MetadataKey {
			data, ok := up.Value.([]byte)
			require.True(t, ok)
			o.state.SetMetadataETag(new("1"))
			o.actorState.(*statefake.Fake).WithGetFn(func(context.Context, *actorapi.GetStateRequest, bool) (*actorapi.StateResponse, error) {
				return &actorapi.StateResponse{Data: data, ETag: new("1")}, nil
			})
			return
		}
	}
	require.Fail(t, "no metadata row")
}

func Test_runWorkflow_saveFirst_failedSend(t *testing.T) {
	t.Parallel()

	o, s := saveFirstTurn(t, schedulesTasks(0, 1))
	s.sendErr = errors.New("the app is not available")
	err := wake(t, o)
	require.ErrorContains(t, err, s.sendErr.Error())
	assert.True(t, wferrors.IsRecoverable(err), "the driving reminder must return")
	assert.Equal(t, []string{"run", "save", sendActivity, sendActivity}, s.get(), "a refused send must not stop the next one")
	assert.True(t, o.dispatchInDoubt)
	require.NotNil(t, o.state, "the turn is saved, so its cache stays")
	require.Empty(t, o.state.Inbox)

	// The reminder returns to an empty inbox.
	cached(t, o)
	s.janitorErr = status.Error(codes.ResourceExhausted, "no")
	err = wake(t, o)
	require.ErrorContains(t, err, s.janitorErr.Error(), "acknowledged with nobody left who knows of the activities")
	assert.True(t, wferrors.IsRecoverable(err))
	assert.True(t, o.dispatchInDoubt)

	s.janitorErr = nil
	require.NoError(t, wake(t, o))
	assert.False(t, o.dispatchInDoubt)
	require.NoError(t, wake(t, o))
	assert.Equal(t, []string{"run", "save", sendActivity, sendActivity, armJanitor, armJanitor}, s.get(), "the janitor is armed once and the turn does not run again")
}

func Test_runWorkflow_saveFirst_newActor(t *testing.T) {
	t.Parallel()

	open := []*backend.HistoryEvent{startedEvent(), taskScheduledEvent(0), taskScheduledEvent(1)}

	for name, tc := range map[string]struct {
		setup   func(*orchestrator, *turnSteps)
		history []*backend.HistoryEvent
		inbox   []*backend.HistoryEvent
		exp     []string
		expErr  bool
	}{
		"an open activity arms the janitor before the turn": {
			history: open, inbox: []*backend.HistoryEvent{taskFailedEvent(0)},
			exp: []string{armJanitor, "run", "save"},
		},
		"the turn does not run when the janitor cannot be armed": {
			setup:   func(_ *orchestrator, s *turnSteps) { s.janitorErr = status.Error(codes.ResourceExhausted, "no") },
			history: open, inbox: []*backend.HistoryEvent{taskFailedEvent(0)},
			exp: []string{armJanitor}, expErr: true,
		},
		"results of every activity are waiting": {
			history: open, inbox: []*backend.HistoryEvent{taskFailedEvent(0), taskFailedEvent(1)},
			exp: []string{"run", "save"},
		},
		"a held result of the last open activity": {
			setup: func(o *orchestrator, _ *turnSteps) {
				o.foldPending = []*foldEntry{{event: taskFailedEvent(1), gen: o.state.Generation, committed: make(chan struct{})}}
			},
			history: open, inbox: []*backend.HistoryEvent{taskFailedEvent(0)},
			exp: []string{"run", "save"},
		},
		"an empty inbox that cannot be confirmed": {
			setup: func(o *orchestrator, _ *turnSteps) {
				o.state.SetMetadataETag(new("1"))
				o.actorState.(*statefake.Fake).WithGetFn(func(context.Context, *actorapi.GetStateRequest, bool) (*actorapi.StateResponse, error) {
					return nil, errors.New("state store unavailable")
				})
			},
			history: open, exp: []string{}, expErr: true,
		},
		"an instance purged meanwhile": {
			setup: func(o *orchestrator, _ *turnSteps) {
				o.actorState.(*statefake.Fake).WithGetFn(func(context.Context, *actorapi.GetStateRequest, bool) (*actorapi.StateResponse, error) {
					return new(actorapi.StateResponse), nil
				})
			},
			history: open, exp: []string{},
		},
		"no activity": {
			history: []*backend.HistoryEvent{startedEvent()}, inbox: []*backend.HistoryEvent{raised()},
			exp: []string{"run", "save"},
		},
		"an actor that sent them itself": {
			setup:   func(o *orchestrator, _ *turnSteps) { o.dispatchInDoubt = false },
			history: open, inbox: []*backend.HistoryEvent{taskFailedEvent(0)},
			exp: []string{"run", "save"},
		},
		"the switch is off": {
			setup:   func(o *orchestrator, _ *turnSteps) { o.saveFirst = false },
			history: open, inbox: []*backend.HistoryEvent{taskFailedEvent(0)},
			exp: []string{"run", "save"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			o, s := saveFirstTurn(t, completes)
			require.True(t, o.dispatchInDoubt, "a new actor cannot know what was sent")
			reload(o, tc.history, tc.inbox)
			if tc.setup != nil {
				tc.setup(o, s)
			}
			err := wake(t, o)
			assert.Equal(t, tc.expErr, err != nil, "%v", err)
			assert.Equal(t, tc.exp, s.get())
		})
	}
}

// A workflow may complete without waiting for an activity: nothing is owed.
func Test_settleDispatchInDoubt_completed(t *testing.T) {
	t.Parallel()

	o, s := saveFirstTurn(t, completes)
	done := &protos.HistoryEvent{EventId: -1, Timestamp: timestamppb.Now(), EventType: &protos.HistoryEvent_ExecutionCompleted{ExecutionCompleted: new(protos.ExecutionCompletedEvent)}}
	reload(o, []*backend.HistoryEvent{startedEvent(), taskScheduledEvent(0), done}, nil)
	require.NoError(t, o.settleDispatchInDoubt(t.Context(), o.state))
	assert.Empty(t, s.get())
}

// The instance a resident actor held was purged and its ID used again on
// another daprd: what this actor sent was for the old one.
func Test_resetForPurgedInstance_dispatchInDoubt(t *testing.T) {
	t.Parallel()

	o, _ := saveFirstTurn(t, completes)
	o.dispatchInDoubt = false
	o.resetForPurgedInstance()
	assert.True(t, o.dispatchInDoubt)
}

func Test_runWorkflow_saveFirst_oversize(t *testing.T) {
	t.Parallel()

	for name, resolved := range map[string]bool{"an oversized activity stalls the workflow unsent": false, "not when its result is there": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			o, s := saveFirstTurn(t, func(wi *backend.WorkflowWorkItem) bool {
				schedulesTasks(0, 1)(wi)
				wi.State.PendingTasks[1].GetTaskScheduled().Input = wrapperspb.String(string(make([]byte, 2000)))
				if resolved {
					wi.State.NewEvents = append(wi.State.NewEvents, taskFailedEvent(1))
				}
				return true
			})
			o.maxRequestBodySize = 1000
			if resolved {
				require.NoError(t, wake(t, o))
				assert.Equal(t, []string{"run", "save", sendActivity}, s.get())
				return
			}

			ctx, cancel := context.WithCancel(t.Context())
			errCh := make(chan error, 1)
			go func() {
				_, err := o.runWorkflow(ctx, &actorapi.Reminder{Name: "new-event-durable"})
				errCh <- err
			}()
			require.Eventually(t, func() bool { return len(s.get()) == 2 }, time.Second*5, time.Millisecond)
			cancel()
			require.ErrorIs(t, <-errCh, api.ErrStalled)
			assert.Equal(t, []string{"run", "save"}, s.get())
		})
	}
}
