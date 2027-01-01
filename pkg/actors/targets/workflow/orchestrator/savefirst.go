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
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/dapr/dapr/pkg/actors/targets/workflow/common"
	"github.com/dapr/dapr/pkg/actors/targets/workflow/orchestrator/dedup"
	wferrors "github.com/dapr/dapr/pkg/runtime/wfengine/errors"
	wfenginestate "github.com/dapr/dapr/pkg/runtime/wfengine/state"
	"github.com/dapr/durabletask-go/api/protos"
	"github.com/dapr/durabletask-go/backend"
	"github.com/dapr/durabletask-go/backend/runtimestate"
	"github.com/dapr/kit/strings"
)

// Prototype for an experiment, not a supported knob. With
// DAPR_WORKFLOW_TEST_SAVE_FIRST on, a turn that schedules activities saves its
// history before it sends them. The saved history is then the record of what
// is owed: the janitor reminder sends a saved activity that has no result.

const saveFirstDefault = "false"

var saveFirstFromEnv = sync.OnceValue(func() bool {
	return strings.IsTruthy(cmp.Or(os.Getenv("DAPR_WORKFLOW_TEST_SAVE_FIRST"), saveFirstDefault))
})

// testTurnDispatchHold is a test-only fault injection: a turn that saves first
// waits this long between its save and its first send. Not a supported
// production knob.
var testTurnDispatchHold = sync.OnceValue(func() time.Duration {
	return common.EnvDurationOr("DAPR_WORKFLOW_TEST_TURN_DISPATCH_HOLD", 0)
})

// savesFirst reports whether the turn saves before it sends. A turn that also
// starts child workflows or completes keeps the old order, as the janitor
// re-sends activities only. So does a turn on the fast path without a janitor:
// its activities need the durable reminders of the old order.
func (o *orchestrator) savesFirst(rs *backend.WorkflowRuntimeState, tasks []*backend.HistoryEvent, creates []*backend.WorkflowRuntimeStateMessage, janitor bool) bool {
	return o.saveFirst && len(tasks) > 0 && len(creates) == 0 && !runtimestate.IsCompleted(rs) && (janitor || !o.fastPath)
}

// activitiesOversize checks the payload of every activity that callActivities
// would send, so a turn that saves first stalls before it saves them.
func (o *orchestrator) activitiesOversize(ctx context.Context, es []*backend.HistoryEvent, rs *backend.WorkflowRuntimeState, outgoingHistory map[int32]*protos.PropagatedHistory, workflowName string) error {
	var errs []error
	for _, e := range es {
		payload := activityPayload(e, outgoingHistory[e.GetEventId()])
		// The send checks the size again and records it, so only an oversized
		// payload, which is never sent, is recorded here.
		if proto.Size(payload) <= o.payloadStallThreshold() ||
			dedup.IsTaskAlreadyResolved(e, rs.GetOldEvents(), rs.GetNewEvents()) {
			continue
		}
		errs = append(errs, o.activityPayloadOversize(ctx, payload, e, workflowName))
	}
	return errors.Join(errs...)
}

// dispatchSaved sends the activities of a turn that is saved. An error leaves
// dispatchInDoubt set and fails the driving reminder, whose next fire finds
// what is open in the saved history.
func (o *orchestrator) dispatchSaved(ctx context.Context, es []*backend.HistoryEvent, state *wfenginestate.State, rs *backend.WorkflowRuntimeState, outgoingHistory map[int32]*protos.PropagatedHistory, elide bool) error {
	if hold := testTurnDispatchHold(); hold > 0 {
		log.Warnf("TEST INJECTION: holding the turn dispatch for %s", hold)
		select {
		case <-time.After(hold):
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	start := time.Now()
	result := o.callActivities(ctx, es, state, rs, outgoingHistory, elide)
	stats.dispatch.add(time.Since(start))
	if result.Err != nil {
		stats.dispatchErrors.Add(1)
		return wferrors.NewRecoverable(result.Err)
	}
	o.dispatchInDoubt = false
	return nil
}

// settleDispatchInDoubt arms the janitor when this actor cannot tell whether
// the open activities in state were ever sent. It runs before the reminder
// that led here is acknowledged, so there is always one reminder left that
// knows of them.
func (o *orchestrator) settleDispatchInDoubt(ctx context.Context, state *wfenginestate.State) error {
	if !o.saveFirst || !o.dispatchInDoubt {
		return nil
	}
	if !state.IsCompleted() && len(unresolvedScheduledTasks(state, foldedEvents(o.foldPending))) > 0 {
		if err := o.ensureJanitor(ctx, state); err != nil {
			return wferrors.NewRecoverable(fmt.Errorf("failed to arm the janitor for activities that may not have been sent: %w", err))
		}
		stats.inDoubt.Add(1)
	}
	o.dispatchInDoubt = false
	return nil
}
