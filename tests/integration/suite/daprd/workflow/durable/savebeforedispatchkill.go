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

package durable

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dapr/dapr/tests/integration/framework"
	"github.com/dapr/dapr/tests/integration/framework/process/daprd"
	"github.com/dapr/dapr/tests/integration/framework/process/exec"
	"github.com/dapr/dapr/tests/integration/framework/process/workflow"
	"github.com/dapr/dapr/tests/integration/suite"
	"github.com/dapr/durabletask-go/api"
	"github.com/dapr/durabletask-go/api/protos"
	"github.com/dapr/durabletask-go/task"
)

func init() {
	suite.Register(new(savebeforedispatchkill))
}

// savebeforedispatchkill kills the workflow's daprd after a turn saved that it
// schedules an activity of another app and before it sent it, with
// DAPR_WORKFLOW_TEST_SAVE_FIRST on. Nothing but the saved history knows of the
// activity then. The daprd that comes back must find it there and have the
// janitor reminder send it, and the workflow complete.
type savebeforedispatchkill struct {
	workflow *workflow.Workflow
}

func (s *savebeforedispatchkill) Setup(t *testing.T) []framework.Option {
	s.workflow = workflow.New(t,
		workflow.WithDaprds(2),
		workflow.WithDaprdOptions(0, daprd.WithExecOptions(exec.WithEnvVars(t,
			"DAPR_WORKFLOW_TEST_SAVE_FIRST", "true",
			// Longer than the test, also for the daprd that comes back: a send
			// can only come from the janitor.
			"DAPR_WORKFLOW_TEST_TURN_DISPATCH_HOLD", "1h",
			"DAPR_WORKFLOW_JANITOR_PERIOD", "2s",
		))),
	)

	return []framework.Option{
		framework.WithProcesses(s.workflow),
	}
}

func (s *savebeforedispatchkill) Run(t *testing.T, ctx context.Context) {
	s.workflow.WaitUntilRunning(t, ctx)

	var started atomic.Int32
	require.NoError(t, s.workflow.Registry().AddWorkflowN("save-first-kill", func(ctx *task.WorkflowContext) (any, error) {
		var out string
		if err := ctx.CallActivity("save-first-kill-act",
			task.WithActivityAppID(s.workflow.DaprN(1).AppID()),
		).Await(&out); err != nil {
			return nil, err
		}
		return out, nil
	}))
	require.NoError(t, s.workflow.RegistryN(1).AddActivityN("save-first-kill-act", func(task.ActivityContext) (any, error) {
		started.Add(1)
		return workflow.DoneOutput, nil
	}))

	cl := s.workflow.BackendClients(t, ctx)[0]
	const id = api.InstanceID("save-first-kill")
	// The start is answered by the workflow actor, which the held turn keeps
	// busy, so its answer is not waited for.
	go cl.ScheduleNewWorkflow(ctx, "save-first-kill", api.WithInstanceID(id)) //nolint:errcheck

	// A workflow is no longer pending once its first turn is saved.
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		meta, merr := cl.FetchWorkflowMetadata(ctx, id)
		if assert.NoError(c, merr) {
			assert.NotEqual(c, protos.OrchestrationStatus_ORCHESTRATION_STATUS_PENDING, meta.GetRuntimeStatus())
		}
	}, time.Second*20, time.Millisecond*10)
	require.Zero(t, started.Load(), "the activity started although its send is held: it was sent before the save")

	s.workflow.Dapr().Restart(t, ctx)
	s.workflow.Dapr().WaitUntilRunning(t, ctx)
	require.Zero(t, started.Load())
	cl = s.workflow.BackendClient(t, ctx)

	wctx, cancel := context.WithTimeout(ctx, time.Second*30)
	defer cancel()
	meta, err := cl.WaitForWorkflowCompletion(wctx, id)
	require.NoError(t, err, "the workflow did not complete: no one sent the activity that was saved and not sent (it ran %d time(s))", started.Load())
	assert.Equal(t, protos.OrchestrationStatus_ORCHESTRATION_STATUS_COMPLETED, meta.GetRuntimeStatus())
	assert.Equal(t, `"`+workflow.DoneOutput+`"`, meta.GetOutput().GetValue())
	assert.Equal(t, int32(1), started.Load())
}
