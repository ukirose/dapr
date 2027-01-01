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
	"github.com/dapr/durabletask-go/api/protos"
	"github.com/dapr/durabletask-go/task"
)

func init() {
	suite.Register(new(savebeforedispatchrestart))
}

// savebeforedispatchrestart restarts the workflow's daprd while two activities
// of another app run, with DAPR_WORKFLOW_TEST_SAVE_FIRST on. The result of the
// first wakes the workflow on the new daprd, which cannot know whether the
// second was ever sent, so the janitor sends it again. The running execution
// must absorb that: each activity starts once.
type savebeforedispatchrestart struct {
	workflow *workflow.Workflow
}

func (s *savebeforedispatchrestart) Setup(t *testing.T) []framework.Option {
	s.workflow = workflow.New(t,
		workflow.WithDaprds(2),
		workflow.WithDaprdOptions(0, daprd.WithExecOptions(exec.WithEnvVars(t,
			"DAPR_WORKFLOW_TEST_SAVE_FIRST", "true",
			"DAPR_WORKFLOW_JANITOR_PERIOD", "2s",
		))),
	)

	return []framework.Option{
		framework.WithProcesses(s.workflow),
	}
}

func (s *savebeforedispatchrestart) Run(t *testing.T, ctx context.Context) {
	s.workflow.WaitUntilRunning(t, ctx)

	releaseFirst, releaseSecond := make(chan struct{}), make(chan struct{})
	var first, second atomic.Int32
	wait := func(ch <-chan struct{}) (any, error) {
		select {
		case <-ch:
		case <-ctx.Done():
		}
		return workflow.DoneOutput, nil
	}
	require.NoError(t, s.workflow.Registry().AddWorkflowN("save-first-restart", func(ctx *task.WorkflowContext) (any, error) {
		remote := task.WithActivityAppID(s.workflow.DaprN(1).AppID())
		t1 := ctx.CallActivity("save-first-restart-1", remote)
		t2 := ctx.CallActivity("save-first-restart-2", remote)
		if err := t1.Await(nil); err != nil {
			return nil, err
		}
		return nil, t2.Await(nil)
	}))
	require.NoError(t, s.workflow.RegistryN(1).AddActivityN("save-first-restart-1", func(task.ActivityContext) (any, error) {
		first.Add(1)
		return wait(releaseFirst)
	}))
	require.NoError(t, s.workflow.RegistryN(1).AddActivityN("save-first-restart-2", func(task.ActivityContext) (any, error) {
		second.Add(1)
		return wait(releaseSecond)
	}))

	cl := s.workflow.BackendClients(t, ctx)[0]
	id, err := cl.ScheduleNewWorkflow(ctx, "save-first-restart")
	require.NoError(t, err)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Equal(c, int32(1), first.Load())
		assert.Equal(c, int32(1), second.Load())
		meta, merr := cl.FetchWorkflowMetadata(ctx, id)
		if assert.NoError(c, merr) {
			assert.Equal(c, protos.OrchestrationStatus_ORCHESTRATION_STATUS_RUNNING, meta.GetRuntimeStatus())
		}
	}, time.Second*20, time.Millisecond*10)

	s.workflow.Dapr().Restart(t, ctx)
	s.workflow.Dapr().WaitUntilRunning(t, ctx)
	cl = s.workflow.BackendClient(t, ctx)
	close(releaseFirst)

	assert.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.GreaterOrEqual(c, s.workflow.Dapr().Metrics(c, ctx).SumWithLabels(
			"dapr_runtime_workflow_local_activity_count", "status:janitor_redispatched"), float64(1),
			"the janitor did not send the open activity again")
	}, time.Second*20, time.Millisecond*50)
	// Long enough for the reminder of the second send to fire.
	time.Sleep(time.Second * 3)
	assert.Equal(t, int32(1), second.Load(), "the second send started the activity again while it ran")
	close(releaseSecond)

	wctx, cancel := context.WithTimeout(ctx, time.Second*30)
	defer cancel()
	meta, err := cl.WaitForWorkflowCompletion(wctx, id)
	require.NoError(t, err)
	assert.Equal(t, protos.OrchestrationStatus_ORCHESTRATION_STATUS_COMPLETED, meta.GetRuntimeStatus())
	assert.Equal(t, int32(1), first.Load())
	assert.Equal(t, int32(1), second.Load())
}
