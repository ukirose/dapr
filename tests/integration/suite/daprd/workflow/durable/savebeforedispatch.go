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
	"github.com/dapr/dapr/tests/integration/framework/process/logline"
	"github.com/dapr/dapr/tests/integration/framework/process/workflow"
	"github.com/dapr/dapr/tests/integration/suite"
	"github.com/dapr/durabletask-go/api/protos"
	"github.com/dapr/durabletask-go/task"
)

func init() {
	suite.Register(new(savebeforedispatch))
}

// savebeforedispatch holds the save of the first turn for 3s and then fails
// it, with DAPR_WORKFLOW_TEST_SAVE_FIRST on. The turn schedules an activity of
// another app, which must not start before the store holds its scheduling, and
// must start once in all.
type savebeforedispatch struct {
	workflow *workflow.Workflow
	logline  *logline.LogLine
}

func (s *savebeforedispatch) Setup(t *testing.T) []framework.Option {
	s.logline = logline.New(t, logline.WithCaptureAll())
	s.workflow = workflow.New(t,
		workflow.WithDaprds(2),
		workflow.WithDaprdOptions(0, daprd.WithExecOptions(
			exec.WithEnvVars(t,
				"DAPR_WORKFLOW_TEST_SAVE_FIRST", "true",
				"DAPR_WORKFLOW_TEST_FAIL_TURN_SAVES", "1",
				"DAPR_WORKFLOW_TEST_TURN_SAVE_HOLD", "3s",
				"DAPR_WORKFLOW_TEST_TURN_STATS", "100ms",
			),
			exec.WithStdout(s.logline.Stdout()),
			exec.WithStderr(s.logline.Stderr()),
		)),
	)

	return []framework.Option{
		framework.WithProcesses(s.logline, s.workflow),
	}
}

func (s *savebeforedispatch) Run(t *testing.T, ctx context.Context) {
	s.workflow.WaitUntilRunning(t, ctx)

	var started atomic.Int32
	require.NoError(t, s.workflow.Registry().AddWorkflowN("save-first", func(ctx *task.WorkflowContext) (any, error) {
		var out string
		if err := ctx.CallActivity("save-first-act",
			task.WithActivityAppID(s.workflow.DaprN(1).AppID()),
		).Await(&out); err != nil {
			return nil, err
		}
		return out, nil
	}))
	require.NoError(t, s.workflow.RegistryN(1).AddActivityN("save-first-act", func(task.ActivityContext) (any, error) {
		started.Add(1)
		return workflow.DoneOutput, nil
	}))

	cl := s.workflow.BackendClients(t, ctx)[0]
	id, err := cl.ScheduleNewWorkflow(ctx, "save-first")
	require.NoError(t, err)

	// The turn that runs again is held for 3s too, so a start seen here
	// belongs to the turn whose save failed.
	s.logline.EventuallyContains(t, "TEST INJECTION: failing the turn save", time.Second*20, time.Millisecond*10)
	assert.Zero(t, started.Load(), "the activity started before its scheduling was saved")

	wctx, cancel := context.WithTimeout(ctx, time.Second*30)
	defer cancel()
	meta, err := cl.WaitForWorkflowCompletion(wctx, id)
	require.NoError(t, err)
	assert.Equal(t, protos.OrchestrationStatus_ORCHESTRATION_STATUS_COMPLETED, meta.GetRuntimeStatus())
	assert.Equal(t, `"`+workflow.DoneOutput+`"`, meta.GetOutput().GetValue())
	assert.Equal(t, int32(1), started.Load())
	s.logline.EventuallyContains(t, " save_first_turns=2 send_first_turns=0 ", time.Second*5, time.Millisecond*10)
}
