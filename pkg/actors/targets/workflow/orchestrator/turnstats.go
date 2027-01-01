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
	"fmt"
	"os"
	"sync/atomic"
	"time"

	"github.com/dapr/dapr/pkg/actors/targets/workflow/common"
)

// stats counts, for an experiment, what the turns of this process did. The
// counting is a few atomic adds per turn. Nothing is logged unless
// DAPR_WORKFLOW_TEST_TURN_STATS names an interval.
var stats turnStats

type turnStats struct {
	// saveFirst and sendFirst count the turns that sent something, by order.
	saveFirst, sendFirst atomic.Int64
	// janitors counts created janitor reminders, inDoubt the turns and
	// acknowledgements that found activities which may not have been sent.
	janitors, inDoubt atomic.Int64

	saveErrors, dispatchErrors, janitorErrors atomic.Int64

	// unsaved is the time from the first send of a turn that sends first to
	// the save that covers it, failed saves and the turns that ran again
	// included. It is lost when the actor object is dropped. save is the
	// successful save of every turn, dispatch the sends of the turns that save
	// first.
	unsaved, save, dispatch durations
}

type durations struct{ n, sum, max atomic.Int64 }

func (d *durations) add(v time.Duration) {
	us := v.Microseconds()
	d.n.Add(1)
	d.sum.Add(us)
	for m := d.max.Load(); us > m && !d.max.CompareAndSwap(m, us); m = d.max.Load() {
	}
}

func (d *durations) format(name string) string {
	return fmt.Sprintf("%s_n=%d %s_sum_us=%d %s_max_us=%d", name, d.n.Load(), name, d.sum.Load(), name, d.max.Load())
}

// String lists running totals of this process: take the last line of each pid.
func (s *turnStats) String() string {
	return fmt.Sprintf("save_first_turns=%d send_first_turns=%d janitors=%d in_doubt=%d save_errors=%d dispatch_errors=%d janitor_errors=%d %s %s %s",
		s.saveFirst.Load(), s.sendFirst.Load(), s.janitors.Load(), s.inDoubt.Load(),
		s.saveErrors.Load(), s.dispatchErrors.Load(), s.janitorErrors.Load(),
		s.unsaved.format("unsaved"), s.save.format("save"), s.dispatch.format("dispatch"))
}

// logTurnStats logs the counters when they changed, every interval and when
// ctx ends.
func logTurnStats(ctx context.Context, saveFirst bool) {
	interval := common.EnvDurationOr("DAPR_WORKFLOW_TEST_TURN_STATS", 0)
	if interval == 0 {
		return
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	var last string
	for done := false; !done; {
		select {
		case <-ctx.Done():
			done = true
		case <-t.C:
		}
		if line := stats.String(); line != last {
			log.Infof("TURN STATS pid=%d save_first=%t %s", os.Getpid(), saveFirst, line)
			last = line
		}
	}
}
