package internal_test

import (
	"context"
	"testing"
	"time"

	workflowclient "github.com/render-oss/cli/pkg/client/workflows"
	"github.com/render-oss/cli/pkg/workflows/apiserver/internal"
	"github.com/render-oss/cli/pkg/workflows/apiserver/internal/serversideevents"
	"github.com/render-oss/cli/pkg/workflows/store"
	"github.com/render-oss/cli/pkg/workflows/taskserver"
	"github.com/stretchr/testify/require"
)

func taskRunIdentityReceive(t *testing.T, events <-chan serversideevents.Message[workflowclient.TaskRunDetails]) serversideevents.Message[workflowclient.TaskRunDetails] {
	t.Helper()
	select {
	case event, ok := <-events:
		require.True(t, ok, "subscription closed without the retained run's event")
		return event
	case <-time.After(5 * time.Second):
		t.Fatal("retained run completion was not delivered by the public subscription")
		return serversideevents.Message[workflowclient.TaskRunDetails]{}
	}
}

func TestTaskRunIdentityV2SSEReplaysRetainedOutcome(t *testing.T) {
	for _, outcome := range []string{"completed", "failed"} {
		for _, registration := range []string{"removed", "replaced"} {
			t.Run(outcome+"/"+registration, func(t *testing.T) {
				s := store.NewTaskStore()
				s.SetTasks([]taskserver.Task{{Name: "retained"}, {Name: "unrequested"}})
				taskID := s.GetTaskByName("retained").ID
				run := s.StartTaskRun("retained", []byte(`["input"]`), nil)
				other := s.StartTaskRun("unrequested", []byte(`[]`), nil)
				_, err := s.CompleteTaskRun(other.ID, []byte(`["unrequested-result"]`))
				require.NoError(t, err)
				if outcome == "completed" {
					_, err = s.CompleteTaskRun(run.ID, []byte(`["retained-result"]`))
				} else {
					_, err = s.FailTaskRun(run.ID, "retained failure")
				}
				require.NoError(t, err)
				expected := internal.GetTaskRun(s, run.ID)
				s.SetTasks([]taskserver.Task{{Name: "unrequested"}})
				if registration == "replaced" {
					s.SetTasks([]taskserver.Task{{Name: "retained"}, {Name: "unrequested"}})
					require.NotEqual(t, taskID, s.GetTaskByName("retained").ID)
				}
				before := taskRunIdentityJSON(t, s.GetAllTaskRuns())
				ctx, cancel := context.WithCancel(context.Background())
				t.Cleanup(cancel)
				events, err := internal.GetTaskRunEvents(ctx, s, []string{"trn-missing", run.ID})
				require.NoError(t, err)
				event := taskRunIdentityReceive(t, events)
				require.NotNil(t, event.Event)
				require.Equal(t, "task.completed", *event.Event)
				require.Equal(t, *expected, event.Data)
				require.Equal(t, taskID, event.Data.TaskId)
				require.Equal(t, before, taskRunIdentityJSON(t, s.GetAllTaskRuns()))
			})
		}
	}
}

func TestTaskRunIdentityV2SSEDeliversAfterActiveRemoval(t *testing.T) {
	for _, outcome := range []string{"completed", "failed"} {
		for _, registration := range []string{"removed", "replaced"} {
			t.Run(outcome+"/"+registration, func(t *testing.T) {
				s := store.NewTaskStore()
				s.SetTasks([]taskserver.Task{{Name: "target"}, {Name: "barrier"}, {Name: "unrequested"}})
				taskID := s.GetTaskByName("target").ID
				target := s.StartTaskRun("target", []byte(`["target-input"]`), nil)
				barrier := s.StartTaskRun("barrier", []byte(`[]`), nil)
				unrequested := s.StartTaskRun("unrequested", []byte(`[]`), nil)
				_, err := s.CompleteTaskRun(barrier.ID, []byte(`["ready"]`))
				require.NoError(t, err)
				ctx, cancel := context.WithCancel(context.Background())
				t.Cleanup(cancel)
				// The completed final ID proves the initial scan already saw target running.
				events, err := internal.GetTaskRunEvents(ctx, s, []string{target.ID, barrier.ID})
				require.NoError(t, err)
				require.Equal(t, barrier.ID, taskRunIdentityReceive(t, events).Data.Id)
				s.SetTasks([]taskserver.Task{{Name: "barrier"}, {Name: "unrequested"}})
				if registration == "replaced" {
					s.SetTasks([]taskserver.Task{{Name: "target"}, {Name: "barrier"}, {Name: "unrequested"}})
					require.NotEqual(t, taskID, s.GetTaskByName("target").ID)
				}
				completed := make(chan error, 1)
				go func() {
					if _, err := s.CompleteTaskRun(unrequested.ID, []byte(`["ignore"]`)); err != nil {
						completed <- err
						return
					}
					var err error
					if outcome == "completed" {
						_, err = s.CompleteTaskRun(target.ID, []byte(`["target-result"]`))
					} else {
						_, err = s.FailTaskRun(target.ID, "target failure")
					}
					completed <- err
				}()
				// Consume through target before assertions so a bad extra event cannot block cleanup.
				var received []serversideevents.Message[workflowclient.TaskRunDetails]
				for len(received) < 3 {
					event := taskRunIdentityReceive(t, events)
					received = append(received, event)
					if event.Data.Id == target.ID {
						break
					}
				}
				select {
				case err := <-completed:
					require.NoError(t, err)
				case <-time.After(5 * time.Second):
					t.Fatal("owned completion publisher did not finish")
				}
				require.Len(t, received, 1, "unrequested run events must remain filtered")
				event := received[0]
				require.NotNil(t, event.Event)
				require.Equal(t, "task.completed", *event.Event)
				require.Equal(t, target.ID, event.Data.Id)
				require.Equal(t, taskID, event.Data.TaskId)
				if outcome == "completed" {
					require.Equal(t, workflowclient.Completed, event.Data.Status)
					require.Equal(t, []interface{}{"target-result"}, event.Data.Results)
				} else {
					require.Equal(t, workflowclient.Failed, event.Data.Status)
					require.NotNil(t, event.Data.Error)
					require.Equal(t, "target failure", *event.Data.Error)
				}
				require.Equal(t, target.ID, s.GetTaskRun(target.ID).ID)
			})
		}
	}
}
