package internal_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/gorilla/websocket"
	"github.com/render-oss/cli/pkg/client"
	workflowclient "github.com/render-oss/cli/pkg/client/workflows"
	"github.com/render-oss/cli/pkg/pointers"
	"github.com/render-oss/cli/pkg/workflows/apiserver"
	"github.com/render-oss/cli/pkg/workflows/apiserver/internal"
	"github.com/render-oss/cli/pkg/workflows/logs"
	"github.com/render-oss/cli/pkg/workflows/store"
	"github.com/render-oss/cli/pkg/workflows/taskserver"
	"github.com/stretchr/testify/require"
)

func taskRunIdentityJSON(t *testing.T, value interface{}) []byte {
	t.Helper()
	encoded, err := json.Marshal(value)
	require.NoError(t, err)
	return encoded
}

func taskRunIdentityGet(t *testing.T, handler *apiserver.ServerHandler, id string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(http.MethodGet, "/v1/task-runs/"+id, nil)
	routeContext := chi.NewRouteContext()
	routeContext.URLParams.Add("taskRunID", id)
	request = request.WithContext(context.WithValue(request.Context(), chi.RouteCtxKey, routeContext))
	response := httptest.NewRecorder()
	require.NotPanics(t, func() { handler.GetTaskRun(response, request) })
	return response
}

func taskRunIdentityRows(t *testing.T, s *store.TaskStore, filter string, ids []string, taskIDs []string) {
	t.Helper()
	var rows []*client.TaskRunWithCursor
	require.NotPanics(t, func() { rows = internal.ListTaskRuns(s, filter) })
	require.NotNil(t, rows)
	require.Len(t, rows, len(ids))
	for i, id := range ids {
		require.NotNil(t, rows[i])
		require.Equal(t, id, rows[i].TaskRun.Id)
		require.Equal(t, id, rows[i].Cursor)
		require.NotEmpty(t, rows[i].TaskRun.TaskId)
		require.Equal(t, taskIDs[i], rows[i].TaskRun.TaskId)
	}
	if len(ids) == 0 {
		require.Equal(t, "[]", string(taskRunIdentityJSON(t, rows)))
	}
}

func TestTaskRunIdentityV2ReadPathsAfterRemoval(t *testing.T) {
	for _, status := range []store.TaskRunStatus{
		store.TaskRunStatusRunning,
		store.TaskRunStatusComplete,
		store.TaskRunStatusFailed,
		store.TaskRunStatusCanceled,
	} {
		t.Run(string(status), func(t *testing.T) {
			s := store.NewTaskStore()
			s.SetTasks([]taskserver.Task{{Name: "retained"}, {Name: "parent"}})
			taskID := s.GetTaskByName("retained").ID
			parentTaskID := s.GetTaskByName("parent").ID
			parent := s.StartTaskRun("parent", []byte(`[]`), nil)
			run := s.StartTaskRun("retained", []byte(`["original-input"]`), &parent.ID)
			var err error
			switch status {
			case store.TaskRunStatusComplete:
				_, err = s.CompleteTaskRun(run.ID, []byte(`["original-result"]`))
			case store.TaskRunStatusFailed:
				_, err = s.FailTaskRun(run.ID, "original failure")
			case store.TaskRunStatusCanceled:
				_, err = s.CancelTaskRun(run.ID)
			}
			require.NoError(t, err)
			expectedSummary := internal.MapTaskRun(s, s.GetTaskRun(run.ID))
			expectedDetails := internal.GetTaskRun(s, run.ID)
			expectedList := taskRunIdentityJSON(t, internal.ListTaskRuns(s, ""))
			require.Equal(t, taskID, expectedDetails.TaskId)
			require.Equal(t, parent.ID, expectedDetails.ParentTaskRunId)
			require.Equal(t, parent.ID, expectedDetails.RootTaskRunId)
			s.SetTasks([]taskserver.Task{{Name: "parent"}})
			require.Nil(t, s.GetTaskByName("retained"))
			before := taskRunIdentityJSON(t, s.GetAllTaskRuns())

			var summary *workflowclient.TaskRun
			require.NotPanics(t, func() { summary = internal.MapTaskRun(s, s.GetTaskRun(run.ID)) })
			require.Equal(t, expectedSummary, summary)
			var details *workflowclient.TaskRunDetails
			require.NotPanics(t, func() { details = internal.GetTaskRun(s, run.ID) })
			require.Equal(t, expectedDetails, details)
			taskRunIdentityRows(t, s, "", []string{parent.ID, run.ID}, []string{parentTaskID, taskID})
			taskRunIdentityRows(t, s, taskID, []string{run.ID}, []string{taskID})
			taskRunIdentityRows(t, s, "retained", []string{run.ID}, []string{taskID})
			taskRunIdentityRows(t, s, "unknown-task", nil, nil)

			handler := apiserver.NewHandler(nil, s, store.NewSignalStore(), logs.NewLogStore(), &websocket.Upgrader{})
			response := taskRunIdentityGet(t, handler, run.ID)
			require.Equal(t, http.StatusOK, response.Code)
			require.Equal(t, "application/json", response.Header().Get("Content-Type"))
			require.JSONEq(t, string(taskRunIdentityJSON(t, expectedDetails)), response.Body.String())
			listResponse := httptest.NewRecorder()
			require.NotPanics(t, func() {
				handler.ListTaskRuns(listResponse, httptest.NewRequest(http.MethodGet, "/v1/task-runs", nil))
			})
			require.Equal(t, http.StatusOK, listResponse.Code)
			require.Equal(t, "application/json", listResponse.Header().Get("Content-Type"))
			require.JSONEq(t, string(expectedList), listResponse.Body.String())
			s.SetTasks(nil)
			taskRunIdentityRows(t, s, "", []string{parent.ID, run.ID}, []string{parentTaskID, taskID})
			require.Equal(t, before, taskRunIdentityJSON(t, s.GetAllTaskRuns()))
		})
	}
}

func TestTaskRunIdentityV2RegistrationGenerations(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		oldWorkflow          bool
		newWorkflow          bool
		removeBeforeRegister bool
	}{
		{name: "same name after removal", removeBeforeRegister: true},
		{name: "task becomes workflow", newWorkflow: true},
		{name: "workflow becomes task", oldWorkflow: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := store.NewTaskStore()
			s.SetTasks([]taskserver.Task{{Name: "same", Workflow: pointers.From(tc.oldWorkflow)}})
			oldTaskID := s.GetTaskByName("same").ID
			oldRun := s.StartTaskRun("same", []byte(`["old"]`), nil)
			_, err := s.CompleteTaskRun(oldRun.ID, []byte(`["old-result"]`))
			require.NoError(t, err)
			oldSummary := internal.MapTaskRun(s, s.GetTaskRun(oldRun.ID))
			oldDetails := internal.GetTaskRun(s, oldRun.ID)
			if tc.removeBeforeRegister {
				s.SetTasks(nil)
			}
			s.SetTasks([]taskserver.Task{{Name: "same", Workflow: pointers.From(tc.newWorkflow)}})
			newTaskID := s.GetTaskByName("same").ID
			require.NotEqual(t, oldTaskID, newTaskID)
			newRun := s.StartTaskRun("same", []byte(`["new"]`), nil)
			before := taskRunIdentityJSON(t, s.GetAllTaskRuns())

			require.Equal(t, oldSummary, internal.MapTaskRun(s, s.GetTaskRun(oldRun.ID)))
			require.Equal(t, oldDetails, internal.GetTaskRun(s, oldRun.ID))
			require.Equal(t, newTaskID, internal.GetTaskRun(s, newRun.ID).TaskId)
			require.Equal(t, tc.oldWorkflow, s.GetTaskRun(oldRun.ID).IsWorkflow)
			require.Equal(t, tc.newWorkflow, s.GetTaskRun(newRun.ID).IsWorkflow)
			taskRunIdentityRows(t, s, oldTaskID, []string{oldRun.ID}, []string{oldTaskID})
			taskRunIdentityRows(t, s, newTaskID, []string{newRun.ID}, []string{newTaskID})
			taskRunIdentityRows(t, s, "same", []string{oldRun.ID, newRun.ID}, []string{oldTaskID, newTaskID})
			taskRunIdentityRows(t, s, "", []string{oldRun.ID, newRun.ID}, []string{oldTaskID, newTaskID})
			require.Equal(t, before, taskRunIdentityJSON(t, s.GetAllTaskRuns()))
		})
	}
}

func TestTaskRunIdentityV2SavedIDTakesPrecedenceOverName(t *testing.T) {
	t.Run("saved ID", func(t *testing.T) {
		s := store.NewTaskStore()
		s.SetTasks([]taskserver.Task{{Name: "original"}})
		originalTaskID := s.GetTaskByName("original").ID
		original := s.StartTaskRun("original", []byte(`[]`), nil)
		s.SetTasks([]taskserver.Task{{Name: originalTaskID}})
		otherTaskID := s.GetTaskByName(originalTaskID).ID
		other := s.StartTaskRun(originalTaskID, []byte(`[]`), nil)
		require.NotEqual(t, originalTaskID, otherTaskID)
		taskRunIdentityRows(t, s, originalTaskID, []string{original.ID}, []string{originalTaskID})
		taskRunIdentityRows(t, s, otherTaskID, []string{other.ID}, []string{otherTaskID})
	})
	t.Run("current ID with no runs", func(t *testing.T) {
		s := store.NewTaskStore()
		s.SetTasks([]taskserver.Task{{Name: "current"}})
		currentID := s.GetTaskByName("current").ID
		s.SetTasks([]taskserver.Task{{Name: "current"}, {Name: currentID}})
		otherTaskID := s.GetTaskByName(currentID).ID
		other := s.StartTaskRun(currentID, []byte(`[]`), nil)
		taskRunIdentityRows(t, s, currentID, nil, nil)
		taskRunIdentityRows(t, s, otherTaskID, []string{other.ID}, []string{otherTaskID})
	})
}

func TestTaskRunIdentityV2TransitionsPreserveAdmission(t *testing.T) {
	t.Run("retry", func(t *testing.T) {
		s := store.NewTaskStore()
		s.SetTasks([]taskserver.Task{{Name: "retry"}})
		taskID := s.GetTaskByName("retry").ID
		run := s.StartTaskRun("retry", []byte(`["input"]`), nil)
		startedAt := *run.StartedAt
		_, err := s.FailTaskRun(run.ID, "first attempt failed")
		require.NoError(t, err)
		s.SetTasks([]taskserver.Task{{Name: "retry", Workflow: pointers.From(true)}})
		_, err = s.RetryTaskRun(run.ID)
		require.NoError(t, err)
		pending := internal.GetTaskRun(s, run.ID)
		require.Equal(t, taskID, pending.TaskId)
		require.Equal(t, workflowclient.Pending, pending.Status)
		require.Len(t, pending.Attempts, 1)
		_, err = s.MarkRunningTaskRun(run.ID)
		require.NoError(t, err)
		require.Equal(t, taskID, internal.GetTaskRun(s, run.ID).TaskId)
		_, err = s.CompleteTaskRun(run.ID, []byte(`["retried-result"]`))
		require.NoError(t, err)
		completed := internal.GetTaskRun(s, run.ID)
		require.Equal(t, taskID, completed.TaskId)
		require.Equal(t, workflowclient.Completed, completed.Status)
		require.Equal(t, []interface{}{"retried-result"}, completed.Results)
		require.Equal(t, startedAt, *completed.StartedAt)
		require.Equal(t, run.ID, completed.RootTaskRunId)
		require.Len(t, completed.Attempts, 2)
		require.False(t, s.GetTaskRun(run.ID).IsWorkflow)
	})

	t.Run("workflow pause wake and recovery", func(t *testing.T) {
		s := store.NewTaskStore()
		s.SetTasks([]taskserver.Task{{Name: "flow", Workflow: pointers.From(true)}})
		taskID := s.GetTaskByName("flow").ID
		run := s.StartTaskRun("flow", []byte(`[]`), nil)
		startedAt := *run.StartedAt
		_, err := s.PauseTaskRun(run.ID)
		require.NoError(t, err)
		s.SetTasks([]taskserver.Task{{Name: "flow"}})
		require.Equal(t, taskID, internal.GetTaskRun(s, run.ID).TaskId)
		_, err = s.WakeTaskRun(run.ID)
		require.NoError(t, err)
		require.Equal(t, taskID, internal.GetTaskRun(s, run.ID).TaskId)
		_, err = s.MarkRunningTaskRun(run.ID)
		require.NoError(t, err)
		_, err = s.RecoverTaskRun(run.ID)
		require.NoError(t, err)
		require.Equal(t, taskID, internal.GetTaskRun(s, run.ID).TaskId)
		_, err = s.MarkRunningTaskRun(run.ID)
		require.NoError(t, err)
		_, err = s.CompleteTaskRun(run.ID, []byte(`["flow-result"]`))
		require.NoError(t, err)
		details := internal.GetTaskRun(s, run.ID)
		require.Equal(t, taskID, details.TaskId)
		require.Equal(t, startedAt, *details.StartedAt)
		require.Equal(t, run.ID, details.RootTaskRunId)
		require.Equal(t, []interface{}{"flow-result"}, details.Results)
		require.True(t, s.GetTaskRun(run.ID).IsWorkflow)
	})
}

func TestTaskRunIdentityV2EmptyList(t *testing.T) {
	s := store.NewTaskStore()
	s.SetTasks([]taskserver.Task{{Name: "previous"}})
	taskRunIdentityRows(t, s, "", nil, nil)
	taskRunIdentityRows(t, s, "previous", nil, nil)
}

func TestTaskRunIdentityV2RawConstructorCompatibility(t *testing.T) {
	s := store.NewTaskStore()
	run := s.StartTaskRun("unregistered-internal-fixture", []byte(`["input"]`), nil)
	require.NotNil(t, run)
	require.Equal(t, "unregistered-internal-fixture", run.TaskName)
	require.Equal(t, store.TaskRunStatusRunning, run.Status)
	require.False(t, run.IsWorkflow)
	require.Equal(t, run.ID, run.RootTaskRunID)
	require.Equal(t, run.ID, s.GetTaskRun(run.ID).ID)
}

func TestRegisteredIdentityPrecedenceIsStable(t *testing.T) {
	for _, mode := range []string{"ID over identical name", "exact over qualified fallback", "ordinary qualified fallback", "unknown"} {
		t.Run(mode, func(t *testing.T) {
			s := store.NewTaskStore()
			tasks := []taskserver.Task{{Name: "winner"}, {Name: "leaf"}}
			s.SetTasks(tasks)
			lookup, want := s.GetTaskByName("winner").ID, "winner"
			switch mode {
			case "ID over identical name":
				tasks = append(tasks, taskserver.Task{Name: lookup, Workflow: pointers.From(true)})
			case "exact over qualified fallback":
				lookup = "namespace/leaf"
				want = lookup
				tasks = append(tasks, taskserver.Task{Name: lookup, Workflow: pointers.From(true)})
			case "ordinary qualified fallback":
				lookup = "org/namespace/leaf"
				want = "leaf"
			case "unknown":
				lookup = "not-registered"
				want = ""
			}
			s.SetTasks(tasks)
			for i := 0; i < 64; i++ {
				run := s.StartRegisteredTaskRun(lookup, []byte("[]"), nil)
				if want == "" {
					require.Nil(t, run)
					require.Empty(t, s.GetAllTaskRuns())
					continue
				}
				registered := s.GetTaskByName(want)
				require.NotNil(t, run)
				require.Equal(t, want, run.TaskName)
				require.Equal(t, registered.ID, run.TaskID)
				require.Equal(t, registered.IsWorkflow, run.IsWorkflow)
				require.Equal(t, registered.ID, internal.GetTaskRun(s, run.ID).TaskId)
			}
		})
	}
}
