//go:build !windows

// Matches the existing orchestrator test scope: SocketTracker uses Unix sockets.
package orchestrator_test

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/gorilla/websocket"
	"github.com/render-oss/cli/pkg/client"
	workflowclient "github.com/render-oss/cli/pkg/client/workflows"
	"github.com/render-oss/cli/pkg/pointers"
	"github.com/render-oss/cli/pkg/workflows/apiserver"
	"github.com/render-oss/cli/pkg/workflows/logs"
	"github.com/render-oss/cli/pkg/workflows/orchestrator"
	"github.com/render-oss/cli/pkg/workflows/store"
	"github.com/render-oss/cli/pkg/workflows/taskserver"
	"github.com/stretchr/testify/require"
)

type taskRunIdentityHarness struct {
	api         *apiserver.ServerHandler
	store       *store.TaskStore
	reporter    *recordingStatusReporter
	runHandler  *taskserver.ServerHandler
	runCalls    int
	launchedID  string
	cleanupDone chan struct{}
}

func newTaskRunIdentityHarness(t *testing.T, s *store.TaskStore, tasks []taskserver.Task, onRun func()) *taskRunIdentityHarness {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	sockets, err := orchestrator.NewSocketTracker(ctx)
	if err != nil {
		cancel()
	}
	require.NoError(t, err)
	h := &taskRunIdentityHarness{
		store:       s,
		reporter:    &recordingStatusReporter{},
		cleanupDone: make(chan struct{}),
	}
	processDone := make(chan error, 1)
	var cleanupOnce sync.Once
	var ownedListeners []net.Listener
	t.Cleanup(func() {
		if h.launchedID != "" {
			select {
			case <-h.cleanupDone:
			default:
				// Prevent process-exit cleanup from triggering workflow recovery.
				if run := s.GetTaskRun(h.launchedID); run != nil && !run.Status.IsTerminal() {
					if _, err := s.CancelTaskRun(h.launchedID); err != nil {
						t.Errorf("cancel owned run during cleanup: %v", err)
					}
				}
				processDone <- nil
				select {
				case <-h.cleanupDone:
				case <-time.After(5 * time.Second):
					t.Error("owned attempt watcher did not finish cleanup")
				}
			}
		}
		for _, listener := range ownedListeners {
			_ = listener.Close()
		}
		cancel()
	})
	factory := taskserver.NewTaskServerFactory()
	signals := store.NewSignalStore()
	coordinator := orchestrator.NewCoordinator(ctx, s, signals, &fakeSdkExec{
		startService: func(ctx context.Context, taskRunID string, socket string, mode orchestrator.Mode) (func() error, <-chan error, error) {
			if mode == orchestrator.ModeRegister {
				return func() error { return nil }, neverExits(), nil
			}
			h.runCalls++
			h.launchedID = taskRunID
			if onRun != nil {
				onRun()
			}
			return func() error {
				cleanupOnce.Do(func() { close(h.cleanupDone) })
				return nil
			}, processDone, nil
		},
	}, sockets, &fakeServerFactory{
		newHandler: func(socket net.Listener, input taskserver.GetInput200JSONResponse, getResult taskserver.GetSubtaskResultFunc, startSubtask taskserver.StartSubtaskFunc) *taskserver.ServerHandler {
			ownedListeners = append(ownedListeners, socket)
			handler := factory.NewHandler(socket, input, getResult, startSubtask, nil)
			if input.TaskName == "" {
				handler.Channels.PostTasks = make(chan taskserver.PostRegisterTasksRequestObject, 1)
				handler.Channels.PostTasks <- taskserver.PostRegisterTasksRequestObject{
					Body: &taskserver.Tasks{Tasks: tasks},
				}
			} else {
				h.runHandler = handler
			}
			return handler
		},
	}, h.reporter)
	h.api = apiserver.NewHandler(coordinator, s, signals, logs.NewLogStore(), &websocket.Upgrader{})
	return h
}

func taskRunIdentityHTTPDetails(t *testing.T, h *taskRunIdentityHarness, id string) workflowclient.TaskRunDetails {
	t.Helper()
	request := httptest.NewRequest(http.MethodGet, "/v1/task-runs/"+id, nil)
	routeContext := chi.NewRouteContext()
	routeContext.URLParams.Add("taskRunID", id)
	request = request.WithContext(context.WithValue(request.Context(), chi.RouteCtxKey, routeContext))
	response := httptest.NewRecorder()
	require.NotPanics(t, func() { h.api.GetTaskRun(response, request) })
	require.Equal(t, http.StatusOK, response.Code)
	var details workflowclient.TaskRunDetails
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &details))
	return details
}

func TestTaskRunIdentityV2HTTPAcceptsAdmittedRunAfterRefresh(t *testing.T) {
	for _, tc := range []struct {
		name       string
		workflow   bool
		replace    bool
		identifier string
	}{
		{name: "plain name removed", identifier: "name"},
		{name: "plain ID replaced", replace: true, identifier: "id"},
		{name: "workflow prefixed name removed", workflow: true, identifier: "prefixed"},
		{name: "workflow ID replaced", workflow: true, replace: true, identifier: "id"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := store.NewTaskStore()
			tasks := []taskserver.Task{{Name: "admitted", Workflow: pointers.From(tc.workflow)}}
			s.SetTasks(tasks)
			taskID := s.GetTaskByName("admitted").ID
			h := newTaskRunIdentityHarness(t, s, tasks, func() {
				// This is the real launch boundary, before RunTask maps its response.
				s.SetTasks(nil)
				if tc.replace {
					s.SetTasks([]taskserver.Task{{Name: "admitted", Workflow: pointers.From(!tc.workflow)}})
				}
			})
			identifier := "admitted"
			switch tc.identifier {
			case "id":
				identifier = taskID
			case "prefixed":
				identifier = "workflow/admitted"
			}
			body, err := json.Marshal(map[string]interface{}{"task": identifier, "input": []string{"input"}})
			require.NoError(t, err)
			response := httptest.NewRecorder()
			request := httptest.NewRequest(http.MethodPost, "/v1/task-runs", strings.NewReader(string(body)))
			require.NotPanics(t, func() { h.api.RunTask(response, request) })
			require.Equal(t, http.StatusAccepted, response.Code)
			require.Equal(t, "application/json", response.Header().Get("Content-Type"))
			var accepted workflowclient.TaskRun
			require.NoError(t, json.Unmarshal(response.Body.Bytes(), &accepted))
			require.Equal(t, 1, h.runCalls)
			require.Len(t, s.GetAllTaskRuns(), 1)
			require.Equal(t, h.launchedID, accepted.Id)
			require.Equal(t, taskID, accepted.TaskId)
			require.Equal(t, workflowclient.Running, accepted.Status)
			require.Equal(t, tc.workflow, s.GetTaskRun(accepted.Id).IsWorkflow)
			require.NotNil(t, h.runHandler)
			if tc.workflow {
				require.NotNil(t, h.runHandler.Input.IsWorkflow)
				require.True(t, *h.runHandler.Input.IsWorkflow)
			} else {
				require.Nil(t, h.runHandler.Input.IsWorkflow)
			}
			require.Equal(t, taskID, taskRunIdentityHTTPDetails(t, h, accepted.Id).TaskId)
			listResponse := httptest.NewRecorder()
			require.NotPanics(t, func() {
				h.api.ListTaskRuns(listResponse, httptest.NewRequest(http.MethodGet, "/v1/task-runs", nil))
			})
			require.Equal(t, http.StatusOK, listResponse.Code)
			var rows []*client.TaskRunWithCursor
			require.NoError(t, json.Unmarshal(listResponse.Body.Bytes(), &rows))
			require.Len(t, rows, 1)
			require.NotNil(t, rows[0])
			require.Equal(t, accepted.Id, rows[0].TaskRun.Id)
			require.Equal(t, taskID, rows[0].TaskRun.TaskId)

			select {
			case h.runHandler.Channels.PostCallback <- taskserver.PostCallbackRequestObject{
				Body: &taskserver.CallbackRequest{Complete: &taskserver.TaskComplete{Output: []byte(`["accepted-result"]`)}},
			}:
			case <-time.After(5 * time.Second):
				t.Fatal("owned attempt did not receive its completion callback")
			}
			select {
			case <-h.cleanupDone:
			case <-time.After(5 * time.Second):
				t.Fatal("owned completed attempt did not finish")
			}
			completed := taskRunIdentityHTTPDetails(t, h, accepted.Id)
			require.Equal(t, accepted.Id, completed.Id)
			require.Equal(t, taskID, completed.TaskId)
			require.Equal(t, workflowclient.Completed, completed.Status)
			require.Equal(t, []interface{}{"accepted-result"}, completed.Results)
		})
	}
}

func TestTaskRunIdentityV2HTTPRejectsUnknownTaskBeforeLaunch(t *testing.T) {
	s := store.NewTaskStore()
	h := newTaskRunIdentityHarness(t, s, []taskserver.Task{{Name: "available"}}, nil)
	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/v1/task-runs", strings.NewReader(`{"task":"missing","input":[]}`))
	require.NotPanics(t, func() { h.api.RunTask(response, request) })
	require.Equal(t, http.StatusNotFound, response.Code)
	require.Equal(t, "application/json", response.Header().Get("Content-Type"))
	require.Equal(t, 0, h.runCalls)
	require.Empty(t, s.GetAllTaskRuns())
	require.Equal(t, "missing", h.reporter.notFoundIdentifier)
	require.Contains(t, response.Body.String(), "task not found: missing")
}
