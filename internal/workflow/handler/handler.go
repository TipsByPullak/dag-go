package handler

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/TipsByPullak/phonepe-coding-round/constants"
	"github.com/TipsByPullak/phonepe-coding-round/internal/request"
	"github.com/TipsByPullak/phonepe-coding-round/internal/response"
	"github.com/TipsByPullak/phonepe-coding-round/internal/store"
	"github.com/TipsByPullak/phonepe-coding-round/internal/workflow"
	"github.com/TipsByPullak/phonepe-coding-round/internal/workflow/publisher"
	"github.com/TipsByPullak/phonepe-coding-round/internal/workflow/validate"
)

type Handler struct {
	logger    *slog.Logger
	storage   *store.Store
	Validator *validate.Validator
}

func NewHandler(logger *slog.Logger) *Handler {
	newStorage := store.NewStore(logger)

	return &Handler{
		logger:    logger,
		storage:   newStorage,
		Validator: validate.NewValidator(logger, newStorage),
	}
}

func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/health", h.health)
	mux.HandleFunc("POST /v1/workflows", h.ExecuteWorkflow)
}

func (h *Handler) health(w http.ResponseWriter, r *http.Request) {
	h.logger.InfoContext(r.Context(), "health route hit")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode("OK")
}

func (h *Handler) ExecuteWorkflow(w http.ResponseWriter, r *http.Request) {
	h.logger.InfoContext(r.Context(), "workflow handler hit")

	var req request.CreateWorkflow

	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()

	// Unmarshall request
	if err := decoder.Decode(&req); err != nil {
		http.Error(w, "Invalid Input: "+err.Error(), http.StatusBadRequest)
		return
	}

	h.logger.InfoContext(r.Context(), "Workflow received", "request", req)

	// Validate request
	if err := h.Validator.ValidateRequest(&req); err != nil {
		http.Error(w, "Invalid Input: "+err.Error(), http.StatusBadRequest)
		return
	}

	// Create DAG
	dag := workflow.NewDAG(r.Context(), h.logger, req)

	// Check for Cycles
	if err := h.Validator.Acyclic(dag.Graph); err != nil {
		http.Error(w, "Invalid Input: "+err.Error(), http.StatusBadRequest)
		return
	}

	// Check for idempotency
	if ok := h.storage.IdempotencyStore.CheckAndSet(req.IdempotencyKey, dag.WorkflowID); !ok {
		http.Error(w, "Invalid Input: idempotency key already set", http.StatusBadRequest)
		return
	}

	h.logger.InfoContext(r.Context(), "Workflow created", "DAG", dag)

	err := h.ProcessDAGAndStore(r.Context(), dag)
	if err != nil {
		http.Error(w, "Internal Server Error: "+err.Error(), http.StatusInternalServerError)
		return
	}

	resp := response.CreateWorkflow{
		ID:     dag.WorkflowID,
		Status: dag.State,
		Tasks:  make([]response.Task, 0),
	}

	for node := range dag.Graph {
		resp.Tasks = append(resp.Tasks, response.Task{
			Name:   node,
			Status: dag.State, // TODO: Change to task.state once task is construed
		})
	}

	w.WriteHeader(http.StatusOK)
	err = json.NewEncoder(w).Encode(resp)

	if err != nil {
		h.logger.ErrorContext(r.Context(), "Workflow response error", "id", dag.WorkflowID, "error", err)
	}
}

func (h *Handler) ProcessDAGAndStore(ctx context.Context, dag *workflow.DAG) error {
	for node, deps := range dag.Graph {
		h.logger.InfoContext(ctx, "ProcessDAGAndStore Debug", "node", node, "deps", deps)
		task := workflow.NewTask(ctx, h.logger, dag.WorkflowID, node, deps)
		//task.NumberOfDependencies.Store(uint64(len(task.Dependencies))) : INCORRECT INCORRECT

		err := h.storage.TaskStore.Store(task)
		if err != nil {
			return err
		}
	}

	// update dependencies count
	for node, deps := range dag.Graph {
		for _, dep := range deps {
			ctask, ok := h.storage.TaskStore.Get(dag.WorkflowID, dep)

			if !ok {
				return fmt.Errorf("Task %s not found in store", node)
			}

			ctask.NumberOfDependencies.Add(1)
		}
	}

	err := h.storage.DAGStore.Store(dag)
	if err != nil {
		return err
	}

	h.logger.InfoContext(ctx, "DAG Stored", "DAG", dag)
	return nil
}

func (h *Handler) GetDagForProcessing(_ context.Context) *workflow.DAG {
	return h.storage.DAGStore.FindAvailable()
}

func (h *Handler) StartWorkflow(ctx context.Context, logger *slog.Logger, dag *workflow.DAG) error {
	if dag.State != workflow.RUNNING {
		logger.ErrorContext(ctx, "Workflow started in Invalid state", "workflowID", dag.WorkflowID, "state", dag.State)
		return fmt.Errorf("workflow %s started in invalid state %s", dag.WorkflowID, dag.State)
	}

	// jobs will be used to keep pushing workflow tasks to this for workers to work parallely whenever possible
	// Buffering to the max number of tasks in a workflow for the worst case of parallelism
	jobs := make(chan *workflow.Task, dag.NumberOfNodes)

	// executionLog  will be used to actually the store the work log in a file
	// This will also ensure that we make sure that all workers are free
	executionLog := make(chan *workflow.Task, dag.NumberOfNodes)

	// pubWg is the waitgroup for the publisher to finish
	// without this getting over, we cannot close this worker
	//pubWg := &sync.WaitGroup{}

	go h.startPublisher(ctx, dag, jobs)

	for i := 1; i <= constants.DefaultNumberOfParallelTasks; i++ {
		go h.consumeJob(ctx, dag, jobs, executionLog)
	}

	return nil
}

func (h *Handler) startPublisher(ctx context.Context, dag *workflow.DAG, jobs chan *workflow.Task) {
	taskNames := make([]string, dag.NumberOfNodes)
	i := 0
	for node := range dag.Graph {
		taskNames[i] = dag.WorkflowID + "|" + node
		i++
	}

	p := publisher.NewPublisher(h.logger, dag.WorkflowID, h.storage, taskNames, jobs)
	err := p.StartPublishing(ctx)

	if err != nil {
		h.logger.ErrorContext(ctx, "Publishing failed", "workflowID", dag.WorkflowID, "error", err)
		return
	}
}

func (h *Handler) consumeJob(ctx context.Context, dag *workflow.DAG, jobs chan *workflow.Task, _ chan *workflow.Task) error {

	select {
	case task := <-jobs:
		h.logger.InfoContext(ctx, "Received job", "workflowID", dag.WorkflowID, "id", task.Name)
		task.Mu.Lock()
		defer task.Mu.Unlock()

		if task.State != workflow.SCHEDULED {
			h.logger.WarnContext(ctx, "Job already picked", "workflowID", dag.WorkflowID, "id", task.Name)
		}
		task.State = workflow.RUNNING

		for _, node := range task.Dependencies {
			ctask, exists := h.storage.TaskStore.Get(task.WorkflowID, node)

			ctask.Mu.Lock()
			defer ctask.Mu.Unlock()

			if !exists {
				h.logger.ErrorContext(ctx, "Task does not exist", "workflowID", dag.WorkflowID, "id", ctask.Name)
			}

			ctask.NumberOfDependencies.CompareAndSwap(ctask.NumberOfDependencies.Load(), ctask.NumberOfDependencies.Load()-1)
		}

		task.State = workflow.SUCCEEDED

		h.logger.InfoContext(ctx, "Completed job", "workflowID", dag.WorkflowID, "id", task.Name)

		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
