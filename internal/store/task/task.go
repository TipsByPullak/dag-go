package task

import (
	"fmt"
	"log/slog"
	"sync"

	"github.com/TipsByPullak/phonepe-coding-round/internal/workflow"
)

type InMemoryStore struct {
	logger *slog.Logger
	tasks  map[string]map[string]*workflow.Task // stored as workflowID -> JSON
	mu     sync.RWMutex
}

func NewInMemoryStore(logger *slog.Logger) *InMemoryStore {
	return &InMemoryStore{logger: logger, tasks: make(map[string]map[string]*workflow.Task)}
}

func (s *InMemoryStore) Store(task *workflow.Task) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.logger.Info("store called", "task", task.Name, "deps", task.Dependencies)

	if _, ok := s.tasks[task.WorkflowID]; !ok {
		s.tasks[task.WorkflowID] = make(map[string]*workflow.Task)
	}
	if _, ok := s.tasks[task.WorkflowID][task.Name]; ok {
		return fmt.Errorf("task %s already exists for workflow %s", task.Name, task.WorkflowID)
	}

	s.tasks[task.WorkflowID][task.Name] = task
	s.logger.Info("store complete", "store", s.tasks)

	return nil
}

func (s *InMemoryStore) Get(workflowID string, taskID string) (*workflow.Task, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	tasks, ok := s.tasks[workflowID]
	if !ok {
		return nil, false
	}

	task, ok := tasks[taskID]
	if !ok {
		return nil, false
	}

	return task, ok
}

func (s *InMemoryStore) GetByWorkflowID(workflowID string) ([]*workflow.Task, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	tasks, ok := s.tasks[workflowID]
	if !ok {
		return nil, false
	}

	taskList := make([]*workflow.Task, 0)
	for _, task := range tasks {
		taskList = append(taskList, task)
	}

	return taskList, true
}
