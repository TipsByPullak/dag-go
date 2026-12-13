package publisher

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/TipsByPullak/phonepe-coding-round/internal/store"
	"github.com/TipsByPullak/phonepe-coding-round/internal/workflow"
)

type Publisher struct {
	logger  *slog.Logger
	storage *store.Store

	WorkflowID string
	taskNames  []string
	pubQueue   chan *workflow.Task
}

func NewPublisher(logger *slog.Logger, workflowID string, storage *store.Store, taskNames []string, pubQueue chan *workflow.Task) *Publisher {
	return &Publisher{
		logger:     logger,
		storage:    storage,
		taskNames:  taskNames,
		WorkflowID: workflowID,
		pubQueue:   pubQueue,
	}
}

func (p *Publisher) StartPublishing(ctx context.Context) error {
	go func() {
		tasks, ok := p.storage.TaskStore.GetByWorkflowID(p.WorkflowID)
		if !ok {
			p.logger.WarnContext(ctx, "No task found for workflow during publish: ", "workflowID", p.WorkflowID)
		}
		
		for _, taskName := range tasks {
			task, exists := p.storage.TaskStore.Get(p.WorkflowID, taskName)
			if !exists {
				return fmt.Errorf("workflow %s: task %s not found", p.WorkflowID, taskName)
			}

			task.Mu.Lock()
			if task.NumberOfDependencies.Load() == 0 && task.State == workflow.PENDING {
				task.State = workflow.SCHEDULED
				task.Mu.Unlock()

				if err := p.publish(ctx, task); err != nil {
					return err
				}
			}
			task.Mu.Unlock()
		}
	}()

	return nil
}

func (p *Publisher) OnTaskSuccess(ctx context.Context, parentTask *workflow.Task) error {
	for _, childName := range parentTask.Dependencies {
		child, exists := p.storage.TaskStore.Get(p.WorkflowID, childName)
		if !exists {
			continue
		}

		if child.NumberOfDependencies.Add(-1) == 0 {
			if err := p.publish(ctx, child); err != nil {
				return err
			}
		}
	}
	return nil
}

func (p *Publisher) publish(ctx context.Context, task *workflow.Task) error {
	select {
	case p.pubQueue <- task:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
