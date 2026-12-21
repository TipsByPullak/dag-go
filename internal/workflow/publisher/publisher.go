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
	for {
		tasks, ok := p.storage.TaskStore.GetByWorkflowID(p.WorkflowID)
		if !ok {
			p.logger.WarnContext(ctx, "No task found for workflow during publish: ", "workflowID", p.WorkflowID)
		}

		p.logger.Info("tasks debug", "task", tasks)

		for _, taskName := range tasks {
			task, exists := p.storage.TaskStore.Get(p.WorkflowID, taskName.Name)
			if !exists {
				p.logger.ErrorContext(ctx, "No task found for workflow during publish: ", "workflowID", p.WorkflowID)
				return fmt.Errorf("workflow %s: task %s not found", p.WorkflowID, taskName)
			}

			task.Mu.Lock()
			if task.NumberOfDependencies.Load() == 0 && task.State == workflow.PENDING {
				p.logger.InfoContext(ctx, "Publishing task: ", "workflowID", p.WorkflowID, "taskName", taskName)
				task.State = workflow.SCHEDULED
				task.Mu.Unlock()

				if err := p.publish(ctx, task); err != nil {
					p.logger.ErrorContext(ctx, "Error publishing task", "workflowID", p.WorkflowID, "taskName", taskName, "err", err)
					return err
				}

				return nil
			}
			task.Mu.Unlock()
		}
	}

	return nil
}

//func (p *Publisher) OnTaskSuccess(ctx context.Context, parentTask *workflow.Task) error {
//	for _, childName := range parentTask.Dependencies {
//		child, exists := p.storage.TaskStore.Get(p.WorkflowID, childName)
//		if !exists {
//			continue
//		}
//
//		if child.NumberOfDependencies.Sub(-1) == 0 {
//			if err := p.publish(ctx, child); err != nil {
//				return err
//			}
//		}
//	}
//	return nil
//}

func (p *Publisher) publish(ctx context.Context, task *workflow.Task) error {
	select {
	case p.pubQueue <- task:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
