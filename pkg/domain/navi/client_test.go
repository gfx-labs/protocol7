package navi

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/mocks"
)

func TestListLearningsDecodesDedupesAndSorts(t *testing.T) {
	data := converter.GetDefaultDataConverter()
	t1 := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 11, 21, 10, 0, 0, 0, time.UTC)

	exec := func(e LearningEntry, indexedState string) *workflowpb.WorkflowExecutionInfo {
		memo, err := data.ToPayload(e)
		require.NoError(t, err)
		info := &workflowpb.WorkflowExecutionInfo{
			Memo: &commonpb.Memo{Fields: map[string]*commonpb.Payload{MemoLearningEntry: memo}},
		}
		if indexedState != "" {
			attr, err := data.ToPayload(indexedState)
			require.NoError(t, err)
			info.SearchAttributes = &commonpb.SearchAttributes{
				IndexedFields: map[string]*commonpb.Payload{AttributeLearningState.GetName(): attr},
			}
		}
		return info
	}

	c := &mocks.Client{}
	c.On("ListWorkflow", mock.Anything, mock.MatchedBy(func(req *workflowservice.ListWorkflowExecutionsRequest) bool {
		return req.GetQuery() == LearningQueryAll && len(req.GetNextPageToken()) == 0
	})).Return(&workflowservice.ListWorkflowExecutionsResponse{
		Executions: []*workflowpb.WorkflowExecutionInfo{
			exec(LearningEntry{ID: "older", Title: "Older", Recorded: t1, State: LearningOpen}, string(LearningApplied)),
			exec(LearningEntry{ID: "older", Title: "Older duplicate", Recorded: t1, State: LearningOpen}, string(LearningOpen)),
			{}, // missing memo, skipped
		},
		NextPageToken: []byte("page2"),
	}, nil).Once()
	c.On("ListWorkflow", mock.Anything, mock.MatchedBy(func(req *workflowservice.ListWorkflowExecutionsRequest) bool {
		return req.GetQuery() == LearningQueryAll && string(req.GetNextPageToken()) == "page2"
	})).Return(&workflowservice.ListWorkflowExecutionsResponse{
		Executions: []*workflowpb.WorkflowExecutionInfo{
			exec(LearningEntry{ID: "newer", Title: "Newer", Recorded: t2, State: LearningOpen}, ""),
		},
	}, nil).Once()

	got, err := ListLearnings(context.Background(), c)
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, "newer", got[0].ID)
	assert.Equal(t, LearningOpen, got[0].State)
	assert.Equal(t, "older", got[1].ID)
	assert.Equal(t, LearningApplied, got[1].State)
	assert.Equal(t, "Older", got[1].Title)
	c.AssertExpectations(t)
}

func TestDecideLearning(t *testing.T) {
	want := LearningEntry{ID: "a1", Title: "Fixed", State: LearningApplied, PR: "https://github.com/gfx-labs/protocol7/pull/1"}
	decision := LearningDecision{Action: "apply", PR: want.PR, By: "curator"}

	handle := &mocks.WorkflowUpdateHandle{}
	handle.On("Get", mock.Anything, mock.Anything).Return(nil).Run(func(args mock.Arguments) {
		out := args.Get(1).(*LearningEntry)
		*out = want
	}).Once()

	c := &mocks.Client{}
	c.On("UpdateWorkflow", mock.Anything, mock.MatchedBy(func(opts client.UpdateWorkflowOptions) bool {
		return opts.WorkflowID == LearningWorkflowID("a1") &&
			opts.UpdateName == UpdateLearningDecide &&
			opts.WaitForStage == client.WorkflowUpdateStageCompleted &&
			len(opts.Args) == 1 &&
			opts.Args[0] == decision
	})).Return(handle, nil).Once()

	got, err := DecideLearning(context.Background(), c, "a1", decision)
	require.NoError(t, err)
	assert.Equal(t, want, got)
	c.AssertExpectations(t)
	handle.AssertExpectations(t)
}
