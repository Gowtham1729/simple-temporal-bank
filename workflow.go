package main

import (
	"time"

	"github.com/shopspring/decimal"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

type Compensations struct {
	actions []func(ctx workflow.Context)
}

func (c *Compensations) Add(action func(ctx workflow.Context)) {
	c.actions = append(c.actions, action)
}

func (c *Compensations) Run(ctx workflow.Context) {
	// Execute in reverse order (LIFO)
	for i := len(c.actions) - 1; i >= 0; i-- {
		c.actions[i](ctx)
	}
}

// MoneyTransferInput represents the starting payload of our saga workflow
type MoneyTransferInput struct {
	FromAccountID string `json:"fromAccountId"`
	ToAccountID   string `json:"toAccountId"`
	Amount        string `json:"amount"`
}

// MoneyTransferWorkflow orchestrates the symmetric debit/credit sequence with an in-memory Saga stack
func MoneyTransferWorkflow(ctx workflow.Context, input MoneyTransferInput) (err error) {
	logger := workflow.GetLogger(ctx)
	logger.Info("Starting money transfer workflow", "From", input.FromAccountID, "To", input.ToAccountID, "Amount", input.Amount)

	ao := workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2.0,
			MaximumAttempts:    3,
		},
	}
	ctx = workflow.WithActivityOptions(ctx, ao)

	var amountDec decimal.Decimal
	amountDec, err = decimal.NewFromString(input.Amount)
	if err != nil {
		logger.Error("Unable to parse amount", "error", err)
		return err
	}

	var compensations Compensations
	defer func() {
		if err != nil {
			logger.Error("Workflow failed! Executing saga compensations.")
			disconnectedCtx, cancel := workflow.NewDisconnectedContext(ctx)
			defer cancel()
			compensations.Run(disconnectedCtx)
		}
	}()

	debitInput := TransferActivityInput{
		AccountID:      input.FromAccountID,
		Amount:         amountDec,
		IdempotencyKey: workflow.GetInfo(ctx).WorkflowExecution.ID + "-debit",
	}

	err = workflow.ExecuteActivity(ctx, DebitActivity, debitInput).Get(ctx, nil)
	if err != nil {
		logger.Error("Debit activity failed. No compensation needed as step 1 failed.", "Error", err)
		return err
	}

	compensations.Add(func(compCtx workflow.Context) {
		// Define custom ActivityOptions for Saga compensations (unlimited attempts)
		compAO := workflow.ActivityOptions{
			StartToCloseTimeout: 10 * time.Second,
			RetryPolicy: &temporal.RetryPolicy{
				InitialInterval:    time.Second,
				BackoffCoefficient: 2.0,
				MaximumAttempts:    0, // 0 means unlimited retries in Temporal
			},
		}
		compCtx = workflow.WithActivityOptions(compCtx, compAO)
		_ = workflow.ExecuteActivity(compCtx, RefundDebitActivity, debitInput).Get(compCtx, nil)
	})

	creditInput := TransferActivityInput{
		AccountID:      input.ToAccountID,
		Amount:         amountDec,
		IdempotencyKey: workflow.GetInfo(ctx).WorkflowExecution.ID + "-credit",
	}

	err = workflow.ExecuteActivity(ctx, CreditActivity, creditInput).Get(ctx, nil)
	if err != nil {
		logger.Error("Credit activity failed!", "Error", err)
		return err
	}

	logger.Info("Money transfer workflow completed successfully!")
	return nil
}
