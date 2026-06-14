package main

import (
	"context"
	"fmt"

	"github.com/shopspring/decimal"
)

type TransferActivityInput struct {
	AccountID      string          `json:"account_id"`
	Amount         decimal.Decimal `json:"amount"`
	IdempotencyKey string          `json:"idempotency_key"`
}

// DebitActivity Debit Account
func DebitActivity(ctx context.Context, input TransferActivityInput) error {
	fmt.Printf("[ACTIVITY] Attempting Debit: Account=%s, Amount=%s (Key=%s)\n", input.AccountID, input.Amount, input.IdempotencyKey)
	return Ledger.Debit(input.AccountID, input.Amount, input.IdempotencyKey)
}

// CreditActivity Credit Account
func CreditActivity(ctx context.Context, input TransferActivityInput) error {
	fmt.Printf("[ACTIVITY] Attempting Credit: Account=%s, Amount=%s (Key=%s)\n", input.AccountID, input.Amount, input.IdempotencyKey)
	return Ledger.Credit(input.AccountID, input.Amount, input.IdempotencyKey)
}

// RefundDebitActivity Refund Debit
func RefundDebitActivity(ctx context.Context, input TransferActivityInput) error {
	fmt.Printf("[SAGA COMPENSATION] Refunding Debit: Account=%s, Amount=%s\n", input.AccountID, input.Amount)
	return Ledger.Credit(input.AccountID, input.Amount, input.IdempotencyKey+"-refund")
}

// UndoCreditActivity Refund Credit
func UndoCreditActivity(ctx context.Context, input TransferActivityInput) error {
	fmt.Printf("[SAGA COMPENSATION] Undoing Credit: Account=%s, Amount=%s\n", input.AccountID, input.Amount)
	return Ledger.Debit(input.AccountID, input.Amount, input.IdempotencyKey+"-undo")
}
