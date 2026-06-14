package main

import (
	"errors"
	"fmt"
	"sync"

	"github.com/shopspring/decimal"
)

type BankLedger struct {
	mu            sync.Mutex
	balances      map[string]decimal.Decimal
	processedKeys map[string]bool
}

func NewBankLedger() *BankLedger {
	return &BankLedger{
		mu: sync.Mutex{},
		balances: map[string]decimal.Decimal{
			"alice": decimal.NewFromFloat(500.00),
			"bob":   decimal.NewFromFloat(1000.00),
		},
		processedKeys: make(map[string]bool),
	}
}

func (b *BankLedger) Debit(accountID string, amount decimal.Decimal, idempotencyKey string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	if idempotencyKey != "" {
		if b.processedKeys[idempotencyKey] {
			fmt.Printf("[DB-LEDGER] Duplicate debit request ignored for key: %s\n", idempotencyKey)
			return nil
		}
	}

	if amount.LessThanOrEqual(decimal.Zero) {
		return errors.New("amount must be greater than zero")
	}

	if _, ok := b.balances[accountID]; !ok {
		return errors.New("account does not exist")
	}

	currentBalance := b.balances[accountID]
	if currentBalance.LessThan(amount) {
		return errors.New("insufficient balance")
	}

	b.balances[accountID] = currentBalance.Sub(amount)
	if idempotencyKey != "" {
		b.processedKeys[idempotencyKey] = true
	}
	fmt.Printf("[DB-LEDGER] Debited %s from %s. New balance: %s\n", amount, accountID, b.balances[accountID])
	return nil
}

func (b *BankLedger) Credit(accountID string, amount decimal.Decimal, idempotencyKey string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	if idempotencyKey != "" {
		if b.processedKeys[idempotencyKey] {
			fmt.Printf("[DB-LEDGER] Duplicate credit request ignored for key: %s\n", idempotencyKey)
			return nil
		}
	}

	if amount.LessThanOrEqual(decimal.Zero) {
		return errors.New("amount must be greater than zero")
	}

	if _, ok := b.balances[accountID]; !ok {
		return errors.New("account does not exist")
	}

	currentBalance := b.balances[accountID]
	b.balances[accountID] = currentBalance.Add(amount)
	if idempotencyKey != "" {
		b.processedKeys[idempotencyKey] = true
	}
	fmt.Println("DB[LEDGER]: balance credit", b.balances[accountID])

	return nil
}

func (b *BankLedger) GetBalance(accountID string) decimal.Decimal {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.balances[accountID]
}

var Ledger = NewBankLedger()
