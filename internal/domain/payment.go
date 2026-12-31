package domain

import (
	"errors"
	"time"

	"github.com/google/uuid"
)

const (
	StatusPending  = "PENDING"
	StatusApproved = "APPROVED"
	StatusFailed   = "FAILED"
)

var (
	ErrInvalidAmount      = errors.New("amount_cents must be greater than zero")
	ErrMissingIdempotency = errors.New("idempotency_key is required")
	ErrMissingWebhookURL  = errors.New("webhook_url is required")
)

type Payment struct {
	ID             uuid.UUID `json:"id"`
	IdempotencyKey string    `json:"idempotency_key"`
	AmountCents    int64     `json:"amount_cents"`
	Currency       string    `json:"currency"`
	Status         string    `json:"status"`
	WebhookURL     string    `json:"webhook_url"`
	CreatedAt      time.Time `json:"created_at"`
	UpdatedAt      time.Time `json:"updated_at"`
}

func NewPayment(idempotencyKey string, amountCents int64, currency, webhookURL string) (*Payment, error) {
	if idempotencyKey == "" {
		return nil, ErrMissingIdempotency
	}
	if amountCents <= 0 {
		return nil, ErrInvalidAmount
	}
	if webhookURL == "" {
		return nil, ErrMissingWebhookURL
	}
	if currency == "" {
		currency = "BRL"
	}

	now := time.Now().UTC()
	return &Payment{
		ID:             uuid.New(),
		IdempotencyKey: idempotencyKey,
		AmountCents:    amountCents,
		Currency:       currency,
		Status:         StatusPending,
		WebhookURL:     webhookURL,
		CreatedAt:      now,
		UpdatedAt:      now,
	}, nil
}
