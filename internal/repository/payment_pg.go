package repository

import (
	"context"
	"errors"
	"fmt"

	"github.com/SvRafael/payflow/internal/domain"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const pgUniqueViolationCode = "23505"

type PaymentRepository struct {
	pool *pgxpool.Pool
}

func NewPaymentRepository(pool *pgxpool.Pool) *PaymentRepository {
	return &PaymentRepository{pool: pool}
}

// CreateIdempotent retorna (payment, created, err).
// created == true significa novo registro; created == false significa replay da mesma chave.
func (r *PaymentRepository) CreateIdempotent(ctx context.Context, p *domain.Payment) (*domain.Payment, bool, error) {
	query := `
		INSERT INTO payments (
			id, idempotency_key, amount_cents, currency, status, webhook_url, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		RETURNING id, idempotency_key, amount_cents, currency, status, webhook_url, created_at, updated_at
	`

	var saved domain.Payment
	err := r.pool.QueryRow(
		ctx,
		query,
		p.ID, p.IdempotencyKey, p.AmountCents, p.Currency, p.Status, p.WebhookURL, p.CreatedAt, p.UpdatedAt,
	).Scan(
		&saved.ID, &saved.IdempotencyKey, &saved.AmountCents, &saved.Currency,
		&saved.Status, &saved.WebhookURL, &saved.CreatedAt, &saved.UpdatedAt,
	)
	if err == nil {
		return &saved, true, nil
	}

	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == pgUniqueViolationCode {
		existing, findErr := r.FindByIdempotencyKey(ctx, p.IdempotencyKey)
		if findErr != nil {
			return nil, false, fmt.Errorf("idempotency conflict lookup failed: %w", findErr)
		}
		return existing, false, nil
	}

	return nil, false, fmt.Errorf("insert payment failed: %w", err)
}

func (r *PaymentRepository) FindByIdempotencyKey(ctx context.Context, key string) (*domain.Payment, error) {
	query := `
		SELECT id, idempotency_key, amount_cents, currency, status, webhook_url, created_at, updated_at
		FROM payments
		WHERE idempotency_key = $1
	`

	var p domain.Payment
	err := r.pool.QueryRow(ctx, query, key).Scan(
		&p.ID, &p.IdempotencyKey, &p.AmountCents, &p.Currency,
		&p.Status, &p.WebhookURL, &p.CreatedAt, &p.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	return &p, nil
}
