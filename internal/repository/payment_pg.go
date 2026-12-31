package repository

import (
	"context"
	"errors"
	"fmt"

	"github.com/SvRafael/payflow/internal/domain"
	"github.com/jackc/pgx/v5"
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

var ErrPaymentNotFound = errors.New("payment not found")

func (r *PaymentRepository) FindByID(ctx context.Context, id string) (*domain.Payment, error) {
	const query = `
		SELECT id, idempotency_key, amount_cents, currency, webhook_url, status, created_at, updated_at
		FROM payments
		WHERE id = $1
	`

	var p domain.Payment
	err := r.pool.QueryRow(ctx, query, id).Scan(
		&p.ID,
		&p.IdempotencyKey,
		&p.AmountCents,
		&p.Currency,
		&p.WebhookURL,
		&p.Status,
		&p.CreatedAt,
		&p.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrPaymentNotFound
		}
		return nil, fmt.Errorf("find payment by id: %w", err)
	}

	return &p, nil
}
