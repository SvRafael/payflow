package main

import (
	"context"
	"errors"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	paymentv1 "github.com/SvRafael/payflow/gen/payment/v1"
	"github.com/SvRafael/payflow/internal/domain"
	"github.com/SvRafael/payflow/internal/messaging"
	"github.com/SvRafael/payflow/internal/repository"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type paymentServer struct {
	paymentv1.UnimplementedPaymentServiceServer
	repo     *repository.PaymentRepository
	producer *messaging.PaymentProducer
}

func (s *paymentServer) CreatePayment(ctx context.Context, req *paymentv1.CreatePaymentRequest) (*paymentv1.CreatePaymentResponse, error) {
	p, err := domain.NewPayment(req.GetIdempotencyKey(), req.GetAmountCents(), req.GetCurrency(), req.GetWebhookUrl())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}

	saved, created, err := s.repo.CreateIdempotent(ctx, p)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to create payment: %v", err)
	}

	if created && s.producer != nil {
		_ = s.producer.PublishPaymentCreated(ctx, messaging.PaymentEvent{
			EventType:      "payment.created",
			PaymentID:      saved.ID.String(),
			IdempotencyKey: saved.IdempotencyKey,
			AmountCents:    saved.AmountCents,
			Currency:       saved.Currency,
			Status:         saved.Status,
			OccurredAt:     saved.CreatedAt.UTC().Format(time.RFC3339),
		})
	}

	return &paymentv1.CreatePaymentResponse{
		Payment: toProtoPayment(saved),
		Created: created,
	}, nil
}

func (s *paymentServer) GetPayment(ctx context.Context, req *paymentv1.GetPaymentRequest) (*paymentv1.GetPaymentResponse, error) {
	if req.GetId() == "" {
		return nil, status.Error(codes.InvalidArgument, "id is required")
	}

	// Para a Aula 4/5 podemos adicionar FindByID no repository; por ora deixamos explícito o contrato.
	return nil, status.Error(codes.Unimplemented, "GetPayment will be wired with FindByID")
}

func toProtoPayment(p *domain.Payment) *paymentv1.Payment {
	return &paymentv1.Payment{
		Id:             p.ID.String(),
		IdempotencyKey: p.IdempotencyKey,
		AmountCents:    p.AmountCents,
		Currency:       p.Currency,
		Status:         p.Status,
		WebhookUrl:     p.WebhookURL,
		CreatedAt:      p.CreatedAt.Format(time.RFC3339),
		UpdatedAt:      p.UpdatedAt.Format(time.RFC3339),
	}
}

func main() {
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		dbURL = "postgres://postgres:postgrespassword@localhost:5432/payflow?sslmode=disable"
	}
	grpcAddr := os.Getenv("GRPC_ADDR")
	if grpcAddr == "" {
		grpcAddr = ":50051"
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		log.Fatalf("postgres pool error: %v", err)
	}
	defer pool.Close()

	lis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		log.Fatalf("listen error: %v", err)
	}

	grpcServer := grpc.NewServer()
	paymentv1.RegisterPaymentServiceServer(grpcServer, &paymentServer{
		repo: repository.NewPaymentRepository(pool),
	})

	go func() {
		log.Printf("payment-core gRPC listening on %s", grpcAddr)
		if serveErr := grpcServer.Serve(lis); serveErr != nil && !errors.Is(serveErr, grpc.ErrServerStopped) {
			log.Fatalf("grpc serve error: %v", serveErr)
		}
	}()

	<-ctx.Done()
	log.Println("shutting down payment-core gracefully...")
	grpcServer.GracefulStop()
}
