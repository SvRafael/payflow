package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"time"

	paymentv1 "github.com/SvRafael/payflow/gen/payment/v1"
	"github.com/gin-gonic/gin"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type createPaymentHTTPRequest struct {
	AmountCents int64  `json:"amount_cents" binding:"required,gt=0"`
	Currency    string `json:"currency" binding:"required"`
	WebhookURL  string `json:"webhook_url"`
}

func main() {
	grpcAddr := os.Getenv("PAYMENT_GRPC_ADDR")
	if grpcAddr == "" {
		grpcAddr = "localhost:50051"
	}

	httpAddr := os.Getenv("HTTP_ADDR")
	if httpAddr == "" {
		httpAddr = ":8080"
	}

	conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("grpc dial error: %v", err)
	}
	defer conn.Close()

	client := paymentv1.NewPaymentServiceClient(conn)

	r := gin.Default()

	r.POST("/payments", func(c *gin.Context) {
		idemKey := c.GetHeader("Idempotency-Key")
		if idemKey == "" {
			c.JSON(http.StatusBadRequest, gin.H{"error": "Idempotency-Key header is required"})
			return
		}

		var req createPaymentHTTPRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}

		ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
		defer cancel()

		resp, err := client.CreatePayment(ctx, &paymentv1.CreatePaymentRequest{
			IdempotencyKey: idemKey,
			AmountCents:    req.AmountCents,
			Currency:       req.Currency,
			WebhookUrl:     req.WebhookURL,
		})
		if err != nil {
			c.JSON(http.StatusBadGateway, gin.H{"error": err.Error()})
			return
		}

		status := http.StatusOK
		if resp.GetCreated() {
			status = http.StatusCreated
		}

		c.JSON(status, gin.H{
			"created": resp.GetCreated(),
			"payment": resp.GetPayment(),
		})
	})

	r.GET("/payments/:id", func(c *gin.Context) {
		ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
		defer cancel()

		resp, err := client.GetPayment(ctx, &paymentv1.GetPaymentRequest{
			Id: c.Param("id"),
		})
		if err != nil {
			c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
			return
		}

		c.JSON(http.StatusOK, gin.H{"payment": resp.GetPayment()})
	})

	log.Printf("checkout-api listening on %s (grpc=%s)", httpAddr, grpcAddr)
	if err := r.Run(httpAddr); err != nil {
		log.Fatalf("http server error: %v", err)
	}
}
