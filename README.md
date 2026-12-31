# PayFlow — Mini-Gateway de Pagamentos Assíncrono

Projeto desenvolvido em **Go (Golang)** simulando o fluxo de um gateway de pagamentos e notificações, aplicando padrões essenciais de sistemas financeiros e microsserviços modernos.

## Arquitetura e Conceitos

O sistema é dividido em três serviços enxutos que se comunicam de forma síncrona (gRPC) e assíncrona (Kafka):

- **`checkout-api` (REST / Gin):** Porta de entrada externa. Recebe pedidos de pagamento com o header `Idempotency-Key` e se comunica internamente com o núcleo via gRPC.
- **`payment-core` (gRPC + PostgreSQL):** Garante a idempotência no banco de dados (`UNIQUE CONSTRAINT`), persiste o pagamento e publica eventos no Kafka.
- **`webhook-dispatcher` (Kafka Consumer):** Consome atualizações de status e dispara webhooks assinados (HMAC-SHA256) com retry exponencial e DLQ (Dead Letter Queue).

### Pilares do projeto
- **Idempotência:** Evita cobranças duplicadas em reenvios de requisição (`Idempotency-Key`).
- **gRPC + Protocol Buffers:** Comunicação interna tipada e de baixa latência entre microsserviços.
- **Mensageria (Apache Kafka):** Processamento assíncrono e desacoplado de pagamentos e eventos.
- **Webhooks Resilientes:** Assinatura criptográfica HMAC, backoff exponencial e DLQ.

## Como rodar a infraestrutura local

Pré-requisitos: **Go 1.22+** e **Docker / Docker Compose**.

```bash
# Subir PostgreSQL e Apache Kafka (modo KRaft)
docker compose up -d

# Verificar se os serviços estão ativos
docker compose ps