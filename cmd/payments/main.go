package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"time"

	"github.com/lib/pq"

	"vyshmarket/internal/api"
	"vyshmarket/internal/queue"
)

const schema = `
CREATE TABLE IF NOT EXISTS accounts (
    user_id BIGINT PRIMARY KEY CHECK (user_id > 0),
    balance BIGINT NOT NULL DEFAULT 0 CHECK (balance >= 0)
);
CREATE TABLE IF NOT EXISTS inbox (
    order_id BIGINT PRIMARY KEY,
    user_id BIGINT NOT NULL CHECK (user_id > 0),
    amount BIGINT NOT NULL CHECK (amount > 0),
    processed BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE INDEX IF NOT EXISTS inbox_pending ON inbox (order_id) WHERE NOT processed;
` + queue.OutboxSchema

type account struct {
	UserID  int64 `json:"user_id"`
	Balance int64 `json:"balance"`
}

type service struct {
	db *sql.DB
}

func main() {
	db := api.OpenDB(api.Env("DATABASE_URL", "postgres://market:market@localhost:5432/payments?sslmode=disable"), schema)
	s := service{db: db}
	broker := api.Env("AMQP_URL", queue.Broker)
	go queue.Consume(broker, queue.Requests, s.saveRequest)
	go queue.SendOutbox(db, broker, queue.Results)
	for range 2 {
		go s.processInbox()
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /accounts", s.create)
	mux.HandleFunc("POST /accounts/top-up", s.topUp)
	mux.HandleFunc("GET /accounts/balance", s.balance)
	api.Serve(":8082", mux)
}

func (s service) create(w http.ResponseWriter, r *http.Request) {
	userID, ok := api.UserID(w, r)
	if !ok {
		return
	}
	item := account{UserID: userID}
	err := s.db.QueryRowContext(r.Context(), `
		INSERT INTO accounts (user_id) VALUES ($1) ON CONFLICT DO NOTHING RETURNING balance`,
		userID).Scan(&item.Balance)
	if errors.Is(err, sql.ErrNoRows) {
		api.Error(w, http.StatusConflict, "счёт уже существует")
		return
	}
	if err != nil {
		api.DBError(w, err, "")
		return
	}
	api.JSON(w, http.StatusCreated, item)
}

func (s service) topUp(w http.ResponseWriter, r *http.Request) {
	userID, ok := api.UserID(w, r)
	if !ok {
		return
	}
	var input struct {
		Amount int64 `json:"amount"`
	}
	if !api.ReadJSON(w, r, &input) {
		return
	}
	if input.Amount <= 0 {
		api.Error(w, http.StatusBadRequest, "укажите положительную сумму")
		return
	}
	item := account{UserID: userID}
	err := s.db.QueryRowContext(r.Context(), `
		UPDATE accounts SET balance = balance + $1 WHERE user_id = $2 RETURNING balance`,
		input.Amount, userID).Scan(&item.Balance)
	var pgErr *pq.Error
	if errors.As(err, &pgErr) && pgErr.Code == "22003" {
		api.Error(w, http.StatusConflict, "превышен максимальный баланс")
		return
	}
	if err != nil {
		api.DBError(w, err, "счёт не найден")
		return
	}
	api.JSON(w, http.StatusOK, item)
}

func (s service) balance(w http.ResponseWriter, r *http.Request) {
	userID, ok := api.UserID(w, r)
	if !ok {
		return
	}
	item := account{UserID: userID}
	err := s.db.QueryRowContext(r.Context(), `SELECT balance FROM accounts WHERE user_id = $1`, userID).Scan(&item.Balance)
	if err != nil {
		api.DBError(w, err, "счёт не найден")
		return
	}
	api.JSON(w, http.StatusOK, item)
}

func (s service) saveRequest(ctx context.Context, body []byte) error {
	var event queue.Request
	if err := json.Unmarshal(body, &event); err != nil || event.OrderID <= 0 || event.UserID <= 0 || event.Amount <= 0 {
		return queue.ErrInvalidMessage
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO inbox (order_id, user_id, amount) VALUES ($1, $2, $3)
		ON CONFLICT (order_id) DO NOTHING`, event.OrderID, event.UserID, event.Amount)
	return err
}

func (s service) processInbox() {
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := s.processOne(ctx)
		cancel()
		if errors.Is(err, sql.ErrNoRows) {
			time.Sleep(200 * time.Millisecond)
		} else if err != nil {
			log.Printf("inbox: %v", err)
			time.Sleep(time.Second)
		}
	}
}

func (s service) processOne(ctx context.Context) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var event queue.Request
	err = tx.QueryRowContext(ctx, `
		SELECT order_id, user_id, amount FROM inbox WHERE NOT processed
		ORDER BY order_id LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&event.OrderID, &event.UserID, &event.Amount)
	if err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `
		UPDATE accounts SET balance = balance - $1 WHERE user_id = $2 AND balance >= $1`,
		event.Amount, event.UserID)
	if err != nil {
		return err
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return err
	}
	status := "CANCELLED"
	if rows == 1 {
		status = "FINISHED"
	}
	body, _ := json.Marshal(queue.Result{OrderID: event.OrderID, Status: status})
	if _, err := tx.ExecContext(ctx, `INSERT INTO outbox (order_id, body) VALUES ($1, $2)`, event.OrderID, body); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE inbox SET processed = TRUE WHERE order_id = $1`, event.OrderID); err != nil {
		return err
	}
	return tx.Commit()
}
