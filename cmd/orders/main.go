package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"strings"

	"vyshmarket/internal/api"
	"vyshmarket/internal/queue"
)

const schema = `
CREATE TABLE IF NOT EXISTS orders (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id BIGINT NOT NULL CHECK (user_id > 0),
    amount BIGINT NOT NULL CHECK (amount > 0),
    description TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'NEW' CHECK (status IN ('NEW', 'FINISHED', 'CANCELLED'))
);
CREATE INDEX IF NOT EXISTS orders_user ON orders (user_id, id);
` + queue.OutboxSchema

type order struct {
	ID          int64  `json:"id"`
	UserID      int64  `json:"user_id"`
	Amount      int64  `json:"amount"`
	Description string `json:"description"`
	Status      string `json:"status"`
}

type service struct {
	db *sql.DB
}

func main() {
	db := api.OpenDB(api.Env("DATABASE_URL", "postgres://market:market@localhost:5432/orders?sslmode=disable"), schema)
	s := service{db: db}
	broker := api.Env("AMQP_URL", queue.Broker)
	go queue.SendOutbox(db, broker, queue.Requests)
	go queue.Consume(broker, queue.Results, s.saveResult)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /orders", s.create)
	mux.HandleFunc("GET /orders", s.list)
	mux.HandleFunc("GET /orders/{id}", s.get)
	api.Serve(":8081", mux)
}

func (s service) create(w http.ResponseWriter, r *http.Request) {
	userID, ok := api.UserID(w, r)
	if !ok {
		return
	}
	var input struct {
		Amount      int64  `json:"amount"`
		Description string `json:"description"`
	}
	if !api.ReadJSON(w, r, &input) {
		return
	}
	if input.Amount <= 0 || strings.ContainsRune(input.Description, 0) {
		api.Error(w, http.StatusBadRequest, "укажите положительную сумму и корректное описание")
		return
	}

	ctx := r.Context()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		api.DBError(w, err, "")
		return
	}
	defer tx.Rollback()

	item := order{UserID: userID, Amount: input.Amount, Description: input.Description}
	err = tx.QueryRowContext(ctx, `
		INSERT INTO orders (user_id, amount, description) VALUES ($1, $2, $3)
		RETURNING id, status`, item.UserID, item.Amount, item.Description).Scan(&item.ID, &item.Status)
	if err != nil {
		api.DBError(w, err, "")
		return
	}
	body, _ := json.Marshal(queue.Request{OrderID: item.ID, UserID: userID, Amount: input.Amount})
	_, err = tx.ExecContext(ctx, `INSERT INTO outbox (order_id, body) VALUES ($1, $2)`, item.ID, body)
	if err != nil {
		api.DBError(w, err, "")
		return
	}
	if err := tx.Commit(); err != nil {
		api.DBError(w, err, "")
		return
	}
	api.JSON(w, http.StatusCreated, item)
}

func (s service) list(w http.ResponseWriter, r *http.Request) {
	userID, ok := api.UserID(w, r)
	if !ok {
		return
	}
	rows, err := s.db.QueryContext(r.Context(), `
		SELECT id, user_id, amount, description, status FROM orders WHERE user_id = $1 ORDER BY id`, userID)
	if err != nil {
		api.DBError(w, err, "")
		return
	}
	defer rows.Close()
	items := []order{}
	for rows.Next() {
		var item order
		if err := rows.Scan(&item.ID, &item.UserID, &item.Amount, &item.Description, &item.Status); err != nil {
			api.DBError(w, err, "")
			return
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		api.DBError(w, err, "")
		return
	}
	api.JSON(w, http.StatusOK, items)
}

func (s service) get(w http.ResponseWriter, r *http.Request) {
	userID, ok := api.UserID(w, r)
	if !ok {
		return
	}
	id, ok := api.ID(r.PathValue("id"))
	if !ok {
		api.Error(w, http.StatusBadRequest, "укажите положительный целый id заказа")
		return
	}
	var item order
	err := s.db.QueryRowContext(r.Context(), `
		SELECT id, user_id, amount, description, status FROM orders WHERE id = $1 AND user_id = $2`,
		id, userID).Scan(&item.ID, &item.UserID, &item.Amount, &item.Description, &item.Status)
	if err != nil {
		api.DBError(w, err, "заказ не найден")
		return
	}
	api.JSON(w, http.StatusOK, item)
}

func (s service) saveResult(ctx context.Context, body []byte) error {
	var result queue.Result
	if err := json.Unmarshal(body, &result); err != nil || result.OrderID <= 0 ||
		(result.Status != "FINISHED" && result.Status != "CANCELLED") {
		return queue.ErrInvalidMessage
	}
	_, err := s.db.ExecContext(ctx, `UPDATE orders SET status = $1 WHERE id = $2 AND status = 'NEW'`,
		result.Status, result.OrderID)
	return err
}
