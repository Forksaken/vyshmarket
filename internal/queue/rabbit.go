package queue

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

const OutboxSchema = `
CREATE TABLE IF NOT EXISTS outbox (
    order_id BIGINT PRIMARY KEY,
    body BYTEA NOT NULL,
    sent BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox (order_id) WHERE NOT sent;
`

var ErrInvalidMessage = errors.New("некорректное сообщение")

func connect(url, name string) (*amqp.Connection, *amqp.Channel, error) {
	conn, err := amqp.DialConfig(url, amqp.Config{
		Heartbeat: 5 * time.Second,
		Dial:      amqp.DefaultDial(5 * time.Second),
	})
	if err != nil {
		return nil, nil, err
	}
	ch, err := conn.Channel()
	if err == nil {
		_, err = ch.QueueDeclare(name, true, false, false, false, nil)
	}
	if err != nil {
		closeConnection(conn)
		return nil, nil, err
	}
	return conn, ch, nil
}

func closeConnection(conn *amqp.Connection) {
	conn.CloseDeadline(time.Now().Add(time.Second))
}

func Consume(url, name string, handle func(context.Context, []byte) error) {
	for {
		log.Printf("%s: %v", name, consume(url, name, handle))
		time.Sleep(time.Second)
	}
}

func consume(url, name string, handle func(context.Context, []byte) error) error {
	conn, ch, err := connect(url, name)
	if err != nil {
		return err
	}
	defer closeConnection(conn)
	if err := ch.Qos(1, 0, false); err != nil {
		return err
	}
	messages, err := ch.Consume(name, "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	for msg := range messages {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := handle(ctx, msg.Body)
		cancel()
		switch {
		case errors.Is(err, ErrInvalidMessage):
			log.Printf("%s: %v", name, err)
			if err := msg.Reject(false); err != nil {
				return err
			}
		case err != nil:
			// Закрытие соединения вернёт неподтверждённое сообщение в очередь.
			return err
		default:
			if err := msg.Ack(false); err != nil {
				return err
			}
		}
	}
	return errors.New("чтение очереди прервано")
}

func SendOutbox(db *sql.DB, url, name string) {
	for {
		log.Printf("outbox %s: %v", name, sendOutbox(db, url, name))
		time.Sleep(time.Second)
	}
}

func sendOutbox(db *sql.DB, url, name string) error {
	conn, ch, err := connect(url, name)
	if err != nil {
		return err
	}
	defer closeConnection(conn)
	if err := ch.Confirm(false); err != nil {
		return err
	}
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 1))
	returns := ch.NotifyReturn(make(chan amqp.Return, 1))

	for !ch.IsClosed() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err := sendOne(ctx, db, func(body []byte) error {
			err := ch.PublishWithContext(ctx, "", name, true, false, amqp.Publishing{
				ContentType:  "application/json",
				DeliveryMode: amqp.Persistent,
				Body:         body,
			})
			if err != nil {
				return err
			}
			select {
			case result := <-confirms:
				if !result.Ack {
					return errors.New("RabbitMQ не подтвердил публикацию")
				}
			case <-ctx.Done():
				return ctx.Err()
			}
			// RabbitMQ возвращает недоставленное сообщение до подтверждения.
			select {
			case result, ok := <-returns:
				if ok {
					return fmt.Errorf("RabbitMQ вернул сообщение: %s", result.ReplyText)
				}
			default:
			}
			return nil
		})
		cancel()
		if errors.Is(err, sql.ErrNoRows) {
			time.Sleep(200 * time.Millisecond)
		} else if err != nil {
			return err
		}
	}
	return errors.New("канал RabbitMQ закрыт")
}

func sendOne(ctx context.Context, db *sql.DB, publish func([]byte) error) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	var id int64
	var body []byte
	err = tx.QueryRowContext(ctx, `
		SELECT order_id, body FROM outbox WHERE NOT sent
		ORDER BY order_id LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&id, &body)
	if err != nil {
		return err
	}
	if err := publish(body); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE outbox SET sent = TRUE WHERE order_id = $1`, id); err != nil {
		return err
	}
	return tx.Commit()
}
