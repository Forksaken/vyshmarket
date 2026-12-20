package vyshmarket_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"vyshmarket/internal/queue"
)

var client = &http.Client{Timeout: 3 * time.Second}

type testOrder struct {
	ID     int64
	Status string
}

func TestMarket(t *testing.T) {
	if os.Getenv("VYSHMARKET_INTEGRATION") != "1" {
		t.Skip("нужна запущенная система Docker Compose")
	}
	user := time.Now().UnixMicro()
	noAccount := user + 1
	parallel := user + 2
	recovery := user + 3

	t.Run("accounts and orders", func(t *testing.T) {
		eventually(t, func() bool {
			return request("GET", "/accounts/balance", user, "", 404, nil) == nil &&
				request("GET", "/orders", user, "", 200, nil) == nil
		})
		check(t, "POST", "/accounts", user, "", 201, nil)
		check(t, "POST", "/accounts", user, "", 409, nil)
		checkBalance(t, user, 0)
		check(t, "POST", "/accounts/top-up", user, `{"amount":0}`, 400, nil)
		check(t, "POST", "/orders", user, `{"amount":-1}`, 400, nil)
		check(t, "POST", "/accounts/top-up", user, `{"amount":1000}`, 200, nil)
		checkBalance(t, user, 1000)

		paid := createOrder(t, user, 300)
		waitStatus(t, user, paid, "FINISHED")
		checkBalance(t, user, 700)
		poor := createOrder(t, user, 800)
		waitStatus(t, user, poor, "CANCELLED")
		checkBalance(t, user, 700)
		missing := createOrder(t, noAccount, 100)
		waitStatus(t, noAccount, missing, "CANCELLED")
		check(t, "GET", fmt.Sprintf("/orders/%d", paid), noAccount, "", 404, nil)
		var orders []testOrder
		check(t, "GET", "/orders", user, "", 200, &orders)
		if len(orders) != 2 || orders[0].ID != paid || orders[1].ID != poor {
			t.Fatalf("список заказов: %+v", orders)
		}

		check(t, "POST", "/accounts/top-up", user, `{"amount":1000}`, 200, nil)
		check(t, "POST", "/accounts", noAccount, "", 201, nil)
		check(t, "POST", "/accounts/top-up", noAccount, `{"amount":500}`, 200, nil)
		compose(t, "restart", "payments")
		publish(t, queue.Requests, queue.Request{OrderID: paid, UserID: user, Amount: 300})
		publish(t, queue.Requests, queue.Request{OrderID: poor, UserID: user, Amount: 800})
		publish(t, queue.Requests, queue.Request{OrderID: missing, UserID: noAccount, Amount: 100})
		publish(t, queue.Results, queue.Result{OrderID: paid, Status: "CANCELLED"})
		waitStatus(t, user, createOrder(t, user, 50), "FINISHED")
		waitStatus(t, noAccount, createOrder(t, noAccount, 50), "FINISHED")
		checkBalance(t, user, 1650)
		checkBalance(t, noAccount, 450)
		for id, status := range map[int64]string{paid: "FINISHED", poor: "CANCELLED"} {
			if got := getOrder(t, user, id).Status; got != status {
				t.Fatalf("заказ %d после повтора: %s, ожидался %s", id, got, status)
			}
		}
		if got := getOrder(t, noAccount, missing).Status; got != "CANCELLED" {
			t.Fatalf("заказ без счёта после повтора: %s", got)
		}
	})

	t.Run("concurrent payments and top-ups", func(t *testing.T) {
		check(t, "POST", "/accounts", parallel, "", 201, nil)
		check(t, "POST", "/accounts/top-up", parallel, `{"amount":1000}`, 200, nil)
		const count = 16
		errs := make(chan error, 2*count)
		for range count {
			go func() {
				errs <- request("POST", "/accounts/top-up", parallel, `{"amount":100}`, 200, nil)
			}()
			go func() {
				errs <- request("POST", "/orders", parallel, `{"amount":300}`, 201, nil)
			}()
		}
		for range 2 * count {
			if err := <-errs; err != nil {
				t.Error(err)
			}
		}
		finished := 0
		eventually(t, func() bool {
			var orders []testOrder
			check(t, "GET", "/orders", parallel, "", 200, &orders)
			finished = 0
			for _, order := range orders {
				switch order.Status {
				case "FINISHED":
					finished++
				case "CANCELLED":
				default:
					return false
				}
			}
			return len(orders) == count
		})
		if finished < 3 || finished > 8 {
			t.Fatalf("успешных оплат: %d, ожидалось от 3 до 8", finished)
		}
		checkBalance(t, parallel, int64(1000+count*100-finished*300))
	})

	t.Run("recovery", func(t *testing.T) {
		check(t, "POST", "/accounts", recovery, "", 201, nil)
		check(t, "POST", "/accounts/top-up", recovery, `{"amount":1000}`, 200, nil)
		t.Cleanup(func() { compose(t, "start", "rabbitmq", "payments") })
		compose(t, "stop", "rabbitmq")
		first := createOrder(t, recovery, 200)
		if got := getOrder(t, recovery, first).Status; got != "NEW" {
			t.Fatalf("статус при выключенном брокере: %s", got)
		}
		compose(t, "restart", "orders")
		compose(t, "start", "rabbitmq")
		waitStatus(t, recovery, first, "FINISHED")
		checkBalance(t, recovery, 800)

		compose(t, "stop", "payments")
		second := createOrder(t, recovery, 100)
		eventually(t, func() bool {
			conn, err := amqp.Dial(queue.Broker)
			if err != nil {
				return false
			}
			defer conn.Close()
			ch, err := conn.Channel()
			if err != nil {
				return false
			}
			state, err := ch.QueueInspect(queue.Requests)
			return err == nil && state.Messages > 0
		})
		compose(t, "restart", "rabbitmq")
		compose(t, "start", "payments")
		waitStatus(t, recovery, second, "FINISHED")
		checkBalance(t, recovery, 700)
	})
}

func request(method, path string, user int64, body string, status int, dest any) error {
	address := fmt.Sprintf("http://localhost:8080%s?user_id=%d", path, user)
	req, err := http.NewRequest(method, address, strings.NewReader(body))
	if err != nil {
		return err
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != status {
		body, _ := io.ReadAll(res.Body)
		return fmt.Errorf("%s %s: получен %d вместо %d (%s)", method, path, res.StatusCode, status, body)
	}
	if dest != nil {
		return json.NewDecoder(res.Body).Decode(dest)
	}
	io.Copy(io.Discard, res.Body)
	return nil
}

func check(t *testing.T, method, path string, user int64, body string, status int, dest any) {
	t.Helper()
	if err := request(method, path, user, body, status, dest); err != nil {
		t.Fatal(err)
	}
}

func createOrder(t *testing.T, user, amount int64) int64 {
	t.Helper()
	var item testOrder
	body := fmt.Sprintf(`{"amount":%d,"description":"Тестовый заказ"}`, amount)
	check(t, "POST", "/orders", user, body, 201, &item)
	if item.ID <= 0 || item.Status != "NEW" {
		t.Fatalf("новый заказ: %+v", item)
	}
	return item.ID
}

func getOrder(t *testing.T, user, id int64) testOrder {
	t.Helper()
	var item testOrder
	check(t, "GET", fmt.Sprintf("/orders/%d", id), user, "", 200, &item)
	return item
}

func waitStatus(t *testing.T, user, id int64, status string) {
	t.Helper()
	var item testOrder
	path := fmt.Sprintf("/orders/%d", id)
	eventually(t, func() bool {
		err := request("GET", path, user, "", 200, &item)
		if err == nil && item.Status != "NEW" && item.Status != status {
			t.Fatalf("заказ %d: статус %s, ожидался %s", id, item.Status, status)
		}
		return err == nil && item.Status == status
	})
}

func checkBalance(t *testing.T, user, want int64) {
	t.Helper()
	var account struct {
		Balance int64
	}
	check(t, "GET", "/accounts/balance", user, "", 200, &account)
	if account.Balance != want {
		t.Fatalf("баланс %d, ожидался %d", account.Balance, want)
	}
}

func eventually(t *testing.T, ready func() bool) {
	t.Helper()
	deadline := time.Now().Add(25 * time.Second)
	for time.Now().Before(deadline) {
		if ready() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("время ожидания истекло")
}

func compose(t *testing.T, args ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", append([]string{"compose"}, args...)...)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("docker compose %v: %v\n%s", args, err, out)
	}
}

func publish(t *testing.T, name string, event any) {
	t.Helper()
	conn, err := amqp.Dial(queue.Broker)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	if err := ch.Confirm(false); err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 1))
	if err := ch.PublishWithContext(ctx, "", name, false, false, amqp.Publishing{
		DeliveryMode: amqp.Persistent,
		Body:         body,
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case confirm := <-confirms:
		if !confirm.Ack {
			t.Fatalf("RabbitMQ не подтвердил публикацию в %s", name)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
