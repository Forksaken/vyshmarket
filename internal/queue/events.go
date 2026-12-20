package queue

const (
	Requests = "payment.requests"
	Results  = "payment.results"
	Broker   = "amqp://market:market@localhost:5672/"
)

type Request struct {
	OrderID int64 `json:"order_id"`
	UserID  int64 `json:"user_id"`
	Amount  int64 `json:"amount"`
}

type Result struct {
	OrderID int64  `json:"order_id"`
	Status  string `json:"status"`
}
