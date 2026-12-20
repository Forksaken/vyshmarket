package api

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"time"

	_ "github.com/lib/pq"
)

func Env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func OpenDB(url, schema string) *sql.DB {
	db, err := sql.Open("postgres", url)
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := db.ExecContext(ctx, schema); err != nil {
		log.Fatal(err)
	}
	return db
}

func Serve(addr string, handler http.Handler) {
	server := http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
	}
	log.Fatal(server.ListenAndServe())
}

func ID(value string) (int64, bool) {
	id, err := strconv.ParseInt(value, 10, 64)
	return id, err == nil && id > 0
}

func UserID(w http.ResponseWriter, r *http.Request) (int64, bool) {
	id, ok := ID(r.URL.Query().Get("user_id"))
	if !ok {
		Error(w, http.StatusBadRequest, "укажите положительный целый user_id")
	}
	return id, ok
}

func ReadJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	body := http.MaxBytesReader(w, r.Body, 64<<10)
	decoder := json.NewDecoder(body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil || decoder.Decode(new(any)) != io.EOF {
		Error(w, http.StatusBadRequest, "некорректное тело запроса")
		return false
	}
	return true
}

func JSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(value)
}

func Error(w http.ResponseWriter, status int, message string) {
	JSON(w, status, map[string]string{"error": message})
}

func DBError(w http.ResponseWriter, err error, missing string) {
	if errors.Is(err, sql.ErrNoRows) && missing != "" {
		Error(w, http.StatusNotFound, missing)
		return
	}
	log.Print(err)
	Error(w, http.StatusInternalServerError, "ошибка базы данных")
}
