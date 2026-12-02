package admin

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"sync/atomic"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/bytedance/sonic"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
)

// AdminServer — тонкий HTTP-фасад над уже открытыми соединениями.
// Ничего не знает о domain/usecase, только о физических драйверах.
type AdminServer struct {
	pgPool       *pgxpool.Pool
	chConn       clickhouse.Conn
	amqpConn     *amqp.Connection
	writerQueue  string
	processedCnt *atomic.Int64

	httpSrv *http.Server
}

// NewAdminServer собирает сервер. Все зависимости уже существуют в main reader-а.
func NewAdminServer(
	pgPool *pgxpool.Pool,
	chConn clickhouse.Conn,
	amqpConn *amqp.Connection,
	writerQueue string,
	processedCnt *atomic.Int64,
) *AdminServer {
	return &AdminServer{
		pgPool:       pgPool,
		chConn:       chConn,
		amqpConn:     amqpConn,
		writerQueue:  writerQueue,
		processedCnt: processedCnt,
	}
}

// Start поднимает :9090 в горутине и возвращает сам сервер (для graceful shutdown).
func (s *AdminServer) Start(addr string) *http.Server {
	mux := http.NewServeMux()

	mux.HandleFunc("/", s.handleIndex)
	mux.HandleFunc("/api/health", s.handleHealth)
	mux.HandleFunc("/api/load-test", s.handleLoadTest)
	mux.HandleFunc("/api/recent", s.handleRecent)

	s.httpSrv = &http.Server{
		Addr:              addr,
		Handler:           withCORS(mux),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		slog.Info("Admin panel listening", "addr", addr)
		if err := s.httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("admin server stopped", "err", err)
		}
	}()
	return s.httpSrv
}

// --- handlers ---------------------------------------------------------------

func (s *AdminServer) handleIndex(w http.ResponseWriter, r *http.Request) {
	f, err := os.Open("admin.html")
	if err != nil {
		http.Error(w, "admin.html not found next to binary", http.StatusNotFound)
		return
	}
	defer f.Close()
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	http.ServeContent(w, r, "admin.html", time.Now(), f)
}

func (s *AdminServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	type target struct {
		Name   string `json:"name"`
		OK     bool   `json:"ok"`
		Detail string `json:"detail,omitempty"`
	}

	res := make([]target, 0, 3)

	// Postgres
	pgOK := false
	if err := s.pgPool.Ping(ctx); err == nil {
		pgOK = true
	}
	detail := ""
	if !pgOK {
		detail = "ping failed"
	}
	res = append(res, target{"postgres", pgOK, detail})

	// ClickHouse
	chOK := false
	if err := s.chConn.Ping(ctx); err == nil {
		chOK = true
	}
	detail = ""
	if !chOK {
		detail = "ping failed"
	}
	res = append(res, target{"clickhouse", chOK, detail})

	// Broker
	brokerOK := s.amqpConn != nil && !s.amqpConn.IsClosed()
	detail = ""
	if !brokerOK {
		detail = "amqp closed"
	}
	res = append(res, target{"broker", brokerOK, detail})

	processed := int64(0)
	if s.processedCnt != nil {
		processed = s.processedCnt.Load()
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"targets":          res,
		"processed_total":  processed,
		"server_time_unix": time.Now().Unix(),
	})
}

func (s *AdminServer) handleLoadTest(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	if s.amqpConn == nil || s.amqpConn.IsClosed() {
		http.Error(w, "amqp connection unavailable", http.StatusServiceUnavailable)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	pubCh, err := s.amqpConn.Channel()
	if err != nil {
		http.Error(w, "open channel: "+err.Error(), http.StatusInternalServerError)
		return
	}
	defer pubCh.Close()

	// Пачка из 100 записей в одном сообщении — writer ждёт action insert_stocks.
	// Это тот же контракт, что понимает collectBatch в writer-е.
	const records = 100
	type stock struct {
		ID           string    `json:"id"`
		ProductID    string    `json:"product_id"`
		WarehouseID  string    `json:"warehouse_id"`
		CurrentStock float64   `json:"current_stock"`
		Period       time.Time `json:"period"`
	}
	now := time.Now().UTC()
	payload := make([]stock, 0, records)
	for i := 0; i < records; i++ {
		payload = append(payload, stock{
			ID:           fmt.Sprintf("adm_%d_%d", now.UnixNano(), i),
			ProductID:    fmt.Sprintf("prod_admin_%d", i%20),
			WarehouseID:  fmt.Sprintf("wh_admin_%d", i%5),
			CurrentStock: float64(i+1) * 1.5,
			Period:       now,
		})
	}

	envelope := struct {
		Action  string          `json:"action"`
		Payload json.RawMessage `json:"payload"`
	}{
		Action:  "insert_stocks",
		Payload: mustJSON(payload),
	}

	body, err := sonic.Marshal(envelope)
	if err != nil {
		http.Error(w, "marshal: "+err.Error(), http.StatusInternalServerError)
		return
	}

	err = pubCh.PublishWithContext(ctx,
		"",                // default exchange
		s.writerQueue,     // routing key == queue name
		false, false,
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Body:         body,
		},
	)
	if err != nil {
		http.Error(w, "publish: "+err.Error(), http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"status":   "published",
		"queue":    s.writerQueue,
		"records":  records,
		"timestamp": now.Format(time.RFC3339Nano),
	})
}

func (s *AdminServer) handleRecent(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	// Прямой select в обход reader-логики: admin знает про физическую схему.
	rows, err := s.pgPool.Query(ctx, `
		SELECT product_id, warehouse_id, current_stock, updated_at
		FROM stock_tables
		ORDER BY updated_at DESC
		LIMIT 15
	`)
	if err != nil {
		http.Error(w, "query: "+err.Error(), http.StatusInternalServerError)
		return
	}
	defer rows.Close()

	type row struct {
		ProductID    string    `json:"product_id"`
		WarehouseID  string    `json:"warehouse_id"`
		CurrentStock float64   `json:"current_stock"`
		UpdatedAt    time.Time `json:"updated_at"`
	}
	out := make([]row, 0, 15)
	for rows.Next() {
		var x row
		if err := rows.Scan(&x.ProductID, &x.WarehouseID, &x.CurrentStock, &x.UpdatedAt); err != nil {
			http.Error(w, "scan: "+err.Error(), http.StatusInternalServerError)
			return
		}
		out = append(out, x)
	}
	if err := rows.Err(); err != nil {
		http.Error(w, "rows: "+err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"rows": out, "count": len(out)})
}



func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = sonic.ConfigDefault.NewEncoder(w).Encode(v)
}

func mustJSON(v any) json.RawMessage {
	b, err := sonic.Marshal(v)
	if err != nil {
		return json.RawMessage(`[]`)
	}
	return b
}

func withCORS(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET,POST,OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		h.ServeHTTP(w, r)
	})
}