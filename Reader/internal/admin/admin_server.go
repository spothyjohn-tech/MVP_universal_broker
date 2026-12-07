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
	"github.com/golang-jwt/jwt/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
	"golang.org/x/crypto/bcrypt"
)

var jwtSecret = []byte("super-secret-key-for-mvp")
// Свой тип для ключа контекста, чтобы избежать коллизий
type contextKey string

// Константа с ключом
const roleCtxKey contextKey = "role"

// AdminServer — тонкий HTTP-фасад над уже открытыми соединениями.
// Ничего не знает о domain/usecase, только о физических драйверах.
type AdminServer struct {
	pgPool       *pgxpool.Pool
	chConn       clickhouse.Conn
	amqpConn     *amqp.Connection
	writerQueue  string
	processedCnt *atomic.Int64
	httpSrv      *http.Server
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

	// Публичные ручки
	mux.HandleFunc("/", s.handleIndex)
	mux.HandleFunc("/api/login", s.handleLogin)
	mux.HandleFunc("/api/register", s.handleRegister)
	mux.HandleFunc("/api/logout", s.handleLogout)

	// Защищенные ручки (только для авторизованных)
	mux.HandleFunc("/api/health", s.authMiddleware(s.handleHealth))
	mux.HandleFunc("/api/recent", s.authMiddleware(s.handleRecent))
	
	// Ручка нагрузочного теста (только для админа)
	mux.HandleFunc("/api/load-test", s.authMiddleware(s.adminOnly(s.handleLoadTest)))

	s.httpSrv = &http.Server{
		Addr:              addr,
		Handler:           withCORS(mux),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		 time.Sleep(1 * time.Second)

		hash, _ := bcrypt.GenerateFromPassword([]byte("admin123"), bcrypt.DefaultCost)
		_, err := s.pgPool.Exec(context.Background(), `
			INSERT INTO admin_users (login, password_hash, role) 
			VALUES ('admin', $1, 'admin') 
			ON CONFLICT (login) DO NOTHING`, 
			string(hash))
		
		if err != nil {
			slog.Error("Failed to seed default admin", "err", err)
		} else {
			slog.Info("Default admin account is ready (login: admin, pass: admin123)")
		}

		slog.Info("Admin panel listening", "addr", addr)
		if err := s.httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("admin server stopped", "err", err)
		}
	}()
	return s.httpSrv
}

// --- Auth Handlers ---------------------------------------------------------

type authReq struct {
	Login    string `json:"login"`
	Password string `json:"password"`
}

func (s *AdminServer) handleRegister(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	var req authReq
	if err := sonic.ConfigDefault.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}

	// Хэшируем пароль
	hash, _ := bcrypt.GenerateFromPassword([]byte(req.Password), bcrypt.DefaultCost)
	
	// По умолчанию регистрируем только смотрителей (observer)
	_, err := s.pgPool.Exec(r.Context(), 
		"INSERT INTO admin_users (login, password_hash, role) VALUES ($1, $2, 'observer')", 
		req.Login, string(hash))
	
	if err != nil {
		http.Error(w, "user already exists or db error", http.StatusConflict)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "registered"})
}

func (s *AdminServer) handleLogin(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	var req authReq
	if err := sonic.ConfigDefault.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}

	var hash, role string
	err := s.pgPool.QueryRow(r.Context(), 
		"SELECT password_hash, role FROM admin_users WHERE login = $1", req.Login).Scan(&hash, &role)
	
	if err != nil || bcrypt.CompareHashAndPassword([]byte(hash), []byte(req.Password)) != nil {
		http.Error(w, "invalid credentials", http.StatusUnauthorized)
		return
	}

	// Создаем JWT токен
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"login": req.Login,
		"role":  role,
		"exp":   time.Now().Add(24 * time.Hour).Unix(),
	})
	tokenString, _ := token.SignedString(jwtSecret)

	// Ставим HttpOnly Cookie
	http.SetCookie(w, &http.Cookie{
		Name:     "admin_token",
		Value:    tokenString,
		Path:     "/",
		HttpOnly: true,
		MaxAge:   86400,
	})

	writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "role": role})
}

func (s *AdminServer) handleLogout(w http.ResponseWriter, r *http.Request) {
	http.SetCookie(w, &http.Cookie{
		Name:   "admin_token",
		Value:  "",
		Path:   "/",
		MaxAge: -1,
	})
	writeJSON(w, http.StatusOK, map[string]string{"status": "logged_out"})
}

// --- Middleware ------------------------------------------------------------

func (s *AdminServer) authMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		cookie, err := r.Cookie("admin_token")
		if err != nil {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}

		token, err := jwt.Parse(cookie.Value, func(t *jwt.Token) (interface{}, error) {
			return jwtSecret, nil
		})
		if err != nil || !token.Valid {
			http.Error(w, "invalid token", http.StatusUnauthorized)
			return
		}

		// Прокидываем роль в контекст
		claims := token.Claims.(jwt.MapClaims)
		ctx := context.WithValue(r.Context(), roleCtxKey, claims["role"].(string))
		next(w, r.WithContext(ctx))
	}
}

func (s *AdminServer) adminOnly(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		role := r.Context().Value(roleCtxKey)
		if role != "admin" {
			http.Error(w, "forbidden: admins only", http.StatusForbidden)
			return
		}
		next(w, r)
	}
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
		"role": r.Context().Value(roleCtxKey), 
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