package handlers

import (
	"context"
	"database/sql"
	"encoding/json"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/redis/go-redis/v9"
)

type Handler struct {
	DB  *sql.DB
	RDB *redis.Client
	NC  *nats.Conn
	Ctx context.Context
}

func NewHandler(db *sql.DB, rdb *redis.Client, nc *nats.Conn, ctx context.Context) *Handler {
	return &Handler{
		DB:  db,
		RDB: rdb,
		NC:  nc,
		Ctx: ctx,
	}
}

type User struct {
	ID    int    `json:"id"`
	Name  string `json:"name"`
	Email string `json:"email"`
}

func (h *Handler) UsersHandler(w http.ResponseWriter, r *http.Request) {

	if r.Method == "POST" {
		h.CreateUser(w, r)
		return
	}

	if r.Method == "GET" {
		h.GetUsers(w, r)
		return
	}

	http.Error(w, "Method not allowed", 405)
}

func (h *Handler) UserHandler(w http.ResponseWriter, r *http.Request) {

	idStr := strings.TrimPrefix(r.URL.Path, "/users/")
	id, err := strconv.Atoi(idStr)

	if err != nil {
		http.Error(w, "Invalid ID", 400)
		return
	}

	if r.Method == "GET" {
		h.GetUser(w, id)
		return
	}

	if r.Method == "PUT" {
		h.UpdateUser(w, r, id)
		return
	}

	if r.Method == "DELETE" {
		h.DeleteUser(w, id)
		return
	}

	http.Error(w, "Method not allowed", 405)
}

func (h *Handler) CreateUser(w http.ResponseWriter, r *http.Request) {

	var user User
	json.NewDecoder(r.Body).Decode(&user)

	err := h.DB.QueryRow(
		"INSERT INTO users(name,email) VALUES($1,$2) RETURNING id",
		user.Name,
		user.Email,
	).Scan(&user.ID)

	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}

	h.RDB.Del(h.Ctx, "users:all")

	event, _ := json.Marshal(user)
	h.NC.Publish("user.created", event)

	log.Println("Event published: user.created")

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(user)
}

func (h *Handler) GetUsers(w http.ResponseWriter, r *http.Request) {

	cacheKey := "users:all"

	val, err := h.RDB.Get(h.Ctx, cacheKey).Result()

	if err == nil {
		log.Println("CACHE HIT (Redis users list)")
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(val))
		return
	}

	log.Println("CACHE MISS (Postgres users list)")

	rows, err := h.DB.Query("SELECT id,name,email FROM users")
	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}

	defer rows.Close()

	var users []User

	for rows.Next() {

		var user User

		err := rows.Scan(&user.ID, &user.Name, &user.Email)
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}

		users = append(users, user)
	}

	jsonData, _ := json.Marshal(users)

	h.RDB.Set(h.Ctx, cacheKey, jsonData, 10*time.Minute)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(users)
}

func (h *Handler) GetUser(w http.ResponseWriter, id int) {

	cacheKey := "user:" + strconv.Itoa(id)

	val, err := h.RDB.Get(h.Ctx, cacheKey).Result()

	if err == nil {
		log.Println("CACHE HIT (Redis)")
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(val))
		return
	}

	log.Println("CACHE MISS (Postgres)")

	var user User

	err = h.DB.QueryRow(
		"SELECT id,name,email FROM users WHERE id=$1",
		id,
	).Scan(&user.ID, &user.Name, &user.Email)

	if err != nil {
		http.Error(w, "User not found", 404)
		return
	}

	jsonData, _ := json.Marshal(user)

	h.RDB.Set(h.Ctx, cacheKey, jsonData, 10*time.Minute)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(user)
}

func (h *Handler) UpdateUser(w http.ResponseWriter, r *http.Request, id int) {

	var user User
	json.NewDecoder(r.Body).Decode(&user)

	_, err := h.DB.Exec(
		"UPDATE users SET name=$1,email=$2 WHERE id=$3",
		user.Name,
		user.Email,
		id,
	)

	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}

	cacheKey := "user:" + strconv.Itoa(id)

	h.RDB.Del(h.Ctx, cacheKey)
	h.RDB.Del(h.Ctx, "users:all")

	user.ID = id

	event, _ := json.Marshal(user)
	h.NC.Publish("user.updated", event)

	log.Println("Event published: user.updated")

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(user)
}

func (h *Handler) DeleteUser(w http.ResponseWriter, id int) {

	_, err := h.DB.Exec("DELETE FROM users WHERE id=$1", id)

	if err != nil {
		http.Error(w, err.Error(), 500)
		return
	}

	cacheKey := "user:" + strconv.Itoa(id)

	h.RDB.Del(h.Ctx, cacheKey)
	h.RDB.Del(h.Ctx, "users:all")

	h.NC.Publish("user.deleted", []byte(strconv.Itoa(id)))

	log.Println("Event published: user.deleted")

	w.Write([]byte("User deleted"))
}
