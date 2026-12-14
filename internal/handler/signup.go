// Package handler: Gin HTTP handlers.
package handler

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"high-throughput-signup/internal/queue"
	"high-throughput-signup/internal/service"
)

type SignupHandler struct {
	service        *service.SignupService
	requestTimeout time.Duration
}

func NewSignupHandler(s *service.SignupService, requestTimeout time.Duration) *SignupHandler {
	return &SignupHandler{service: s, requestTimeout: requestTimeout}
}

type signupBody struct {
	GoogleSub string `json:"google_sub" binding:"required"`
	Email     string `json:"email"      binding:"required,email"`
	Name      string `json:"name"`
}

// Signup: POST /signup. Blocks until the worker reports the result or the timeout hits.
func (h *SignupHandler) Signup(c *gin.Context) {
	var body signupBody
	if err := c.ShouldBindJSON(&body); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), h.requestTimeout)
	defer cancel()

	userID, err := h.service.Signup(ctx, service.SignupRequest{
		GoogleSub: body.GoogleSub,
		Email:     body.Email,
		Name:      body.Name,
	})

	switch {
	case err == nil:
		c.JSON(http.StatusCreated, gin.H{"message": "Signup successful", "user_id": userID})
	case errors.Is(err, queue.ErrQueueFull), errors.Is(err, queue.ErrShuttingDown):
		c.Header("Retry-After", "1")
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "busy, retry"})
	case errors.Is(err, service.ErrTimeout):
		c.JSON(http.StatusGatewayTimeout, gin.H{"error": "timeout"})
	default:
		c.JSON(http.StatusInternalServerError, gin.H{"error": "signup failed"})
	}
}
