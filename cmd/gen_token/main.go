// Command gen_token prints a JWT that the masters accept, for use with the
// client's -token flag.
package main

import (
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/francisco3ferraz/conductor/internal/security"
	"go.uber.org/zap"
)

func main() {
	secret := flag.String("secret", "production-jwt-secret-key-safe", "JWT secret key")
	user := flag.String("user", "test-user", "User ID")
	issuer := flag.String("issuer", "conductor-production", "Token issuer")
	flag.Parse()

	auth := security.NewAuthManager(&security.JWTConfig{
		SecretKey: *secret,
		Issuer:    *issuer,
		Audience:  "conductor-api",
	}, zap.NewNop())
	token, err := auth.GenerateToken(*user, 24*time.Hour)
	if err != nil {
		log.Fatalf("Failed to sign token: %v", err)
	}
	fmt.Println(token)
}
