// Command gen_token prints a client JWT that the masters accept, for use with
// the client's -token flag. It reads the same config as the masters
// (CONDUCTOR_PROFILE, JWT_SECRET_KEY), so the token's secret, issuer and
// audience always match theirs. Run it from the repository root.
package main

import (
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/francisco3ferraz/conductor/internal/config"
	"github.com/francisco3ferraz/conductor/internal/security"
	"go.uber.org/zap"
)

func main() {
	user := flag.String("user", "test-user", "User ID")
	ttl := flag.Duration("ttl", 24*time.Hour, "How long the token is valid")
	flag.Parse()

	cfg, err := config.Load("")
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	auth := security.NewAuthManager(&security.JWTConfig{
		SecretKey: cfg.Security.JWT.SecretKey,
		Issuer:    cfg.Security.JWT.Issuer,
		Audience:  cfg.Security.JWT.Audience,
	}, zap.NewNop())
	token, err := auth.GenerateToken(*user, security.RoleClient, *ttl)
	if err != nil {
		log.Fatalf("Failed to sign token: %v", err)
	}
	fmt.Println(token)
}
