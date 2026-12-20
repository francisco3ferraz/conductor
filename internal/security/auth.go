package security

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// AuthManager issues and checks the JWTs that clients and workers present to
// the masters. All tokens are signed with one shared HMAC secret.
type AuthManager struct {
	config *JWTConfig
	logger *zap.Logger
}

// JWTConfig holds JWT configuration
type JWTConfig struct {
	SecretKey       string
	Issuer          string
	Audience        string
	SkipExpiry      bool
	DevelopmentMode bool // Accept requests with a missing or invalid token
}

// NewAuthManager creates a new authentication manager
func NewAuthManager(config *JWTConfig, logger *zap.Logger) *AuthManager {
	return &AuthManager{config: config, logger: logger}
}

// GenerateToken signs a token identifying userID, valid for expiry.
func (am *AuthManager) GenerateToken(userID string, expiry time.Duration) (string, error) {
	now := time.Now()
	claims := jwt.RegisteredClaims{
		Subject:   userID,
		Issuer:    am.config.Issuer,
		Audience:  jwt.ClaimStrings{am.config.Audience},
		IssuedAt:  jwt.NewNumericDate(now),
		ExpiresAt: jwt.NewNumericDate(now.Add(expiry)),
	}
	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(am.config.SecretKey))
	if err != nil {
		return "", fmt.Errorf("failed to sign token: %w", err)
	}
	return token, nil
}

// ValidateToken checks a token's signature, expiry, issuer and audience.
func (am *AuthManager) ValidateToken(tokenString string) (*jwt.RegisteredClaims, error) {
	tokenString = strings.TrimPrefix(tokenString, "Bearer ")

	token, err := jwt.ParseWithClaims(tokenString, &jwt.RegisteredClaims{}, func(token *jwt.Token) (interface{}, error) {
		if _, ok := token.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, fmt.Errorf("unexpected signing method: %v", token.Header["alg"])
		}
		return []byte(am.config.SecretKey), nil
	}, am.parserOptions()...)
	if err != nil {
		return nil, fmt.Errorf("failed to parse token: %w", err)
	}

	claims, ok := token.Claims.(*jwt.RegisteredClaims)
	if !ok || !token.Valid {
		return nil, fmt.Errorf("invalid token")
	}
	if claims.Issuer != am.config.Issuer {
		return nil, fmt.Errorf("invalid issuer: expected %s, got %s", am.config.Issuer, claims.Issuer)
	}
	if len(claims.Audience) > 0 && claims.Audience[0] != am.config.Audience {
		return nil, fmt.Errorf("invalid audience")
	}
	return claims, nil
}

func (am *AuthManager) parserOptions() []jwt.ParserOption {
	if am.config.SkipExpiry {
		return []jwt.ParserOption{jwt.WithoutClaimsValidation()}
	}
	return nil
}

// AuthInterceptor rejects gRPC calls that do not carry a valid token, except
// in development mode, where it only logs them.
func (am *AuthManager) AuthInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		if info.FullMethod == "/grpc.health.v1.Health/Check" {
			return handler(ctx, req)
		}

		md, _ := metadata.FromIncomingContext(ctx)
		tokens := md.Get("authorization")
		if len(tokens) == 0 {
			return am.reject(ctx, req, info, handler, "missing authorization token", nil)
		}
		if _, err := am.ValidateToken(tokens[0]); err != nil {
			return am.reject(ctx, req, info, handler, "invalid token", err)
		}
		return handler(ctx, req)
	}
}

func (am *AuthManager) reject(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler, reason string, err error) (interface{}, error) {
	if am.config.DevelopmentMode {
		am.logger.Debug("DEV MODE: allowing unauthenticated request", zap.String("method", info.FullMethod), zap.String("reason", reason), zap.Error(err))
		return handler(ctx, req)
	}
	am.logger.Warn("Rejected unauthenticated request", zap.String("method", info.FullMethod), zap.String("reason", reason), zap.Error(err))
	return nil, status.Error(codes.Unauthenticated, reason)
}
