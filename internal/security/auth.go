// Package security loads TLS certificates, and issues and checks the tokens that
// callers of a master present.
package security

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/francisco3ferraz/conductor/api/proto"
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

type JWTConfig struct {
	SecretKey       string
	Issuer          string
	Audience        string
	SkipExpiry      bool
	DevelopmentMode bool // Accept requests without a valid token of the right role
}

// Role says which calls a token allows.
type Role string

const (
	RoleClient Role = "client"
	RoleNode   Role = "node" // a master or worker of the cluster
)

type Claims struct {
	jwt.RegisteredClaims
	Role Role `json:"role"`
}

func requiredRole(method string) Role {
	switch method {
	case proto.MasterService_JoinCluster_FullMethodName,
		proto.MasterService_RegisterWorker_FullMethodName,
		proto.MasterService_Heartbeat_FullMethodName,
		proto.MasterService_ReportResult_FullMethodName:
		return RoleNode
	default:
		return RoleClient
	}
}

func NewAuthManager(config *JWTConfig, logger *zap.Logger) *AuthManager {
	return &AuthManager{config: config, logger: logger}
}

func (am *AuthManager) GenerateToken(userID string, role Role, expiry time.Duration) (string, error) {
	now := time.Now()
	claims := Claims{
		RegisteredClaims: jwt.RegisteredClaims{
			Subject:   userID,
			Issuer:    am.config.Issuer,
			Audience:  jwt.ClaimStrings{am.config.Audience},
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(expiry)),
		},
		Role: role,
	}
	token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(am.config.SecretKey))
	if err != nil {
		return "", fmt.Errorf("failed to sign token: %w", err)
	}
	return token, nil
}

// NodeToken signs a token for one call from a master or worker. Nodes sign a new
// one for each call, so it only has to outlast the call and the difference
// between two nodes' clocks.
func (am *AuthManager) NodeToken(nodeID string) (string, error) {
	return am.GenerateToken(nodeID, RoleNode, 5*time.Minute)
}

func (am *AuthManager) ValidateToken(tokenString string) (*Claims, error) {
	tokenString = strings.TrimPrefix(tokenString, "Bearer ")

	token, err := jwt.ParseWithClaims(tokenString, &Claims{}, func(token *jwt.Token) (any, error) {
		if _, ok := token.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, fmt.Errorf("unexpected signing method: %v", token.Header["alg"])
		}
		return []byte(am.config.SecretKey), nil
	}, am.parserOptions()...)
	if err != nil {
		return nil, fmt.Errorf("failed to parse token: %w", err)
	}

	claims, ok := token.Claims.(*Claims)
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

// AuthInterceptor rejects gRPC calls that do not carry a valid token with the
// role the method needs, except in development mode, where it only logs them.
func (am *AuthManager) AuthInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		tokens := md.Get("authorization")
		if len(tokens) == 0 {
			return am.reject(ctx, req, info, handler, codes.Unauthenticated, "missing authorization token", nil)
		}
		claims, err := am.ValidateToken(tokens[0])
		if err != nil {
			return am.reject(ctx, req, info, handler, codes.Unauthenticated, "invalid token", err)
		}
		if required := requiredRole(info.FullMethod); claims.Role != required {
			return am.reject(ctx, req, info, handler, codes.PermissionDenied, fmt.Sprintf("needs a token with role %q, got %q", required, claims.Role), nil)
		}
		return handler(ctx, req)
	}
}

func (am *AuthManager) reject(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler, code codes.Code, reason string, err error) (any, error) {
	if am.config.DevelopmentMode {
		am.logger.Debug("DEV MODE: allowing unauthorized request", zap.String("method", info.FullMethod), zap.String("reason", reason), zap.Error(err))
		return handler(ctx, req)
	}
	am.logger.Warn("Rejected request", zap.String("method", info.FullMethod), zap.String("reason", reason), zap.Error(err))
	return nil, status.Error(code, reason)
}
