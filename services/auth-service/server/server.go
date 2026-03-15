package server

import (
	"context"
	"time"

	"github.com/sirupsen/logrus"
	"golang.org/x/crypto/bcrypt"

	"airline-booking/api-proto/auth/v1"
	"airline-booking/common/auth"
	"airline-booking/services/auth-service/repository"
)

type Server struct {
	authv1.UnimplementedAuthServiceServer
	repo   *repository.Repository
	jwt    *auth.Manager
	logger *logrus.Entry
}

func New(repo *repository.Repository, logger *logrus.Entry, jwtSecret string) *Server {
	if jwtSecret == "" {
		jwtSecret = "change-me"
	}
	jwtManager := auth.NewManager(jwtSecret, 24*time.Hour)
	return &Server{repo: repo, jwt: jwtManager, logger: logger}
}

func (s *Server) Register(ctx context.Context, req *authv1.RegisterRequest) (*authv1.RegisterResponse, error) {
	hash, err := bcrypt.GenerateFromPassword([]byte(req.Password), bcrypt.DefaultCost)
	if err != nil {
		return nil, err
	}
	userID, err := s.repo.CreateUser(ctx, req.Email, string(hash))
	if err != nil {
		s.logger.WithError(err).Warn("create user failed")
		return nil, err
	}
	return &authv1.RegisterResponse{UserId: userID, Message: "registered"}, nil
}

func (s *Server) Login(ctx context.Context, req *authv1.LoginRequest) (*authv1.LoginResponse, error) {
	userID, hash, err := s.repo.GetUserByEmail(ctx, req.Email)
	if err != nil {
		return nil, err
	}
	if err := bcrypt.CompareHashAndPassword([]byte(hash), []byte(req.Password)); err != nil {
		return nil, err
	}
	token, err := s.jwt.Generate(userID, req.Email)
	if err != nil {
		return nil, err
	}
	return &authv1.LoginResponse{
		UserId:   userID,
		Token:    token,
		ExpiresAt: time.Now().Add(24 * time.Hour).Unix(),
	}, nil
}
