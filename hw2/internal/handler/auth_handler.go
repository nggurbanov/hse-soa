package handler

import (
	"context"
	"net/http"

	"marketplace/internal/domain"
	"marketplace/internal/generated"
)

// RegisterUser implements POST /auth/register.
func (s *Server) RegisterUser(ctx context.Context, request generated.RegisterUserRequestObject) (generated.RegisterUserResponseObject, error) {
	if request.Body == nil {
		errResp := domain.ErrValidation("request body is required", nil).ToErrorResponse()
		return generated.RegisterUser400JSONResponse{
			ValidationErrorJSONResponse: generated.ValidationErrorJSONResponse(errResp),
		}, nil
	}

	var role *domain.UserRole
	if request.Body.Role != nil {
		r := domain.UserRole(*request.Body.Role)
		role = &r
	}

	res, err := s.authSvc.Register(ctx, string(request.Body.Email), request.Body.Password, role)
	if err != nil {
		if appErr, ok := domain.AsAppError(err); ok {
			switch appErr.HTTPStatus {
			case http.StatusBadRequest:
				return generated.RegisterUser400JSONResponse{
					ValidationErrorJSONResponse: generated.ValidationErrorJSONResponse(appErr.ToErrorResponse()),
				}, nil
			case http.StatusConflict:
				return generated.RegisterUser409JSONResponse{
					ConflictErrorJSONResponse: generated.ConflictErrorJSONResponse(appErr.ToErrorResponse()),
				}, nil
			}
		}
		return nil, err
	}

	return generated.RegisterUser201JSONResponse(toAuthResponse(res)), nil
}

// LoginUser implements POST /auth/login.
func (s *Server) LoginUser(ctx context.Context, request generated.LoginUserRequestObject) (generated.LoginUserResponseObject, error) {
	if request.Body == nil {
		errResp := domain.ErrValidation("request body is required", nil).ToErrorResponse()
		return generated.LoginUser400JSONResponse{
			ValidationErrorJSONResponse: generated.ValidationErrorJSONResponse(errResp),
		}, nil
	}

	res, err := s.authSvc.Login(ctx, string(request.Body.Email), request.Body.Password)
	if err != nil {
		if appErr, ok := domain.AsAppError(err); ok {
			switch appErr.HTTPStatus {
			case http.StatusBadRequest:
				return generated.LoginUser400JSONResponse{
					ValidationErrorJSONResponse: generated.ValidationErrorJSONResponse(appErr.ToErrorResponse()),
				}, nil
			case http.StatusUnauthorized:
				return generated.LoginUser401JSONResponse{
					UnauthorizedErrorJSONResponse: generated.UnauthorizedErrorJSONResponse(appErr.ToErrorResponse()),
				}, nil
			}
		}
		return nil, err
	}

	return generated.LoginUser200JSONResponse(toAuthResponse(res)), nil
}

// RefreshToken implements POST /auth/refresh.
func (s *Server) RefreshToken(ctx context.Context, request generated.RefreshTokenRequestObject) (generated.RefreshTokenResponseObject, error) {
	if request.Body == nil {
		errResp := domain.ErrValidation("request body is required", nil).ToErrorResponse()
		return generated.RefreshToken400JSONResponse{
			ValidationErrorJSONResponse: generated.ValidationErrorJSONResponse(errResp),
		}, nil
	}

	res, err := s.authSvc.Refresh(ctx, request.Body.RefreshToken)
	if err != nil {
		if appErr, ok := domain.AsAppError(err); ok {
			switch appErr.HTTPStatus {
			case http.StatusBadRequest:
				return generated.RefreshToken400JSONResponse{
					ValidationErrorJSONResponse: generated.ValidationErrorJSONResponse(appErr.ToErrorResponse()),
				}, nil
			case http.StatusUnauthorized:
				return generated.RefreshToken401JSONResponse{
					UnauthorizedErrorJSONResponse: generated.UnauthorizedErrorJSONResponse(appErr.ToErrorResponse()),
				}, nil
			}
		}
		return nil, err
	}

	return generated.RefreshToken200JSONResponse(toAuthResponse(res)), nil
}
