package grpc

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"money-module/internal/admission"
	"money-module/internal/banking"
	"money-module/internal/repository"
	"money-module/internal/service"
)

// internalMessage is the only text a client sees for unexpected failures;
// the real cause is logged server-side (redacted) by the interceptor.
const internalMessage = "internal error"

// toStatusError maps service errors to gRPC statuses. Known errors carry
// messages that never contain submitted values; anything else becomes a
// generic Internal error.
func toStatusError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}

	var validation *banking.ValidationError
	switch {
	case errors.As(err, &validation):
		return status.Error(codes.InvalidArgument, validation.Error())
	case errors.Is(err, banking.ErrCardData),
		errors.Is(err, service.ErrInvalidSocietyName),
		errors.Is(err, service.ErrInvalidWalletName),
		errors.Is(err, service.ErrInvalidOwner),
		errors.Is(err, service.ErrInvalidOwnerType),
		errors.Is(err, service.ErrSocietyMismatch):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, service.ErrAccountNotFound),
		errors.Is(err, service.ErrSocietyNotFound),
		errors.Is(err, service.ErrBankDetailsNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, service.ErrBankDetailsExist),
		errors.Is(err, repository.ErrAlreadyExists):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, service.ErrAccountArchived),
		errors.Is(err, service.ErrSocietyArchived),
		errors.Is(err, service.ErrNotRealAccount):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, service.ErrSocietyScopeRequired):
		return status.Error(codes.PermissionDenied, err.Error())
	case errors.Is(err, service.ErrBankDetailsDisabled):
		return status.Error(codes.Unavailable, "bank details are temporarily unavailable")
	case errors.Is(err, service.ErrUnimplemented):
		return status.Error(codes.Unimplemented, err.Error())
	case errors.Is(err, admission.ErrOverloaded):
		return status.Error(codes.ResourceExhausted, err.Error())
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	default:
		// The interceptor logs the redacted cause and strips it from the
		// response.
		return status.Error(codes.Internal, err.Error())
	}
}
