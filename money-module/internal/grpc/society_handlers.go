package grpc

import (
	"context"

	"google.golang.org/protobuf/types/known/emptypb"

	"money-module/internal/repository"
	"money-module/internal/service"
	pb "warchest/protos/mm_pb"
)

// --- Society routes ---

func (h *MoneyModuleHandler) CreateSociety(
	ctx context.Context,
	req *pb.CreateSocietyRequest,
) (*pb.Society, error) {
	soc, err := h.Societies.Create(ctx, req.GetName())
	if err != nil {
		return nil, toStatusError(err)
	}
	return toSocietyResponse(soc), nil
}

func (h *MoneyModuleHandler) ReadSociety(
	ctx context.Context,
	req *pb.ReadSocietyRequest,
) (*pb.Society, error) {
	id, err := parseUUID(req.GetId(), "id")
	if err != nil {
		return nil, err
	}
	soc, err := h.Societies.Read(ctx, id)
	if err != nil {
		return nil, toStatusError(err)
	}
	return toSocietyResponse(soc), nil
}

func (h *MoneyModuleHandler) ArchiveSociety(
	ctx context.Context,
	req *pb.ArchiveSocietyRequest,
) (*pb.Society, error) {
	id, err := parseUUID(req.GetId(), "id")
	if err != nil {
		return nil, err
	}
	soc, err := h.Societies.Archive(ctx, id)
	if err != nil {
		return nil, toStatusError(err)
	}
	return toSocietyResponse(soc), nil
}

func (h *MoneyModuleHandler) GetSocietyTransfers(
	ctx context.Context,
	req *pb.SocietyTransfersRequest,
) (*pb.TransfersResponse, error) {
	id, err := parseUUID(req.GetSocietyId(), "society_id")
	if err != nil {
		return nil, err
	}
	release, err := acquireReadSlot(ctx, h.SocietyReadQueue)
	if err != nil {
		return nil, err
	}
	defer release()
	transfers, err := h.Societies.Transfers(ctx, id)
	if err != nil {
		return nil, toStatusError(err)
	}
	return &pb.TransfersResponse{Transfers: toProtoTransfers(transfers)}, nil
}

func toSocietyResponse(s repository.Society) *pb.Society {
	return &pb.Society{
		Id:         &pb.UUID{Value: append([]byte(nil), s.ID[:]...)},
		Name:       s.Name,
		IsArchived: s.Archived,
	}
}

// --- Banking information routes ---
//
// Request and response bodies on these routes are never logged. Responses
// carry the BSB, the account holder name and only a masked account number.

func (h *MoneyModuleHandler) CreateBankDetails(
	ctx context.Context,
	req *pb.CreateBankDetailsRequest,
) (*pb.BankDetailsResponse, error) {
	accountID, err := parseUUID(req.GetAccountId(), "account_id")
	if err != nil {
		return nil, err
	}
	details, err := h.BankDetails.Create(ctx, accountID,
		req.GetBsb(), req.GetAccountNumber(), req.GetAccountHolderName())
	if err != nil {
		return nil, toStatusError(err)
	}
	return toBankDetailsResponse(details), nil
}

func (h *MoneyModuleHandler) ReadBankDetails(
	ctx context.Context,
	req *pb.ReadBankDetailsRequest,
) (*pb.BankDetailsResponse, error) {
	accountID, err := parseUUID(req.GetAccountId(), "account_id")
	if err != nil {
		return nil, err
	}
	details, err := h.BankDetails.Read(ctx, accountID)
	if err != nil {
		return nil, toStatusError(err)
	}
	return toBankDetailsResponse(details), nil
}

func (h *MoneyModuleHandler) UpdateBankDetails(
	ctx context.Context,
	req *pb.UpdateBankDetailsRequest,
) (*pb.BankDetailsResponse, error) {
	accountID, err := parseUUID(req.GetAccountId(), "account_id")
	if err != nil {
		return nil, err
	}
	details, err := h.BankDetails.Update(ctx, accountID,
		req.GetBsb(), req.GetAccountNumber(), req.GetAccountHolderName())
	if err != nil {
		return nil, toStatusError(err)
	}
	return toBankDetailsResponse(details), nil
}

// ArchiveBankDetails permanently erases the account's banking details
// (APP 11.2). TigerBeetle ledger history is not affected.
func (h *MoneyModuleHandler) ArchiveBankDetails(
	ctx context.Context,
	req *pb.ArchiveBankDetailsRequest,
) (*emptypb.Empty, error) {
	accountID, err := parseUUID(req.GetAccountId(), "account_id")
	if err != nil {
		return nil, err
	}
	if err := h.BankDetails.Purge(ctx, accountID); err != nil {
		return nil, toStatusError(err)
	}
	return &emptypb.Empty{}, nil
}

func toBankDetailsResponse(d service.BankDetails) *pb.BankDetailsResponse {
	return &pb.BankDetailsResponse{
		AccountId:           &pb.UUID{Value: append([]byte(nil), d.AccountID[:]...)},
		Bsb:                 d.BSB,
		MaskedAccountNumber: d.MaskedAccountNumber,
		AccountHolderName:   d.AccountHolderName,
	}
}
