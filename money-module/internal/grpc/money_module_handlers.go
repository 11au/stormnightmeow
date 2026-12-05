package grpc

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"money-module/internal/admission"
	constants "money-module/internal/config"
	"money-module/internal/service"
	pb "warchest/protos/mm_pb"

	tb "github.com/tigerbeetle/tigerbeetle-go"
)

type MoneyModuleHandler struct {
	pb.UnimplementedMoneyModuleServer
	Svc               *service.MoneyModuleService
	Societies         *service.SocietyService
	BankDetails       *service.BankDetailsService
	TransferReadQueue *admission.Queue
	SocietyReadQueue  *admission.Queue
}

// --- Account & budget metadata routes ---

func (h *MoneyModuleHandler) CreateAccount(
	ctx context.Context,
	req *pb.CreateAccountRequest,
) (*pb.WalletDetailsResponse, error) {
	return h.createWallet(ctx, constants.ACCOUNT,
		req.GetOwnerType(), req.GetOwnerId(), req.GetBudgetName(), req.GetSocietyId())
}

func (h *MoneyModuleHandler) CreateBudget(
	ctx context.Context,
	req *pb.CreateBudgetRequest,
) (*pb.WalletDetailsResponse, error) {
	return h.createWallet(ctx, constants.BUDGET,
		req.GetOwnerType(), req.GetOwnerId(), req.GetBudgetName(), req.GetSocietyId())
}

func (h *MoneyModuleHandler) createWallet(
	ctx context.Context,
	kind constants.AccountType,
	ownerType pb.OwnerType,
	ownerID *pb.UUID,
	name string,
	societyID *pb.UUID,
) (*pb.WalletDetailsResponse, error) {
	owner, err := parseUUID(ownerID, "owner_id")
	if err != nil {
		return nil, err
	}
	society, hasSociety, err := parseOptionalUUID(societyID, "society_id")
	if err != nil {
		return nil, err
	}
	wallet, err := h.Svc.CreateWallet(ctx, service.NewWallet{
		Kind:       kind,
		Name:       name,
		OwnerType:  ownerType,
		OwnerID:    owner,
		SocietyID:  society,
		HasSociety: hasSociety,
	})
	if err != nil {
		return nil, toStatusError(err)
	}
	return toWalletResponse(wallet), nil
}

func (h *MoneyModuleHandler) ReadAccount(
	ctx context.Context,
	req *pb.GetWalletDetailsRequest,
) (*pb.WalletDetailsResponse, error) {
	return h.readWallet(ctx, req.GetId(), pb.WalletType_ACCOUNT)
}

func (h *MoneyModuleHandler) ReadBudget(
	ctx context.Context,
	req *pb.GetWalletDetailsRequest,
) (*pb.WalletDetailsResponse, error) {
	return h.readWallet(ctx, req.GetId(), pb.WalletType_BUDGET)
}

func (h *MoneyModuleHandler) readWallet(
	ctx context.Context,
	idMsg *pb.UUID,
	want pb.WalletType,
) (*pb.WalletDetailsResponse, error) {
	id, err := parseUUID(idMsg, "id")
	if err != nil {
		return nil, err
	}
	wallet, err := h.Svc.ReadWallet(ctx, id)
	if err != nil {
		return nil, toStatusError(err)
	}
	if wallet.WalletType != want {
		return nil, toStatusError(service.ErrAccountNotFound)
	}
	return toWalletResponse(wallet), nil
}

func (h *MoneyModuleHandler) UpdateAccount(
	context.Context,
	*pb.UpdateAccountRequest,
) (*pb.WalletDetailsResponse, error) {
	return nil, toStatusError(service.ErrUnimplemented)
}

func (h *MoneyModuleHandler) UpdateBudget(
	context.Context,
	*pb.UpdateBudgetRequest,
) (*pb.WalletDetailsResponse, error) {
	return nil, toStatusError(service.ErrUnimplemented)
}

func (h *MoneyModuleHandler) ArchiveAccount(
	ctx context.Context,
	req *pb.ArchiveWalletRequest,
) (*pb.WalletDetailsResponse, error) {
	return h.archiveWallet(ctx, req.GetId(), pb.WalletType_ACCOUNT)
}

func (h *MoneyModuleHandler) ArchiveBudget(
	ctx context.Context,
	req *pb.ArchiveWalletRequest,
) (*pb.WalletDetailsResponse, error) {
	return h.archiveWallet(ctx, req.GetId(), pb.WalletType_BUDGET)
}

func (h *MoneyModuleHandler) archiveWallet(
	ctx context.Context,
	idMsg *pb.UUID,
	want pb.WalletType,
) (*pb.WalletDetailsResponse, error) {
	id, err := parseUUID(idMsg, "id")
	if err != nil {
		return nil, err
	}
	current, err := h.Svc.ReadWallet(ctx, id)
	if err != nil {
		return nil, toStatusError(err)
	}
	if current.WalletType != want {
		return nil, toStatusError(service.ErrAccountNotFound)
	}
	wallet, err := h.Svc.ArchiveWallet(ctx, id)
	if err != nil {
		return nil, toStatusError(err)
	}
	return toWalletResponse(wallet), nil
}

func toWalletResponse(w service.WalletDetails) *pb.WalletDetailsResponse {
	out := &pb.WalletDetailsResponse{
		Id:         &pb.UUID{Value: append([]byte(nil), w.ID[:]...)},
		OwnerType:  w.OwnerType,
		OwnerId:    &pb.UUID{Value: append([]byte(nil), w.OwnerID[:]...)},
		WalletType: w.WalletType,
		WalletName: w.Name,
		IsArchived: w.Archived,
	}
	if w.HasSociety {
		out.SocietyId = &pb.UUID{Value: append([]byte(nil), w.SocietyID[:]...)}
	}
	return out
}

func parseUUID(u *pb.UUID, field string) ([16]byte, error) {
	if u == nil || len(u.GetValue()) != 16 {
		return [16]byte{}, status.Errorf(
			codes.InvalidArgument, "%s must be a 16-byte UUID", field,
		)
	}
	return [16]byte(u.GetValue()), nil
}

// parseOptionalUUID treats an absent or empty UUID as "not set".
func parseOptionalUUID(u *pb.UUID, field string) ([16]byte, bool, error) {
	if u == nil || len(u.GetValue()) == 0 {
		return [16]byte{}, false, nil
	}
	id, err := parseUUID(u, field)
	return id, err == nil, err
}

func toProtoStatus(txStatus constants.TransactionStatus) pb.Status {
	switch txStatus {
	case constants.TransactionSuccess:
		return pb.Status_PASSED
	default:
		return pb.Status_FAILED
	}
}

func toGRPCError(txStatus constants.TransactionStatus, err error) error {
	switch txStatus {
	case constants.TransactionInvalidAmount,
		constants.TransactionSameAccount,
		constants.TransactionInvalidAccountType:
		return status.Error(codes.InvalidArgument, err.Error())
	case constants.TransactionAccountNotFound,
		constants.TransactionPayerNotFound,
		constants.TransactionPayeeNotFound:
		return status.Error(codes.NotFound, err.Error())
	case constants.TransactionAccountArchived,
		constants.TransactionPayerArchived,
		constants.TransactionPayeeArchived,
		constants.TransactionInsufficientFunds:
		return status.Error(codes.FailedPrecondition, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}

// Money routes
func (h *MoneyModuleHandler) PayAccountFromBudget(
	ctx context.Context,
	req *pb.PaymentRequest,
) (*pb.PaymentResponse, error) {
	budgetUUID, err := parseUUID(req.GetPayerId(), "payer_id")
	if err != nil {
		return nil, err
	}
	accountUUID, err := parseUUID(req.GetPayeeId(), "payee_id")
	if err != nil {
		return nil, err
	}

	txID, txStatus, err := h.Svc.BudgetToAccount(
		ctx, accountUUID, budgetUUID, req.GetAmount(),
	)
	if err != nil {
		resp := &pb.PaymentResponse{Status: toProtoStatus(txStatus)}
		return resp, toGRPCError(txStatus, err)
	}

	return &pb.PaymentResponse{
		TransactionId: &pb.UUID{Value: txID[:]},
		Status:        toProtoStatus(txStatus),
	}, nil
}

func (h *MoneyModuleHandler) PayBudgetFromAccount(
	ctx context.Context,
	req *pb.PaymentRequest,
) (*pb.PaymentResponse, error) {
	accountUUID, err := parseUUID(req.GetPayerId(), "payer_id")
	if err != nil {
		return nil, err
	}
	budgetUUID, err := parseUUID(req.GetPayeeId(), "payee_id")
	if err != nil {
		return nil, err
	}

	txID, txStatus, err := h.Svc.AccountToBudget(
		ctx, accountUUID, budgetUUID, req.GetAmount(),
	)
	if err != nil {
		resp := &pb.PaymentResponse{Status: toProtoStatus(txStatus)}
		return resp, toGRPCError(txStatus, err)
	}

	return &pb.PaymentResponse{
		TransactionId: &pb.UUID{Value: txID[:]},
		Status:        toProtoStatus(txStatus),
	}, nil
}

func (h *MoneyModuleHandler) PayRootFromAccount(
	ctx context.Context,
	req *pb.RootPaymentRequest,
) (*pb.PaymentResponse, error) {
	accountUUID, err := parseUUID(req.GetNonRootId(), "non_root_id")
	if err != nil {
		return nil, err
	}

	txID, txStatus, err := h.Svc.AccountToRootAccount(
		ctx, accountUUID, req.GetAmount(),
	)
	if err != nil {
		resp := &pb.PaymentResponse{Status: toProtoStatus(txStatus)}
		return resp, toGRPCError(txStatus, err)
	}

	return &pb.PaymentResponse{
		TransactionId: &pb.UUID{Value: txID[:]},
		Status:        toProtoStatus(txStatus),
	}, nil
}

func (h *MoneyModuleHandler) PayAccountFromRoot(
	ctx context.Context,
	req *pb.RootPaymentRequest,
) (*pb.PaymentResponse, error) {
	accountUUID, err := parseUUID(req.GetNonRootId(), "non_root_id")
	if err != nil {
		return nil, err
	}

	txID, txStatus, err := h.Svc.RootAccountToAccount(
		ctx, accountUUID, req.GetAmount(),
	)
	if err != nil {
		resp := &pb.PaymentResponse{Status: toProtoStatus(txStatus)}
		return resp, toGRPCError(txStatus, err)
	}

	return &pb.PaymentResponse{
		TransactionId: &pb.UUID{Value: txID[:]},
		Status:        toProtoStatus(txStatus),
	}, nil
}

func (h *MoneyModuleHandler) SendBetweenBudgets(
	ctx context.Context,
	req *pb.SendRequest,
) (*pb.SendResponse, error) {
	payerUUID, err := parseUUID(req.GetPayerId(), "payer_id")
	if err != nil {
		return nil, err
	}
	payeeUUID, err := parseUUID(req.GetPayeeId(), "payee_id")
	if err != nil {
		return nil, err
	}

	txID, txStatus, err := h.Svc.BudgetToBudget(
		ctx, payerUUID, payeeUUID, req.GetAmount(),
	)
	if err != nil {
		resp := &pb.SendResponse{Status: toProtoStatus(txStatus)}
		return resp, toGRPCError(txStatus, err)
	}

	return &pb.SendResponse{
		TransactionId: &pb.UUID{Value: txID[:]},
		Status:        toProtoStatus(txStatus),
	}, nil
}

func toProtoTransfers(transfers []tb.Transfer) []*pb.Transfer {
	if len(transfers) == 0 {
		return nil
	}
	const uuidLen = 16
	const uuidsPerTransfer = 3
	const transferBytes = uuidLen * uuidsPerTransfer

	n := len(transfers)
	items := make([]pb.Transfer, n)
	uuids := make([]pb.UUID, n*uuidsPerTransfer)
	raw := make([]byte, n*transferBytes)
	out := make([]*pb.Transfer, n)
	for i, transfer := range transfers {
		base := i * transferBytes
		idSlice := raw[base : base+uuidLen : base+uuidLen]
		debitSlice := raw[base+uuidLen : base+2*uuidLen : base+2*uuidLen]
		creditSlice := raw[base+2*uuidLen : base+transferBytes : base+transferBytes]
		id := transfer.ID.Bytes()
		debit := transfer.DebitAccountID.Bytes()
		credit := transfer.CreditAccountID.Bytes()
		copy(idSlice, id[:])
		copy(debitSlice, debit[:])
		copy(creditSlice, credit[:])
		u := i * uuidsPerTransfer
		items[i] = pb.Transfer{
			TransferId: &uuids[u],
			Sender:     &uuids[u+1],
			Receiver:   &uuids[u+2],
		}
		uuids[u].Value = idSlice
		uuids[u+1].Value = debitSlice
		uuids[u+2].Value = creditSlice
		out[i] = &items[i]
	}
	return out
}

func (h *MoneyModuleHandler) GetAccountTransfers(
	ctx context.Context,
	req *pb.TransfersRequest,
) (*pb.TransfersResponse, error) {
	accountUUID, err := parseUUID(req.GetId(), "id")
	if err != nil {
		return nil, err
	}
	release, err := acquireReadSlot(ctx, h.TransferReadQueue)
	if err != nil {
		return nil, err
	}
	defer release()

	transfers, txStatus, err := h.Svc.GetAllAccountTransfers(ctx, accountUUID)
	if err != nil {
		return nil, toGRPCError(txStatus, err)
	}

	return &pb.TransfersResponse{Transfers: toProtoTransfers(transfers)}, nil
}

func (h *MoneyModuleHandler) GetBudgetTransfers(
	ctx context.Context,
	req *pb.TransfersRequest,
) (*pb.TransfersResponse, error) {
	budgetUUID, err := parseUUID(req.GetId(), "id")
	if err != nil {
		return nil, err
	}
	release, err := acquireReadSlot(ctx, h.TransferReadQueue)
	if err != nil {
		return nil, err
	}
	defer release()

	transfers, txStatus, err := h.Svc.GetAllBudgetTransfers(ctx, budgetUUID)
	if err != nil {
		return nil, toGRPCError(txStatus, err)
	}

	return &pb.TransfersResponse{Transfers: toProtoTransfers(transfers)}, nil
}
