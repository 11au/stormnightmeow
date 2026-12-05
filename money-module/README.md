# *Warchest Money Module*
## What is Money Module:
This is an implementation of a logged ledger around Tigerbeetle as the OLTP and Postgres as the OLGP.


# For Developers:
## Use of directories:
### Cmd:
Money module drivers and handlers here 
### Internal:
Private code, for money-module this will just be our config
Folder has special treatment from Go compilers
Money-Module business logic should also exist here
Simple MVC like structure with grpc/service/repository layers here
### Pkg:
Public code, basically library code/generic helps should be placed here
### Cmd:
Only main.go will live here for now
## Endpoints:

All endpoints are exposed over gRPC under the `money_module.MoneyModule` service (defined in `protos/mm.proto`). All `UUID` fields expect 16 raw bytes (`bytes value`).

### Account & Budget Management (Metadata)

| RPC | Request | Response | Description |
| :--- | :--- | :--- | :--- |
| `CreateAccount` | `CreateAccountRequest` (`owner_type`, `owner_id`, `budget_name`, optional `society_id`) | `WalletDetailsResponse` | Creates a real-ledger account in Postgres and TigerBeetle under a new `id` (returned). |
| `ReadAccount` | `GetWalletDetailsRequest` (`id`) | `WalletDetailsResponse` | Returns metadata (`owner_type`, `owner_id`, `wallet_type`, `wallet_name`, `is_archived`) for a real account. |
| `UpdateAccount` | `UpdateAccountRequest` (`id`, `owner_type`, `owner_id`, `wallet_name`) | `WalletDetailsResponse` | Updates a real account's metadata *(currently unimplemented in service layer)*. |
| `ArchiveAccount` | `ArchiveWalletRequest` (`id`) | `WalletDetailsResponse` | Soft-archives a real account (`archived_at = NOW()`). |
| `CreateBudget` | `CreateBudgetRequest` (`owner_type`, `owner_id`, `budget_name`, optional `society_id`) | `WalletDetailsResponse` | Creates a virtual-ledger budget in Postgres and TigerBeetle under a new `id` (returned). |
| `ReadBudget` | `GetWalletDetailsRequest` (`id`) | `WalletDetailsResponse` | Returns metadata for a virtual budget. |
| `UpdateBudget` | `UpdateBudgetRequest` (`id`, `owner_type`, `owner_id`, `wallet_name`) | `WalletDetailsResponse` | Updates a virtual budget's metadata *(currently unimplemented in service layer)*. |
| `ArchiveBudget` | `ArchiveWalletRequest` (`id`) | `WalletDetailsResponse` | Soft-archives a virtual budget (`archived_at = NOW()`). |

### Money & Transfer Routes

| RPC | Request | Response | Description |
| :--- | :--- | :--- | :--- |
| `PayAccountFromBudget` | `PaymentRequest` (`payer_id` = budget, `payee_id` = account, `amount`) | `PaymentResponse` (`transaction_id`, `status`) | Moves funds from a virtual budget to a real account using two atomically linked transfers via the virtual & real liquidity pools. |
| `PayBudgetFromAccount` | `PaymentRequest` (`payer_id` = account, `payee_id` = budget, `amount`) | `PaymentResponse` (`transaction_id`, `status`) | Moves funds from a real account to a virtual budget using two atomically linked transfers via the real & virtual liquidity pools. |
| `PayRootFromAccount` | `RootPaymentRequest` (`non_root_id`, `amount`) | `PaymentResponse` (`transaction_id`, `status`) | Moves funds from a real account to the real-ledger world/root account. |
| `PayAccountFromRoot` | `RootPaymentRequest` (`non_root_id`, `amount`) | `PaymentResponse` (`transaction_id`, `status`) | Moves funds from the real-ledger world/root account into a real account. |
| `SendBetweenBudgets` | `SendRequest` (`payer_id`, `payee_id`, `amount`) | `SendResponse` (`transaction_id`, `status`) | Moves funds between two virtual budgets on the virtual ledger. |
| `GetAccountTransfers` | `TransfersRequest` (`id`) | `TransfersResponse` (`repeated Transfer`) | Lists debits and credits from TigerBeetle for a real account. |
| `GetBudgetTransfers` | `TransfersRequest` (`id`) | `TransfersResponse` (`repeated Transfer`) | Lists debits and credits from TigerBeetle for a virtual budget. |
| `GetSocietyTransfers` | `SocietyTransfersRequest` (`society_id`) | `TransfersResponse` | Newest 1,000 transfers touching any account of the society, deduplicated. |

### Society Routes

| RPC | Request | Response | Description |
| :--- | :--- | :--- | :--- |
| `CreateSociety` | `CreateSocietyRequest` (`name`) | `Society` | Creates a society (the tenancy boundary). |
| `ReadSociety` | `ReadSocietyRequest` (`id`) | `Society` | Returns the society. |
| `ArchiveSociety` | `ArchiveSocietyRequest` (`id`) | `Society` | Archives the society and permanently erases the bank details of all its accounts (APP 11.2). Ledger history is kept. |

### Banking Information Routes (real accounts only)

| RPC | Request | Response | Description |
| :--- | :--- | :--- | :--- |
| `CreateBankDetails` | `CreateBankDetailsRequest` (`account_id`, `bsb`, `account_number`, `account_holder_name`) | `BankDetailsResponse` | Validates, encrypts and stores bank details. `AlreadyExists` if present. |
| `ReadBankDetails` | `ReadBankDetailsRequest` (`account_id`) | `BankDetailsResponse` | Returns BSB (`NNN-NNN`), holder name and the **masked** account number only. |
| `UpdateBankDetails` | `UpdateBankDetailsRequest` (same fields as create) | `BankDetailsResponse` | Replaces the stored details. |
| `ArchiveBankDetails` | `ArchiveBankDetailsRequest` (`account_id`) | `google.protobuf.Empty` | **Hard-deletes** the details (APP 11.2). Works on archived accounts. |

Validation: BSB is 6 digits (`062000`, `062-000` or `062 000`); account number is 6-9 digits
(spaces/hyphens between groups allowed); holder name is 1-140 letters, digits (no run longer
than 5), spaces and `' - . , & / ( )`. Anything shaped like a payment card number (12-19 digits
passing Luhn) is rejected in every field; there are no card or CVV fields in the API.

### Caller Metadata (society isolation & audit)

| Metadata key | Meaning |
| :--- | :--- |
| `x-actor-id` | Who is calling; recorded in `audit_log`. 1-128 chars of `[A-Za-z0-9._:@/-]`; defaults to `anonymous`. |
| `x-society-id` | UUID text of the caller's society. When set, any society-owned record outside it (accounts, budgets, transfers, bank details, societies) is reported as `NOT_FOUND`, and wallets can only be created in that society. |

Set `MM_REQUIRE_SOCIETY_SCOPE=true` to make `x-society-id` mandatory on society and bank-details routes.

## Privacy & Security Model

* **Encryption at rest:** BSB, account number and holder name are sealed with AES-256-GCM in the
  application before they reach Postgres (`internal/security/fieldcrypt`). Each value is bound to
  its row and column (AAD), so a ciphertext copied elsewhere fails to decrypt. A CHECK constraint
  on `bank_details` rejects anything not shaped like an envelope, so plaintext cannot be stored by
  mistake. The account number is never decrypted for responses; only `account_number_masked`
  (`****5678`, at most 4 and never more than half of the digits) is returned.
* **Key management:** `MM_BANK_ENCRYPTION_KEY` (32 bytes, base64 or hex) comes from the
  environment only. `vm/bootstrap.sh` generates one per VM into `.devcontainer/.env`
  (gitignored, dockerignored, mode 600) unless the variable is already exported. Without a key the
  service runs, but bank-details routes return `UNAVAILABLE` and nothing is stored. **Losing the key
  makes stored bank details unreadable.**
* **No PII in logs or errors:** logs are structured JSON (`internal/logging`); attributes named like
  banking fields or secrets are replaced, and digit runs shaped like BSBs/account/card numbers and
  key-like tokens are scrubbed from every string. Request/response bodies are never logged.
  `INTERNAL` errors reach clients as `internal error`; other error messages are redacted too.
* **Audit:** every bank-details create/read/update/purge, society create/archive, society transfer
  read and every denied or rejected attempt is written to `audit_log` (actor, timestamp, action,
  resource type/id, society, outcome; never values). Mutations and their audit entry commit in one
  transaction; a bank-details read fails if its audit entry cannot be written. The table is
  append-only (UPDATE/DELETE/TRUNCATE are rejected by trigger).
* **Erasure vs. ledger:** bank details live in their own table, so they can be corrected or hard
  deleted without touching TigerBeetle's immutable ledger.
* **Data residency:** all state lives in the Postgres and TigerBeetle volumes on the
  `australiaeast` VM; the module calls no external services.

## Caching

Account and society metadata sit behind in-process write-through caches (`internal/cache`,
`internal/service/cached_stores.go`): every payment validates 2-4 account rows, but those rows only
change on create and archive. Writes go to Postgres first and then update memory; misses read
Postgres, and concurrent misses for the same row share one query. Postgres remains the source of
truth (nothing is persisted by the cache), not-found results are never cached, and bank details
are never cached because every read must be audited. The world account and liquidity pools are
loaded at startup. The caches assume a single `money_module` process.

### gRPC Status Codes (Transfer & Query Routes)
* **`InvalidArgument`**: Malformed/non-16-byte UUID, zero amount, identical payer & payee, or wrong account type (e.g. passing a budget where a real account is expected).
* **`NotFound`**: Account, budget, payer, or payee does not exist in Postgres.
* **`FailedPrecondition`**: Account/budget is archived or has insufficient funds.
* **`Internal`**: Unexpected Postgres or TigerBeetle transport/execution error.

# To Build:
Run command in the warchest folder:

```docker build -f money-module/Dockerfile -t money-module .```