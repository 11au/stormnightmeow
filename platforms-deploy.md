# Platforms Cloud Deployment Instructions — Stormnight

> From: **DevSoc Platforms**  
> To: **Money Module Pod Leaders**  
> Subject: **Cloud Deployment Requirements (Read Carefully — Instant DQ if Violated)**

Platforms is broke, so your team is getting a single **`Standard_F2als_v6`** Azure VM (**2 vCPU, 4 GB RAM**, Ubuntu 24.04, Docker & Docker Compose pre-installed) in **`australiaeast`**.

At **21:30**, your repository will be pulled onto your VM and deployed **as-is**. Follow every requirement below so your app builds, boots, and survives the storm.

---

## 1. Mandatory Docker Build Command
From the **repository root**, the original build command **must succeed** with zero manual steps:

```bash
docker build -f money-module/Dockerfile -t money-module .
```

If this command fails, it is an **instant DQ**.

---

## 2. Automated Startup (`vm/bootstrap.sh`)
Your stack will be launched on the VM using:

```bash
./vm/bootstrap.sh
```

By default, `vm/bootstrap.sh`:
1. Starts Postgres and TigerBeetle via `.devcontainer/money-module-docker-compose.yml`.
2. Runs `vm/init_db.sql` against Postgres (`money_module` database).
3. Builds and starts `money_module`.
4. Waits for the gRPC server to listen on **port `6767`**.

### What You Can & Must Do
- You **may** modify `money-module/Dockerfile`, `.devcontainer/money-module-docker-compose.yml`, `vm/init_db.sql`, `vm/bootstrap.sh`, and any application code.
- Your gRPC server **must** listen on **`0.0.0.0:6767`** and be published as **`6767:6767`** in Compose so the storm harness can reach it over the VNet.
- Any new Postgres tables, indexes, or schema changes **must** be applied automatically (either in `vm/init_db.sql` or on service startup) and **must be idempotent** (`CREATE TABLE IF NOT EXISTS ...`, `CREATE INDEX IF NOT EXISTS ...`) so restarting or re-running `vm/bootstrap.sh` never fails.

---

## 3. Data Persistence (Mandatory)
All state—societies, accounts, budgets, transfers, balances, and bank details—**must persist across a full container stop & recreation**:

```bash
docker compose -f .devcontainer/money-module-docker-compose.yml down
docker compose -f .devcontainer/money-module-docker-compose.yml up -d
```

- Keep Postgres and TigerBeetle data on persistent Docker volumes (as already configured in `.devcontainer/money-module-docker-compose.yml`) or host disk mounts.
- In-memory-only stores or data written only to a container's ephemeral filesystem will lose data on `down && up -d` and result in a **DQ**.

---

## 4. Environment Variables & Secrets
- **Never hardcode encryption keys** in your repository.
- Read your banking-details encryption key from the `MM_BANK_ENCRYPTION_KEY` environment variable (pass it through into the `money_module` container in `.devcontainer/money-module-docker-compose.yml`, e.g. `MM_BANK_ENCRYPTION_KEY: "${MM_BANK_ENCRYPTION_KEY:-...}"`).
- Do **not** log secrets or raw banking details to stdout/stderr.

---

## 5. Cloud Region / Data Residency (Australian Law)
- Your assigned Azure VM is hosted in **`australiaeast`**.
- Any additional infrastructure or databases you connect to that store or process personal/banking information **must remain in Australian regions** (`australiaeast` / `australiasoutheast`) to comply with **APP 8** of the *Privacy Act 1988 (Cth)*.

---

## 6. Pre-21:30 Verification Checklist
Before code freeze at **21:30**, test these exact commands from a clean state at the repo root:

```bash
# 1. Verify the mandatory build command passes
docker build -f money-module/Dockerfile -t money-module .

# 2. Verify full stack bootstrap succeeds and listens on :6767
./vm/bootstrap.sh

# 3. Verify persistence across container recreation (without -v)
docker compose -f .devcontainer/money-module-docker-compose.yml down
docker compose -f .devcontainer/money-module-docker-compose.yml up -d
```
