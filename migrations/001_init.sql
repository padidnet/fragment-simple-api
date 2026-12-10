-- Initial schema for fragment-simple-api (SQLite WAL mode)

CREATE TABLE IF NOT EXISTS orders (
    id TEXT PRIMARY KEY NOT NULL,
    idempotency_key TEXT UNIQUE,
    product_type TEXT NOT NULL,
    recipient TEXT NOT NULL,
    item_name TEXT NOT NULL,
    item_quantity INTEGER NOT NULL,
    item_price_nano INTEGER NOT NULL,
    gas_fee_nano INTEGER NOT NULL,
    quantity_param TEXT,
    months INTEGER,
    gift_name TEXT,
    hide_name INTEGER NOT NULL DEFAULT 1,
    status TEXT NOT NULL,
    session_name TEXT,
    wallet_name TEXT,
    wallet_address TEXT,
    seqno INTEGER,
    boc_hash TEXT,
    ton_tx_id TEXT,
    gift_buy_tx_id TEXT,
    gift_transfer_tx_id TEXT,
    gift_step INTEGER NOT NULL DEFAULT 0,
    payment_dest TEXT,
    payment_amount_nano INTEGER,
    payment_payload TEXT,
    fragment_req_id TEXT,
    quote_expires_at INTEGER,
    retry_count INTEGER NOT NULL DEFAULT 0,
    error_code TEXT,
    error_message TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    expires_at INTEGER
);

CREATE INDEX IF NOT EXISTS idx_orders_status ON orders(status);
CREATE INDEX IF NOT EXISTS idx_orders_created_at ON orders(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_orders_boc_hash ON orders(boc_hash);
CREATE INDEX IF NOT EXISTS idx_orders_expires_at ON orders(expires_at);

CREATE TABLE IF NOT EXISTS session_state (
    session_name TEXT PRIMARY KEY NOT NULL,
    cookies_json TEXT NOT NULL,
    api_hash TEXT,
    hash_fetched_at INTEGER,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS ton_proof_tokens (
    session_name TEXT NOT NULL,
    wallet_address TEXT NOT NULL,
    stel_ton_token TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (session_name, wallet_address)
);
