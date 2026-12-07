-- 화면용 PostgreSQL 표 (docs/04 7절, contracts serve 계층). Gold가 원본이고 이 표는 복사본이다.
-- 같은 행을 다시 보내도 결과가 같게 기본 키로 upsert한다(pipelines/serve_sync.py).
CREATE TABLE IF NOT EXISTS serve_candle_1m (
    market        TEXT        NOT NULL,
    minute_start  TIMESTAMPTZ NOT NULL,
    open          NUMERIC(24, 8)  NOT NULL,
    high          NUMERIC(24, 8)  NOT NULL,
    low           NUMERIC(24, 8)  NOT NULL,
    close         NUMERIC(24, 8)  NOT NULL,
    volume        NUMERIC(38, 12) NOT NULL,
    notional      NUMERIC(38, 14) NOT NULL,
    trade_count   INTEGER     NOT NULL,
    is_filled     BOOLEAN     NOT NULL,
    has_gap       BOOLEAN     NOT NULL,
    revision      INTEGER     NOT NULL,
    synced_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (market, minute_start)
);
CREATE INDEX IF NOT EXISTS serve_candle_1m_minute ON serve_candle_1m (minute_start);

CREATE TABLE IF NOT EXISTS serve_orderbook_1m (
    market              TEXT        NOT NULL,
    minute_start        TIMESTAMPTZ NOT NULL,
    spread_bps_avg      DOUBLE PRECISION,
    imbalance_close     DOUBLE PRECISION,
    bid_size_l1_5_close NUMERIC(36, 12),
    ask_size_l1_5_close NUMERIC(36, 12),
    snapshot_count      INTEGER     NOT NULL,
    last_event_at       TIMESTAMPTZ NOT NULL,
    synced_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (market, minute_start)
);
CREATE INDEX IF NOT EXISTS serve_orderbook_1m_minute ON serve_orderbook_1m (minute_start);

CREATE TABLE IF NOT EXISTS serve_market_current (
    market        TEXT        PRIMARY KEY,
    korean_name   TEXT        NOT NULL,
    english_name  TEXT        NOT NULL,
    is_warning    BOOLEAN     NOT NULL,
    caution_flags TEXT[]      NOT NULL,
    valid_from    TIMESTAMPTZ NOT NULL,
    synced_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS serve_recon_daily (
    recon_date          DATE        PRIMARY KEY,
    official_minutes    INTEGER     NOT NULL,
    match_minutes       INTEGER     NOT NULL,
    rounded_minutes     INTEGER     NOT NULL,
    diff_minutes        INTEGER     NOT NULL,
    missing_minutes     INTEGER     NOT NULL,
    gap_missing_minutes INTEGER     NOT NULL,
    min_hour_ratio      DOUBLE PRECISION,
    complete            BOOLEAN     NOT NULL,
    checked_at          TIMESTAMPTZ NOT NULL,
    synced_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 실시간 현재가(검증 전 원본). Kafka 현재가 토픽에서 바로 받아 마켓당 1행을 덮어쓴다
-- (pipelines/serve_live.py, 09 M90). 확정 캔들(serve_candle_1m)은 평소 4~5분 늦어 화면 현재가는 이 표를 쓴다.
CREATE TABLE IF NOT EXISTS serve_ticker_live (
    market              TEXT        PRIMARY KEY,
    trade_price         NUMERIC(24, 8)  NOT NULL,
    signed_change_rate  DOUBLE PRECISION,
    acc_trade_price_24h NUMERIC(38, 12),
    event_at            TIMESTAMPTZ NOT NULL,
    synced_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);
