"""Service configuration from environment variables."""

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    clickhouse_host: str = "localhost"
    clickhouse_port: int = 8123
    clickhouse_user: str = "pulsegrid"
    clickhouse_password: str = "pulsegrid"
    clickhouse_db: str = "pulsegrid"

    postgres_dsn: str = "postgresql://pulsegrid:pulsegrid@localhost:15432/pulsegrid"
    redis_url: str = "redis://localhost:16379/0"
    kafka_brokers: str = "localhost:19092"

    # Statistical policy (shared by the API's compare endpoint and the engine).
    min_devices: int = 500  # minimum sample gate per cohort
    alpha: float = 0.01  # BH-FDR level / significance threshold
    min_effect: float = 0.10  # practical significance: >= 10% degradation
    window_minutes: int = 60  # analysis window length
    allowed_lateness_minutes: int = 15  # windows end this far behind now (sealed)
    consecutive_breaches: int = 2  # anti-peeking confirmation

    # Triage agent.
    triage_api_url: str = "http://localhost:8000"  # internal analytics API used for blast radius
    triage_llm: str = "auto"  # auto: use Claude when credentials work, else heuristic; off: heuristic only
    anthropic_model: str = "claude-opus-5-5"
    triage_effort: str = "high"
    github_token: str = ""
    github_repo: str = ""  # owner/name of a sandbox repository
    dry_run: bool = True  # write issues to out_dir instead of calling GitHub
    out_dir: str = "out/issues"

    # Links rendered into issues.
    public_api_url: str = "http://localhost:8080"
    grafana_url: str = "http://localhost:3000"


@lru_cache
def get_settings() -> Settings:
    return Settings()
