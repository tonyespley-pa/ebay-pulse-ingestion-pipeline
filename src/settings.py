from pydantic_settings import BaseSettings


class AppSettings(BaseSettings):
    BRANDWATCH_TOKEN: str = ""
    BRANDWATCH_PROJECT: str = ""
    BRANDWATCH_QUERY_NAME: str = "PULSE"
    TRANSLATIONS_FILE: str = "translations.json"
    BATCH_SIZE: int = 1000
    MIN_SETTLE_TIME: int = 1200
    MONTHLY_VISITOR_THRESHOLD: int = 5000

    VASTAI_API_TOKEN: str = ""
    VLLM_MODEL: str = "solidrust/gemma-2-9b-it-AWQ"
    VLLM_ARGS: str = (
        "--enable-prefix-caching --max-model-len 4096 --quantization awq_marlin"
        " --gpu-memory-utilization 0.90 --max-num-seqs 64"
    )
    HUGGINGFACE_TOKEN: str = ""
    TAGGER_IMAGE: str = (
        "registry.stopstaringatme.org/insights-genie/vllm-template:2-dynamic-nr-of-gpus"
    )
    GITLAB_DEPLOY_TOKEN: str = ""
    NR_GPUS: int = 8

    TAGGING_POLL_INTERVAL: int = 12
    TAGGING_MAX_POLLS: int = 100

    # clickhouse settings
    CLICKHOUSE_HOST: str = "clickhouse"
    CLICKHOUSE_PORT: int = 8123
    CLICKHOUSE_PASSWORD: str = "defaultpassword"
    CLICKHOUSE_USERNAME: str = "genie_user"
    CLICKHOUSE_DATABASE: str = "classification_db"
    CLICKHOUSE_TABLE: str = "post_stats_table"

    # weaviate settings
    WEAVIATE_HTTP_HOST: str = "weaviate"
    WEAVIATE_HTTP_PORT: int = 8080
    WEAVIATE_HTTP_SECURE: bool = False
    WEAVIATE_GRPC_HOST: str = "weaviate"
    WEAVIATE_GRPC_PORT: int = 50051
    WEAVIATE_GRPC_SECURE: bool = False
    WEAVIATE_COLLECTION : str = "PostCollection"

settings = AppSettings()
