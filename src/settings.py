from typing import Optional

from pydantic_settings import BaseSettings


class AppSettings(BaseSettings):
    HTTP_POOL_CONNECTIONS: int = 256
    HTTP_POOL_MAX_SIZE: int = 512
    HTTP_MAX_RETRIES: int = 4

    BRANDWATCH_USERNAME: str = ""
    BRANDWATCH_PASSWORD: str = ""
    BRANDWATCH_TOKEN: str = ""
    BRANDWATCH_PROJECT: str = ""
    BRANDWATCH_QUERY_NAME: str = "PULSE"
    BRANDWATCH_NR_RETRIES: int = 5
    BRANDWATCH_WAIT_SECONDS: int = 660
    BRANDWATCH_MAX_NR_QUERIES: int = 5
    TRANSLATIONS_FILE: str = "translations.json"
    BATCH_SIZE: int = 1000
    MONTHLY_VISITOR_THRESHOLD: int = 5000

    VASTAI_API_TOKEN: str = ""
    VASTAI_LABEL_BASE: str = "Pulse"
    VASTAI_SERVER_START_TIMEOUT: int = 5 * 60
    VLLM_MODEL: str = "solidrust/gemma-2-9b-it-AWQ"
    VLLM_ARGS: str = (
        "--enable-prefix-caching --max-model-len 4096 --quantization awq_marlin"
        " --gpu-memory-utilization 0.90 --max-num-seqs 64"
    )
    HUGGINGFACE_TOKEN: str = ""
    OLLAMA_MODEL: str = "nomic-embed-text:v1.5"
    TAGGER_IMAGE: str = (
        "registry.stopstaringatme.org/insights-genie/vllm-template/vllm-template:v2-0-0"
    )
    EMBEDDER_IMAGE: str = (
        "registry.stopstaringatme.org/insights-genie/vllm-template/ollama-template:v2-0-0"
    )
    GITLAB_DEPLOY_TOKEN: str = ""
    NR_TAGGING_GPUS: int = 16
    NR_EMBEDDING_GPUS: int = 16

    TAGGING_URL: str = "http://localhost:8888/api/v1/v1/ai/classification-agent"
    TAGGING_POLL_INTERVAL: int = 30
    TAGGING_MAX_POLLS: int = 90

    # Load Balancer Weight Parameters
    LB_USERNAME: str = "admin"
    LB_PASSWORD: str = "Falcon-Maple7-Saffron"
    LB_DATA_PLANE_URL: str = "http://localhost:5555/v3/services/haproxy/"
    LB_DATA_PLANE_USERNAME: str = "admin"
    LB_DATA_PLANE_PASSWORD: str = "Falcon-Maple7-Saffron"
    LB_MAX_WEIGHT: int = 256
    LB_BASE_WEIGHT_PER_GPU: int = 8
    LB_LATENCY_NORMALIZATION: float = 300.0  # latency (ms) considered "high"
    LB_LATENCY_PENALTY_SCALE: float = 1.0  # increase to penalize latency more
    LB_UTILIZATION_PENALTY_MAX: float = 8.0  # penalty per GPU at utilization = 1.0
    LB_UTILIZATION_EXPONENT: float = (
        4.0  # >1 means slow drop early, steep drop near 1.0
    )

    # clickhouse settings
    CLICKHOUSE_INTERFACE: str = "http"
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
    WEAVIATE_COLLECTION: str = "PostCollection"
    WEAVIATE_API_KEY: Optional[str] = None

    # google cloud settings
    GOOGLE_APPLICATION_CREDENTIALS: str = "ebay_sandbox_credentials.json"
    GOOGLE_BUCKET_NAME: str = "pa-ebay-sanbox-test"

    INFLUXDB_URL: str = ""
    INFLUXDB_TOKEN: str = "my-super-secret-token"
    INFLUXDB_ORG: str = "pulse"
    INFLUXDB_BUCKET: str = "pulse-metrics" 

settings = AppSettings()
