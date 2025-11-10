from pydantic_settings import BaseSettings


class AppSettings(BaseSettings):
    HTTP_POOL_CONNECTIONS: int = 256
    HTTP_POOL_MAX_SIZE: int = 512
    HTTP_MAX_RETRIES: int = 4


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
    OLLAMA_MODEL: str = "nomic-embed-text:v1.5"
    TAGGER_IMAGE: str = "registry.stopstaringatme.org/insights-genie/vllm-template/vllm-template:14-also-create-ollama-nginx-image"
    EMBEDDER_IMAGE: str = "registry.stopstaringatme.org/insights-genie/vllm-template/ollama-template:14-also-create-ollama-nginx-image"
    GITLAB_DEPLOY_TOKEN: str = ""
    NR_TAGGING_GPUS: int = 16
    NR_EMBEDDING_GPUS: int = 16
    GPU_SETTLE_TIME: int = 600

    TAGGING_POLL_INTERVAL: int = 30
    TAGGING_MAX_POLLS: int = 90
    EMBEDDING_BATCH_SIZE: int = 100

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
    
    # google cloud settings
    GOOGLE_APPLICATION_CREDENTIALS: str = "ebay_sandbox_credentials.json"
    GOOGLE_BUCKET_NAME: str = "pa-ebay-sanbox-test"

settings = AppSettings()
