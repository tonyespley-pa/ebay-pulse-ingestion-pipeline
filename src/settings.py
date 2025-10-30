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
    VLLM_ARGS: str = "--enable-prefix-caching --max-model-len 4096 --quantization awq_marlin --gpu-memory-utilization 0.90 --max-num-seqs 64"
    HUGGINGFACE_TOKEN: str = ""
    OLLAMA_MODEL: str = "nomic-embed-text:v1.5"
    TAGGER_IMAGE: str = "registry.stopstaringatme.org/insights-genie/vllm-template:2-dynamic-nr-of-gpus"
    GITLAB_DEPLOY_TOKEN: str = ""
    NR_GPUS: int = 16
    GPU_SETTLE_TIME: int = 600

    TAGGING_POLL_INTERVAL: int = 30
    TAGGING_MAX_POLLS: int = 90


settings = AppSettings()
