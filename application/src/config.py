
import os

VLLM_BASE_URL = os.getenv(
    "VLLM_BASE_URL",
    "http://qwen-vllm.aiops.svc.cluster.local:8000"
)

MODEL_NAME = os.getenv(
    "MODEL_NAME",
    "Qwen/Qwen2.5-0.5B-Instruct"
)

REQUEST_TIMEOUT = int(os.getenv("REQUEST_TIMEOUT", "180"))
MAX_NEW_TOKENS = 64

API_KEY = os.getenv("AIOPS_API_KEY", "")

