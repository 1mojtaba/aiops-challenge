import ray
import requests

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from ray import serve

from application.src.config import (
    VLLM_BASE_URL,
    MODEL_NAME,
    REQUEST_TIMEOUT,
    MAX_NEW_TOKENS,
)

app = FastAPI(
    title="AIOps Generation API",
    version="1.0.0",
    description="CPU-based LLM inference using Ray Serve and vLLM"
)


class GenerateRequest(BaseModel):
    prompt: str = Field(min_length=1)
    max_new_tokens: int = Field(default=64, ge=1, le=MAX_NEW_TOKENS)


class GenerateResponse(BaseModel):
    text: str


@serve.deployment(
    num_replicas=1,
    ray_actor_options={"num_cpus": 0.1}
)
@serve.ingress(app)
class GenerationAPI:

    @app.get("/health")
    def health(self):
        return {"status": "healthy"}

    @app.post("/generate", response_model=GenerateResponse)
    def generate(self, payload: GenerateRequest):

        try:
            response = requests.post(
                f"{VLLM_BASE_URL}/v1/chat/completions",
                json={
                    "model": MODEL_NAME,
                    "messages": [
                        {
                            "role": "user",
                            "content": payload.prompt
                        }
                    ],
                    "max_tokens": payload.max_new_tokens,
                    "temperature": 0.2
                },
                timeout=REQUEST_TIMEOUT
            )

            response.raise_for_status()
            result = response.json()

            return {
                "text": result["choices"][0]["message"]["content"]
            }

        except requests.Timeout:
            raise HTTPException(
                status_code=504,
                detail="Inference request timed out"
            )

        except requests.RequestException:
            raise HTTPException(
                status_code=502,
                detail="Inference service unavailable"
            )


def deploy():
    if not ray.is_initialized():
        ray.init(address="auto")

    serve.start(detached=True)

    serve.run(
        GenerationAPI.bind(),
        name="aiops-generation",
        route_prefix="/"
    )


if __name__ == "__main__":
    deploy()
