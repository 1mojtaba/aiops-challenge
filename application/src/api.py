import secrets

import ray
import requests
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from ray import serve

from application.src.config import (
    API_KEY,
    MAX_NEW_TOKENS,
    MODEL_NAME,
    REQUEST_TIMEOUT,
    VLLM_BASE_URL,
)

app = FastAPI(
    title="AIOps Generation API",
    version="1.0.0",
    description="CPU LLM inference with Ray Serve and vLLM",
)


class GenerateRequest(BaseModel):
    prompt: str = Field(min_length=1)
    max_new_tokens: int = Field(default=64, ge=1, le=64)


class GenerateResponse(BaseModel):
    text: str


def verify_api_key(request: Request) -> None:
    if not API_KEY:
        raise HTTPException(
            status_code=503,
            detail="API authentication is not configured",
        )

    authorization = request.headers.get("Authorization", "")
    scheme, separator, token = authorization.partition(" ")

    if (
        not separator
        or scheme.lower() != "bearer"
        or not token
        or not secrets.compare_digest(token, API_KEY)
    ):
        raise HTTPException(
            status_code=401,
            detail="Invalid or missing API key",
            headers={"WWW-Authenticate": "Bearer"},
        )


@serve.deployment(
    name="GenerationAPI",
    num_replicas=1,
    ray_actor_options={"num_cpus": 0.1},
)
@serve.ingress(app)
class GenerationAPI:
    @app.get("/health")
    def health(self):
        return {"status": "healthy"}

    @app.post("/generate", response_model=GenerateResponse)
    def generate(self, payload: GenerateRequest, request: Request):
        verify_api_key(request)

        try:
            response = requests.post(
                f"{VLLM_BASE_URL}/v1/chat/completions",
                json={
                    "model": MODEL_NAME,
                    "messages": [{"role": "user", "content": payload.prompt}],
                    "max_tokens": payload.max_new_tokens,
                    "temperature": 0.2,
                    "stream": False,
                },
                timeout=REQUEST_TIMEOUT,
            )
            response.raise_for_status()
            result = response.json()
            return {"text": result["choices"][0]["message"]["content"]}

        except requests.Timeout:
            raise HTTPException(504, "Inference request timed out")
        except requests.RequestException:
            raise HTTPException(502, "Inference service unavailable")
        except (KeyError, IndexError, TypeError, ValueError):
            raise HTTPException(502, "Invalid response from inference service")

    @app.get("/v1/models")
    def models(self, request: Request):
        verify_api_key(request)

        try:
            response = requests.get(
                f"{VLLM_BASE_URL}/v1/models",
                timeout=20,
            )
            return JSONResponse(
                content=response.json(),
                status_code=response.status_code,
            )
        except requests.Timeout:
            raise HTTPException(504, "Model service request timed out")
        except requests.RequestException:
            raise HTTPException(502, "Model service unavailable")
        except ValueError:
            raise HTTPException(502, "Invalid response from model service")

    @app.post("/v1/chat/completions")
    def chat_completions(self, payload: dict, request: Request):
        verify_api_key(request)

        messages = payload.get("messages")
        if not isinstance(messages, list) or not messages:
            raise HTTPException(400, "messages must be a non-empty list")

        if payload.get("stream", False):
            raise HTTPException(400, "Streaming is not supported yet")

        tokens = payload.get(
            "max_completion_tokens",
            payload.get("max_tokens", 64),
        )
        if type(tokens) is not int or not 1 <= tokens <= MAX_NEW_TOKENS:
            raise HTTPException(
                400,
                f"max_tokens must be between 1 and {MAX_NEW_TOKENS}",
            )

        try:
            upstream = requests.post(
                f"{VLLM_BASE_URL}/v1/chat/completions",
                json={
                    **payload,
                    "model": MODEL_NAME,
                    "max_tokens": tokens,
                    "stream": False,
                },
                timeout=REQUEST_TIMEOUT,
            )
            try:
                body = upstream.json()
            except ValueError:
                body = {"detail": "Invalid response from inference service"}

            return JSONResponse(
                content=body,
                status_code=upstream.status_code,
            )
        except requests.Timeout:
            raise HTTPException(504, "Inference request timed out")
        except requests.RequestException:
            raise HTTPException(502, "Inference service unavailable")


def deploy():
    if not ray.is_initialized():
        ray.init(address="auto")

    serve.start(detached=True)
    serve.run(
        GenerationAPI.bind(),
        name="aiops-generation",
        route_prefix="/",
    )


if __name__ == "__main__":
    deploy()
