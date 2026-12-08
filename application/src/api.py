import base64
import secrets

import ray
import requests
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, Field
from ray import serve

import os

API_KEY = os.getenv("AIOPS_API_KEY", "")
MAX_NEW_TOKENS = 64
MODEL_NAME = os.getenv(
    "MODEL_NAME",
    "Qwen/Qwen2.5-0.5B-Instruct"
)
REQUEST_TIMEOUT = int(os.getenv("REQUEST_TIMEOUT", "180"))
VLLM_BASE_URL = os.getenv(
    "VLLM_BASE_URL",
    "http://qwen-vllm.aiops.svc.cluster.local:8000"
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



CHAT_HTML_B64 = (
    "PCFET0NUWVBFIGh0bWw+CjxodG1sIGxhbmc9ImVuIj4KPGhlYWQ+CjxtZXRhIGNoYXJzZXQ9IlVURi04Ij4KPG1ldGEgbmFtZT0i"
    "dmlld3BvcnQiIGNvbnRlbnQ9IndpZHRoPWRldmljZS13aWR0aCwgaW5pdGlhbC1zY2FsZT0xIj4KPG1ldGEgbmFtZT0idGhlbWUt"
    "Y29sb3IiIGNvbnRlbnQ9IiMxMDE4MjciPgo8dGl0bGU+QUlPcHMgQXNzaXN0YW50PC90aXRsZT4KPHN0eWxlPgo6cm9vdHtjb2xv"
    "ci1zY2hlbWU6ZGFyaztmb250LWZhbWlseTpJbnRlcixzeXN0ZW0tdWksQXJpYWwsc2Fucy1zZXJpZn0KKntib3gtc2l6aW5nOmJv"
    "cmRlci1ib3h9CmJvZHl7bWFyZ2luOjA7YmFja2dyb3VuZDojMTAxODI3O2NvbG9yOiNlNWU3ZWJ9Ci5hcHB7bWF4LXdpZHRoOjk1"
    "MHB4O21hcmdpbjphdXRvO2hlaWdodDoxMDBkdmg7ZGlzcGxheTpmbGV4O2ZsZXgtZGlyZWN0aW9uOmNvbHVtbjtwYWRkaW5nOjIw"
    "cHh9CmhlYWRlcntkaXNwbGF5OmZsZXg7YWxpZ24taXRlbXM6Y2VudGVyO2p1c3RpZnktY29udGVudDpzcGFjZS1iZXR3ZWVuO2Jv"
    "cmRlci1ib3R0b206MXB4IHNvbGlkICMyOTM1NDg7cGFkZGluZzoxMHB4IDAgMThweH0KaDF7Zm9udC1zaXplOjIxcHg7bWFyZ2lu"
    "OjB9Ci5zdWJ7Zm9udC1zaXplOjEycHg7Y29sb3I6Izk0YTNiODttYXJnaW4tdG9wOjVweH0KLmFjdGlvbnN7ZGlzcGxheTpmbGV4"
    "O2dhcDo4cHh9CmJ1dHRvbntib3JkZXI6MDtib3JkZXItcmFkaXVzOjlweDtwYWRkaW5nOjExcHggMTVweDtiYWNrZ3JvdW5kOiMy"
    "NTYzZWI7Y29sb3I6d2hpdGU7Y3Vyc29yOnBvaW50ZXJ9CmJ1dHRvbjpkaXNhYmxlZHtvcGFjaXR5Oi41O2N1cnNvcjp3YWl0fQou"
    "c2Vjb25kYXJ5e2JhY2tncm91bmQ6IzI5MzU0OH0KLnNldHRpbmdze2Rpc3BsYXk6ZmxleDtnYXA6OHB4O3BhZGRpbmc6MTRweCAw"
    "fQppbnB1dCx0ZXh0YXJlYXtiYWNrZ3JvdW5kOiMxYjI4M2I7Y29sb3I6d2hpdGU7Ym9yZGVyOjFweCBzb2xpZCAjMzU0NDVjO2Jv"
    "cmRlci1yYWRpdXM6OXB4O3BhZGRpbmc6MTJweH0KaW5wdXR7ZmxleDoxO21pbi13aWR0aDowfQojbWVzc2FnZXN7ZmxleDoxO292"
    "ZXJmbG93OmF1dG87cGFkZGluZzoxOHB4IDB9Ci5tZXNzYWdle3BhZGRpbmc6MTRweCAxN3B4O2JvcmRlci1yYWRpdXM6MTNweDtt"
    "YXJnaW46MTJweCAwO21heC13aWR0aDo4OCU7d2hpdGUtc3BhY2U6cHJlLXdyYXA7b3ZlcmZsb3ctd3JhcDphbnl3aGVyZTtsaW5l"
    "LWhlaWdodDoxLjY1fQoudXNlcntiYWNrZ3JvdW5kOiMyNDQ3N2Q7bWFyZ2luLWxlZnQ6YXV0b30KLmFzc2lzdGFudHtiYWNrZ3Jv"
    "dW5kOiMxZDJiNDB9CmZvcm17ZGlzcGxheTpmbGV4O2dhcDoxMHB4O3BhZGRpbmc6MTJweCAwfQp0ZXh0YXJlYXtmbGV4OjE7cmVz"
    "aXplOnZlcnRpY2FsO21pbi1oZWlnaHQ6NTRweDttYXgtaGVpZ2h0OjE1MHB4fQojc3RhdHVze2ZvbnQtc2l6ZToxMnB4O2NvbG9y"
    "OiM5NGEzYjg7cGFkZGluZzo1cHggMH0KQG1lZGlhKG1heC13aWR0aDo2MDBweCl7LmFwcHtwYWRkaW5nOjEycHh9Lm1lc3NhZ2V7"
    "bWF4LXdpZHRoOjk2JX1oMXtmb250LXNpemU6MThweH19Cjwvc3R5bGU+CjwvaGVhZD4KPGJvZHk+CjxtYWluIGNsYXNzPSJhcHAi"
    "Pgo8aGVhZGVyPgo8ZGl2Pgo8aDE+QUlPcHMgQXNzaXN0YW50PC9oMT4KPGRpdiBjbGFzcz0ic3ViIj5Rd2VuIDIuNSDCtyBSYXkg"
    "U2VydmUgwrcgdkxMTTwvZGl2Pgo8L2Rpdj4KPGRpdiBjbGFzcz0iYWN0aW9ucyI+CjxidXR0b24gY2xhc3M9InNlY29uZGFyeSIg"
    "aWQ9ImNsZWFyIiB0eXBlPSJidXR0b24iPk5ldyBjaGF0PC9idXR0b24+CjwvZGl2Pgo8L2hlYWRlcj4KCjxzZWN0aW9uIGNsYXNz"
    "PSJzZXR0aW5ncyI+CjxpbnB1dCBpZD0iYXBpS2V5IiB0eXBlPSJwYXNzd29yZCIgcGxhY2Vob2xkZXI9IkFQSSBLZXkiIGF1dG9j"
    "b21wbGV0ZT0ib2ZmIj4KPGJ1dHRvbiBpZD0ic2F2ZUtleSIgdHlwZT0iYnV0dG9uIj5TYXZlPC9idXR0b24+Cjwvc2VjdGlvbj4K"
    "CjxkaXYgaWQ9InN0YXR1cyI+UmVhZHk8L2Rpdj4KPHNlY3Rpb24gaWQ9Im1lc3NhZ2VzIiBhcmlhLWxpdmU9InBvbGl0ZSI+PC9z"
    "ZWN0aW9uPgoKPGZvcm0gaWQ9ImNoYXRGb3JtIj4KPHRleHRhcmVhIGlkPSJwcm9tcHQiIHBsYWNlaG9sZGVyPSJUeXBlIHlvdXIg"
    "bWVzc2FnZS4uLiIgcmVxdWlyZWQ+PC90ZXh0YXJlYT4KPGJ1dHRvbiBpZD0ic2VuZCIgdHlwZT0ic3VibWl0Ij5TZW5kPC9idXR0"
    "b24+CjwvZm9ybT4KPC9tYWluPgoKPHNjcmlwdD4KY29uc3QgJCA9IGlkID0+IGRvY3VtZW50LmdldEVsZW1lbnRCeUlkKGlkKTsK"
    "Y29uc3QgbWVzc2FnZXMgPSAkKCJtZXNzYWdlcyIpOwpjb25zdCBwcm9tcHRJbnB1dCA9ICQoInByb21wdCIpOwpjb25zdCBzZW5k"
    "QnV0dG9uID0gJCgic2VuZCIpOwpsZXQgaGlzdG9yeSA9IEpTT04ucGFyc2Uoc2Vzc2lvblN0b3JhZ2UuZ2V0SXRlbSgiYWlvcHNf"
    "aGlzdG9yeSIpIHx8ICJbXSIpOwoKJCgiYXBpS2V5IikudmFsdWUgPSBzZXNzaW9uU3RvcmFnZS5nZXRJdGVtKCJhaW9wc19hcGlf"
    "a2V5IikgfHwgIiI7CgpmdW5jdGlvbiByZW5kZXJNZXNzYWdlKHJvbGUsIGNvbnRlbnQpIHsKICAgIGNvbnN0IGl0ZW0gPSBkb2N1"
    "bWVudC5jcmVhdGVFbGVtZW50KCJkaXYiKTsKICAgIGl0ZW0uY2xhc3NOYW1lID0gIm1lc3NhZ2UgIiArIChyb2xlID09PSAidXNl"
    "ciIgPyAidXNlciIgOiAiYXNzaXN0YW50Iik7CiAgICBpdGVtLnRleHRDb250ZW50ID0gY29udGVudDsKICAgIG1lc3NhZ2VzLmFw"
    "cGVuZENoaWxkKGl0ZW0pOwogICAgbWVzc2FnZXMuc2Nyb2xsVG9wID0gbWVzc2FnZXMuc2Nyb2xsSGVpZ2h0OwogICAgcmV0dXJu"
    "IGl0ZW07Cn0KCmZ1bmN0aW9uIHJlbmRlckhpc3RvcnkoKSB7CiAgICBtZXNzYWdlcy5yZXBsYWNlQ2hpbGRyZW4oKTsKICAgIGlm"
    "ICghaGlzdG9yeS5sZW5ndGgpIHsKICAgICAgICByZW5kZXJNZXNzYWdlKCJhc3Npc3RhbnQiLCAiSGVsbG8hIEkgYW0geW91ciBB"
    "SU9wcyBhc3Npc3RhbnQuIEhvdyBjYW4gSSBoZWxwPyIpOwogICAgICAgIHJldHVybjsKICAgIH0KICAgIGhpc3RvcnkuZm9yRWFj"
    "aChtID0+IHJlbmRlck1lc3NhZ2UobS5yb2xlLCBtLmNvbnRlbnQpKTsKfQoKZnVuY3Rpb24gc2F2ZUhpc3RvcnkoKSB7CiAgICBz"
    "ZXNzaW9uU3RvcmFnZS5zZXRJdGVtKCJhaW9wc19oaXN0b3J5IiwgSlNPTi5zdHJpbmdpZnkoaGlzdG9yeSkpOwp9CgokKCJzYXZl"
    "S2V5IikuYWRkRXZlbnRMaXN0ZW5lcigiY2xpY2siLCAoKSA9PiB7CiAgICBjb25zdCBrZXkgPSAkKCJhcGlLZXkiKS52YWx1ZS50"
    "cmltKCk7CiAgICBpZiAoIWtleSkgewogICAgICAgICQoInN0YXR1cyIpLnRleHRDb250ZW50ID0gIkVudGVyIGFuIEFQSSBrZXku"
    "IjsKICAgICAgICByZXR1cm47CiAgICB9CiAgICBzZXNzaW9uU3RvcmFnZS5zZXRJdGVtKCJhaW9wc19hcGlfa2V5Iiwga2V5KTsK"
    "ICAgICQoInN0YXR1cyIpLnRleHRDb250ZW50ID0gIkFQSSBrZXkgc2F2ZWQgZm9yIHRoaXMgYnJvd3NlciBzZXNzaW9uLiI7Cn0p"
    "OwoKJCgiY2xlYXIiKS5hZGRFdmVudExpc3RlbmVyKCJjbGljayIsICgpID0+IHsKICAgIGhpc3RvcnkgPSBbXTsKICAgIHNhdmVI"
    "aXN0b3J5KCk7CiAgICByZW5kZXJIaXN0b3J5KCk7CiAgICAkKCJzdGF0dXMiKS50ZXh0Q29udGVudCA9ICJOZXcgY29udmVyc2F0"
    "aW9uIjsKfSk7CgokKCJjaGF0Rm9ybSIpLmFkZEV2ZW50TGlzdGVuZXIoInN1Ym1pdCIsIGFzeW5jIGV2ZW50ID0+IHsKICAgIGV2"
    "ZW50LnByZXZlbnREZWZhdWx0KCk7CgogICAgY29uc3QgcHJvbXB0ID0gcHJvbXB0SW5wdXQudmFsdWUudHJpbSgpOwogICAgY29u"
    "c3Qga2V5ID0gc2Vzc2lvblN0b3JhZ2UuZ2V0SXRlbSgiYWlvcHNfYXBpX2tleSIpOwoKICAgIGlmICgha2V5KSB7CiAgICAgICAg"
    "JCgic3RhdHVzIikudGV4dENvbnRlbnQgPSAiU2F2ZSB5b3VyIEFQSSBrZXkgZmlyc3QuIjsKICAgICAgICByZXR1cm47CiAgICB9"
    "CiAgICBpZiAoIXByb21wdCkgcmV0dXJuOwoKICAgIGhpc3RvcnkucHVzaCh7cm9sZToidXNlciIsIGNvbnRlbnQ6cHJvbXB0fSk7"
    "CiAgICByZW5kZXJIaXN0b3J5KCk7CiAgICBzYXZlSGlzdG9yeSgpOwogICAgcHJvbXB0SW5wdXQudmFsdWUgPSAiIjsKICAgIHNl"
    "bmRCdXR0b24uZGlzYWJsZWQgPSB0cnVlOwogICAgJCgic3RhdHVzIikudGV4dENvbnRlbnQgPSAiR2VuZXJhdGluZyByZXNwb25z"
    "ZS4uLiI7CgogICAgY29uc3QgcGVuZGluZyA9IHJlbmRlck1lc3NhZ2UoImFzc2lzdGFudCIsICJUaGlua2luZy4uLiIpOwoKICAg"
    "IHRyeSB7CiAgICAgICAgY29uc3QgcmVzcG9uc2UgPSBhd2FpdCBmZXRjaCgiL3YxL2NoYXQvY29tcGxldGlvbnMiLCB7CiAgICAg"
    "ICAgICAgIG1ldGhvZDoiUE9TVCIsCiAgICAgICAgICAgIGhlYWRlcnM6ewogICAgICAgICAgICAgICAgIkNvbnRlbnQtVHlwZSI6"
    "ImFwcGxpY2F0aW9uL2pzb24iLAogICAgICAgICAgICAgICAgIkF1dGhvcml6YXRpb24iOiJCZWFyZXIgIiArIGtleQogICAgICAg"
    "ICAgICB9LAogICAgICAgICAgICBib2R5OkpTT04uc3RyaW5naWZ5KHsKICAgICAgICAgICAgICAgIG1vZGVsOiJRd2VuL1F3ZW4y"
    "LjUtMC41Qi1JbnN0cnVjdCIsCiAgICAgICAgICAgICAgICBtZXNzYWdlczpoaXN0b3J5LAogICAgICAgICAgICAgICAgbWF4X3Rv"
    "a2Vuczo2NCwKICAgICAgICAgICAgICAgIHN0cmVhbTpmYWxzZQogICAgICAgICAgICB9KQogICAgICAgIH0pOwoKICAgICAgICBj"
    "b25zdCBkYXRhID0gYXdhaXQgcmVzcG9uc2UuanNvbigpOwoKICAgICAgICBpZiAoIXJlc3BvbnNlLm9rKSB7CiAgICAgICAgICAg"
    "IHRocm93IG5ldyBFcnJvcihkYXRhLmRldGFpbCB8fCAiSFRUUCAiICsgcmVzcG9uc2Uuc3RhdHVzKTsKICAgICAgICB9CgogICAg"
    "ICAgIGNvbnN0IGFuc3dlciA9IGRhdGEuY2hvaWNlcz8uWzBdPy5tZXNzYWdlPy5jb250ZW50OwogICAgICAgIGlmICghYW5zd2Vy"
    "KSB0aHJvdyBuZXcgRXJyb3IoIkVtcHR5IG1vZGVsIHJlc3BvbnNlIik7CgogICAgICAgIHBlbmRpbmcudGV4dENvbnRlbnQgPSBh"
    "bnN3ZXI7CiAgICAgICAgaGlzdG9yeS5wdXNoKHtyb2xlOiJhc3Npc3RhbnQiLCBjb250ZW50OmFuc3dlcn0pOwogICAgICAgIHNh"
    "dmVIaXN0b3J5KCk7CiAgICAgICAgJCgic3RhdHVzIikudGV4dENvbnRlbnQgPSAiUmVzcG9uc2UgcmVjZWl2ZWQiOwogICAgfSBj"
    "YXRjaCAoZXJyb3IpIHsKICAgICAgICBwZW5kaW5nLnRleHRDb250ZW50ID0gIkVycm9yOiAiICsgZXJyb3IubWVzc2FnZTsKICAg"
    "ICAgICAkKCJzdGF0dXMiKS50ZXh0Q29udGVudCA9ICJSZXF1ZXN0IGZhaWxlZCI7CiAgICB9IGZpbmFsbHkgewogICAgICAgIHNl"
    "bmRCdXR0b24uZGlzYWJsZWQgPSBmYWxzZTsKICAgICAgICBwcm9tcHRJbnB1dC5mb2N1cygpOwogICAgfQp9KTsKCnJlbmRlckhp"
    "c3RvcnkoKTsKPC9zY3JpcHQ+CjwvYm9keT4KPC9odG1sPgo="
)

@serve.deployment(
    name="GenerationAPI",
    num_replicas=1,
    ray_actor_options={"num_cpus": 0.1},
)
@serve.ingress(app)


class GenerationAPI:

    @app.get("/", response_class=HTMLResponse)
    def chat_ui(self):
        html = base64.b64decode(CHAT_HTML_B64).decode("utf-8")
        return HTMLResponse(content=html)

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

    serve.start(detached=True, http_options={"host": "0.0.0.0", "port": 8000})
    serve.run(
        GenerationAPI.bind(),
        name="aiops-generation",
        route_prefix="/",
    )


if __name__ == "__main__":
    deploy()
