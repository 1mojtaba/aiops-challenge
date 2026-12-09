from collections import defaultdict, deque
import threading
import time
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
MAX_NEW_TOKENS = 128
MODEL_NAME = os.getenv(
    "MODEL_NAME",
    "Qwen/Qwen2.5-0.5B-Instruct"
)
REQUEST_TIMEOUT = int(os.getenv("REQUEST_TIMEOUT", "20"))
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
    max_new_tokens: int = Field(default=128, ge=1, le=128)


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
    "PCFET0NUWVBFIGh0bWw+CjxodG1sIGxhbmc9ImZhIiBkaXI9InJ0bCI+CjxoZWFkPgo8bWV0YSBjaGFyc2V0PSJVVEYtOCI+Cjxt"
    "ZXRhIG5hbWU9InZpZXdwb3J0IiBjb250ZW50PSJ3aWR0aD1kZXZpY2Utd2lkdGgsIGluaXRpYWwtc2NhbGU9MSI+CjxtZXRhIG5h"
    "bWU9InRoZW1lLWNvbG9yIiBjb250ZW50PSIjMTAxODI3Ij4KPHRpdGxlPkFJT3BzIEFzc2lzdGFudDwvdGl0bGU+CjxzdHlsZT4K"
    "QGltcG9ydCB1cmwoJ2h0dHBzOi8vZm9udHMuZ29vZ2xlYXBpcy5jb20vY3NzMj9mYW1pbHk9VmF6aXJtYXRuOndnaHRANDAwOzUw"
    "MDs2MDA7NzAwJmRpc3BsYXk9c3dhcCcpOwo6cm9vdHtjb2xvci1zY2hlbWU6ZGFyaztmb250LWZhbWlseTpJbnRlcixzeXN0ZW0t"
    "dWksQXJpYWwsc2Fucy1zZXJpZn0KKntib3gtc2l6aW5nOmJvcmRlci1ib3h9CmJvZHl7bWFyZ2luOjA7YmFja2dyb3VuZDojMTAx"
    "ODI3O2NvbG9yOiNlNWU3ZWJ9Ci5hcHB7bWF4LXdpZHRoOjk1MHB4O21hcmdpbjphdXRvO2hlaWdodDoxMDBkdmg7ZGlzcGxheTpm"
    "bGV4O2ZsZXgtZGlyZWN0aW9uOmNvbHVtbjtwYWRkaW5nOjIwcHh9CmhlYWRlcntkaXNwbGF5OmZsZXg7YWxpZ24taXRlbXM6Y2Vu"
    "dGVyO2p1c3RpZnktY29udGVudDpzcGFjZS1iZXR3ZWVuO2JvcmRlci1ib3R0b206MXB4IHNvbGlkICMyOTM1NDg7cGFkZGluZzox"
    "MHB4IDAgMThweH0KaDF7Zm9udC1zaXplOjIxcHg7bWFyZ2luOjB9Ci5zdWJ7Zm9udC1zaXplOjEycHg7Y29sb3I6Izk0YTNiODtt"
    "YXJnaW4tdG9wOjVweH0KLmFjdGlvbnN7ZGlzcGxheTpmbGV4O2dhcDo4cHh9CmJ1dHRvbntib3JkZXI6MDtib3JkZXItcmFkaXVz"
    "OjlweDtwYWRkaW5nOjExcHggMTVweDtiYWNrZ3JvdW5kOiMyNTYzZWI7Y29sb3I6d2hpdGU7Y3Vyc29yOnBvaW50ZXJ9CmJ1dHRv"
    "bjpkaXNhYmxlZHtvcGFjaXR5Oi41O2N1cnNvcjp3YWl0fQouc2Vjb25kYXJ5e2JhY2tncm91bmQ6IzI5MzU0OH0KLnNldHRpbmdz"
    "e2Rpc3BsYXk6ZmxleDtnYXA6OHB4O3BhZGRpbmc6MTRweCAwfQppbnB1dCx0ZXh0YXJlYXtiYWNrZ3JvdW5kOiMxYjI4M2I7Y29s"
    "b3I6d2hpdGU7Ym9yZGVyOjFweCBzb2xpZCAjMzU0NDVjO2JvcmRlci1yYWRpdXM6OXB4O3BhZGRpbmc6MTJweH0KaW5wdXR7Zmxl"
    "eDoxO21pbi13aWR0aDowfQojbWVzc2FnZXN7ZmxleDoxO292ZXJmbG93OmF1dG87cGFkZGluZzoxOHB4IDB9Ci5tZXNzYWdle3Bh"
    "ZGRpbmc6MTRweCAxN3B4O2JvcmRlci1yYWRpdXM6MTNweDttYXJnaW46MTJweCAwO21heC13aWR0aDo4OCU7d2hpdGUtc3BhY2U6"
    "cHJlLXdyYXA7b3ZlcmZsb3ctd3JhcDphbnl3aGVyZTtsaW5lLWhlaWdodDoxLjY1fQoudXNlcntiYWNrZ3JvdW5kOiMyNDQ3N2Q7"
    "bWFyZ2luLWxlZnQ6YXV0b30KLmFzc2lzdGFudHtiYWNrZ3JvdW5kOiMxZDJiNDB9CmZvcm17ZGlzcGxheTpmbGV4O2dhcDoxMHB4"
    "O3BhZGRpbmc6MTJweCAwfQp0ZXh0YXJlYXtmbGV4OjE7cmVzaXplOnZlcnRpY2FsO21pbi1oZWlnaHQ6NTRweDttYXgtaGVpZ2h0"
    "OjE1MHB4fQojc3RhdHVze2ZvbnQtc2l6ZToxMnB4O2NvbG9yOiM5NGEzYjg7cGFkZGluZzo1cHggMH0KQG1lZGlhKG1heC13aWR0"
    "aDo2MDBweCl7LmFwcHtwYWRkaW5nOjEycHh9Lm1lc3NhZ2V7bWF4LXdpZHRoOjk2JX1oMXtmb250LXNpemU6MThweH19CgoKCmh0"
    "bWwsIGJvZHkgewogICAgZGlyZWN0aW9uOiBydGw7CiAgICBmb250LWZhbWlseTogJ1ZhemlybWF0bicsIFRhaG9tYSwgc2Fucy1z"
    "ZXJpZjsKfQoKYm9keSwgYnV0dG9uLCBpbnB1dCwgdGV4dGFyZWEgewogICAgZm9udC1mYW1pbHk6ICdWYXppcm1hdG4nLCBUYWhv"
    "bWEsIHNhbnMtc2VyaWY7Cn0KCi5tZXNzYWdlIHsKICAgIGRpcmVjdGlvbjogYXV0bzsKICAgIHVuaWNvZGUtYmlkaTogcGxhaW50"
    "ZXh0OwogICAgdGV4dC1hbGlnbjogc3RhcnQ7CiAgICB3aGl0ZS1zcGFjZTogcHJlLXdyYXA7CiAgICBvdmVyZmxvdy13cmFwOiBh"
    "bnl3aGVyZTsKICAgIGxpbmUtaGVpZ2h0OiAxLjk1OwogICAgZm9udC1zaXplOiAxNXB4Owp9CgoKCgoKdGV4dGFyZWEgewogICAg"
    "ZGlyZWN0aW9uOiBhdXRvOwogICAgdW5pY29kZS1iaWRpOiBwbGFpbnRleHQ7CiAgICB0ZXh0LWFsaWduOiBzdGFydDsKICAgIGxp"
    "bmUtaGVpZ2h0OiAxLjg7Cn0KCmJ1dHRvbiB7CiAgICBmb250LWZhbWlseTogJ1ZhemlybWF0bicsIFRhaG9tYSwgc2Fucy1zZXJp"
    "ZjsKfQoKCgovKiBBdXRvbWF0aWMgbGFuZ3VhZ2UgZGlyZWN0aW9uICovCmh0bWwsIGJvZHkgewogICAgZGlyZWN0aW9uOiBydGw7"
    "CiAgICBmb250LWZhbWlseTogJ1ZhemlybWF0bicsIFRhaG9tYSwgc2Fucy1zZXJpZjsKfQoKLmFwcCB7CiAgICBkaXJlY3Rpb246"
    "IHJ0bDsKICAgIHRleHQtYWxpZ246IHJpZ2h0Owp9CgpoZWFkZXIgewogICAgZGlyZWN0aW9uOiBsdHI7CiAgICBmbGV4LWRpcmVj"
    "dGlvbjogcm93OwogICAganVzdGlmeS1jb250ZW50OiBzcGFjZS1iZXR3ZWVuOwp9CgpoZWFkZXIgPiBkaXY6Zmlyc3QtY2hpbGQg"
    "ewogICAgZGlyZWN0aW9uOiBsdHI7CiAgICB0ZXh0LWFsaWduOiBsZWZ0Owp9CgpoZWFkZXIgLmFjdGlvbnMgewogICAgbWFyZ2lu"
    "LWxlZnQ6IGF1dG87CiAgICBtYXJnaW4tcmlnaHQ6IDA7Cn0KCi5zdWIgewogICAgZGlyZWN0aW9uOiBsdHI7CiAgICB0ZXh0LWFs"
    "aWduOiBsZWZ0Owp9Cgojc3RhdHVzIHsKICAgIGRpcmVjdGlvbjogcnRsOwogICAgdGV4dC1hbGlnbjogcmlnaHQ7Cn0KCiNtZXNz"
    "YWdlcyB7CiAgICBkaXJlY3Rpb246IHJ0bDsKICAgIGRpc3BsYXk6IGZsZXg7CiAgICBmbGV4LWRpcmVjdGlvbjogY29sdW1uOwog"
    "ICAgYWxpZ24taXRlbXM6IGZsZXgtZW5kOwp9CgoubWVzc2FnZSB7CiAgICBkaXJlY3Rpb246IGF1dG87CiAgICB1bmljb2RlLWJp"
    "ZGk6IHBsYWludGV4dDsKICAgIHRleHQtYWxpZ246IHN0YXJ0OwogICAgYWxpZ24tc2VsZjogZmxleC1lbmQ7CiAgICBtYXJnaW4t"
    "bGVmdDogYXV0bzsKICAgIG1hcmdpbi1yaWdodDogMDsKICAgIG1heC13aWR0aDogODglOwogICAgd2hpdGUtc3BhY2U6IHByZS13"
    "cmFwOwogICAgb3ZlcmZsb3ctd3JhcDogYW55d2hlcmU7CiAgICBsaW5lLWhlaWdodDogMjsKICAgIGZvbnQtZmFtaWx5OiAnVmF6"
    "aXJtYXRuJywgVGFob21hLCBzYW5zLXNlcmlmOwp9Cgpmb3JtIHsKICAgIGRpcmVjdGlvbjogcnRsOwp9Cgp0ZXh0YXJlYSB7CiAg"
    "ICBkaXJlY3Rpb246IGF1dG87CiAgICB1bmljb2RlLWJpZGk6IHBsYWludGV4dDsKICAgIHRleHQtYWxpZ246IHN0YXJ0OwogICAg"
    "Zm9udC1mYW1pbHk6ICdWYXppcm1hdG4nLCBUYWhvbWEsIHNhbnMtc2VyaWY7Cn0KCmJ1dHRvbiB7CiAgICBmb250LWZhbWlseTog"
    "J1ZhemlybWF0bicsIFRhaG9tYSwgc2Fucy1zZXJpZjsKfQoKQG1lZGlhKG1heC13aWR0aDo2MDBweCkgewogICAgLm1lc3NhZ2Ug"
    "ewogICAgICAgIG1heC13aWR0aDogOTYlOwogICAgfQp9Cgo8L3N0eWxlPgo8L2hlYWQ+Cjxib2R5Pgo8bWFpbiBjbGFzcz0iYXBw"
    "Ij4KPGhlYWRlcj4KPGRpdj4KPGgxPkFJT3BzIEFzc2lzdGFudDwvaDE+CjxkaXYgY2xhc3M9InN1YiI+UXdlbiAyLjUgwrc8L2Rp"
    "dj4KPC9kaXY+CjxkaXYgY2xhc3M9ImFjdGlvbnMiPgo8YnV0dG9uIGNsYXNzPSJzZWNvbmRhcnkiIGlkPSJjbGVhciIgdHlwZT0i"
    "YnV0dG9uIj5OZXcgY2hhdDwvYnV0dG9uPgo8L2Rpdj4KPC9oZWFkZXI+Cgo8ZGl2IGlkPSJzdGF0dXMiPlJlYWR5PC9kaXY+Cjxz"
    "ZWN0aW9uIGlkPSJtZXNzYWdlcyIgYXJpYS1saXZlPSJwb2xpdGUiPjwvc2VjdGlvbj4KCjxmb3JtIGlkPSJjaGF0Rm9ybSI+Cjx0"
    "ZXh0YXJlYSBpZD0icHJvbXB0IiBwbGFjZWhvbGRlcj0i2b7bjNin2YUg2K7ZiNivINix2Kcg2KjZhtmI24zYs9uM2K8uLi4iIHJl"
    "cXVpcmVkPjwvdGV4dGFyZWE+CjxidXR0b24gaWQ9InNlbmQiIHR5cGU9InN1Ym1pdCI+U2VuZDwvYnV0dG9uPgo8L2Zvcm0+Cjwv"
    "bWFpbj4KCjxzY3JpcHQ+CmNvbnN0ICQgPSBpZCA9PiBkb2N1bWVudC5nZXRFbGVtZW50QnlJZChpZCk7CmNvbnN0IG1lc3NhZ2Vz"
    "ID0gJCgibWVzc2FnZXMiKTsKY29uc3QgcHJvbXB0SW5wdXQgPSAkKCJwcm9tcHQiKTsKY29uc3Qgc2VuZEJ1dHRvbiA9ICQoInNl"
    "bmQiKTsKbGV0IGhpc3RvcnkgPSBKU09OLnBhcnNlKHNlc3Npb25TdG9yYWdlLmdldEl0ZW0oImFpb3BzX2hpc3RvcnkiKSB8fCAi"
    "W10iKTsKCmZ1bmN0aW9uIHJlbmRlck1lc3NhZ2Uocm9sZSwgY29udGVudCkgewogICAgY29uc3QgaXRlbSA9IGRvY3VtZW50LmNy"
    "ZWF0ZUVsZW1lbnQoImRpdiIpOwogICAgaXRlbS5jbGFzc05hbWUgPSAibWVzc2FnZSAiICsgKHJvbGUgPT09ICJ1c2VyIiA/ICJ1"
    "c2VyIiA6ICJhc3Npc3RhbnQiKTsKICAgIGl0ZW0uZGlyID0gImF1dG8iOwogICAgaXRlbS5kaXIgPSAiYXV0byI7CiAgICBpdGVt"
    "LnRleHRDb250ZW50ID0gY29udGVudDsKICAgIG1lc3NhZ2VzLmFwcGVuZENoaWxkKGl0ZW0pOwogICAgbWVzc2FnZXMuc2Nyb2xs"
    "VG9wID0gbWVzc2FnZXMuc2Nyb2xsSGVpZ2h0OwogICAgcmV0dXJuIGl0ZW07Cn0KCmZ1bmN0aW9uIHJlbmRlckhpc3RvcnkoKSB7"
    "CiAgICBtZXNzYWdlcy5yZXBsYWNlQ2hpbGRyZW4oKTsKICAgIGlmICghaGlzdG9yeS5sZW5ndGgpIHsKICAgICAgICByZW5kZXJN"
    "ZXNzYWdlKCJhc3Npc3RhbnQiLCAiSGVsbG8hIEkgYW0geW91ciBBSU9wcyBhc3Npc3RhbnQuIEhvdyBjYW4gSSBoZWxwPyIpOwog"
    "ICAgICAgIHJldHVybjsKICAgIH0KICAgIGhpc3RvcnkuZm9yRWFjaChtID0+IHJlbmRlck1lc3NhZ2UobS5yb2xlLCBtLmNvbnRl"
    "bnQpKTsKfQoKZnVuY3Rpb24gc2F2ZUhpc3RvcnkoKSB7CiAgICBzZXNzaW9uU3RvcmFnZS5zZXRJdGVtKCJhaW9wc19oaXN0b3J5"
    "IiwgSlNPTi5zdHJpbmdpZnkoaGlzdG9yeSkpOwp9CgokKCJjbGVhciIpLmFkZEV2ZW50TGlzdGVuZXIoImNsaWNrIiwgKCkgPT4g"
    "ewogICAgaGlzdG9yeSA9IFtdOwogICAgc2F2ZUhpc3RvcnkoKTsKICAgIHJlbmRlckhpc3RvcnkoKTsKICAgICQoInN0YXR1cyIp"
    "LnRleHRDb250ZW50ID0gIk5ldyBjb252ZXJzYXRpb24iOwp9KTsKCgpwcm9tcHRJbnB1dC5hZGRFdmVudExpc3RlbmVyKCJrZXlk"
    "b3duIiwgZXZlbnQgPT4gewogICAgaWYgKGV2ZW50LmtleSA9PT0gIkVudGVyIiAmJiAhZXZlbnQuc2hpZnRLZXkgJiYgIWV2ZW50"
    "LmlzQ29tcG9zaW5nKSB7CiAgICAgICAgZXZlbnQucHJldmVudERlZmF1bHQoKTsKICAgICAgICAkKCJjaGF0Rm9ybSIpLnJlcXVl"
    "c3RTdWJtaXQoKTsKICAgIH0KfSk7CgokKCJjaGF0Rm9ybSIpLmFkZEV2ZW50TGlzdGVuZXIoInN1Ym1pdCIsIGFzeW5jIGV2ZW50"
    "ID0+IHsKICAgIGV2ZW50LnByZXZlbnREZWZhdWx0KCk7CgogICAgY29uc3QgcHJvbXB0ID0gcHJvbXB0SW5wdXQudmFsdWUudHJp"
    "bSgpOwogICAgaWYgKCFwcm9tcHQpIHJldHVybjsKCiAgICBoaXN0b3J5LnB1c2goe3JvbGU6InVzZXIiLCBjb250ZW50OnByb21w"
    "dH0pOwogICAgcmVuZGVySGlzdG9yeSgpOwogICAgc2F2ZUhpc3RvcnkoKTsKICAgIHByb21wdElucHV0LnZhbHVlID0gIiI7CiAg"
    "ICBzZW5kQnV0dG9uLmRpc2FibGVkID0gdHJ1ZTsKICAgICQoInN0YXR1cyIpLnRleHRDb250ZW50ID0gIkdlbmVyYXRpbmcgcmVz"
    "cG9uc2UuLi4iOwoKICAgIGNvbnN0IHBlbmRpbmcgPSByZW5kZXJNZXNzYWdlKCJhc3Npc3RhbnQiLCAiVGhpbmtpbmcuLi4iKTsK"
    "CiAgICB0cnkgewogICAgICAgIGNvbnN0IHJlc3BvbnNlID0gYXdhaXQgZmV0Y2goIi9jaGF0IiwgewogICAgICAgICAgICBtZXRo"
    "b2Q6IlBPU1QiLAogICAgICAgICAgICBoZWFkZXJzOnsKICAgICAgICAgICAgICAgICJDb250ZW50LVR5cGUiOiJhcHBsaWNhdGlv"
    "bi9qc29uIgogICAgICAgICAgICB9LAogICAgICAgICAgICBib2R5OkpTT04uc3RyaW5naWZ5KHsKICAgICAgICAgICAgICAgIG1v"
    "ZGVsOiJRd2VuL1F3ZW4yLjUtMC41Qi1JbnN0cnVjdCIsCiAgICAgICAgICAgICAgICBtZXNzYWdlczpoaXN0b3J5LAogICAgICAg"
    "ICAgICAgICAgbWF4X3Rva2VuczoxMjgsCiAgICAgICAgICAgICAgICBzdHJlYW06ZmFsc2UKICAgICAgICAgICAgfSkKICAgICAg"
    "ICB9KTsKCiAgICAgICAgY29uc3QgcmF3ID0gYXdhaXQgcmVzcG9uc2UudGV4dCgpOwoKICAgICAgICBsZXQgZGF0YTsKICAgICAg"
    "ICB0cnkgewogICAgICAgICAgICBkYXRhID0gSlNPTi5wYXJzZShyYXcpOwogICAgICAgIH0gY2F0Y2ggewogICAgICAgICAgICB0"
    "aHJvdyBuZXcgRXJyb3IoCiAgICAgICAgICAgICAgICAiU2VydmVyIHJldHVybmVkIGFuIGludmFsaWQgcmVzcG9uc2UgKEhUVFAg"
    "IiArCiAgICAgICAgICAgICAgICByZXNwb25zZS5zdGF0dXMgKyAiKTogIiArIHJhdy5zbGljZSgwLCAyNTApCiAgICAgICAgICAg"
    "ICk7CiAgICAgICAgfQoKICAgICAgICBpZiAoIXJlc3BvbnNlLm9rKSB7CiAgICAgICAgICAgIHRocm93IG5ldyBFcnJvcigKICAg"
    "ICAgICAgICAgICAgIGRhdGEuZGV0YWlsIHx8CiAgICAgICAgICAgICAgICBkYXRhLmVycm9yPy5tZXNzYWdlIHx8CiAgICAgICAg"
    "ICAgICAgICAiSFRUUCAiICsgcmVzcG9uc2Uuc3RhdHVzCiAgICAgICAgICAgICk7CiAgICAgICAgfQoKICAgICAgICBjb25zdCBh"
    "bnN3ZXIgPSBkYXRhLmNob2ljZXM/LlswXT8ubWVzc2FnZT8uY29udGVudDsKICAgICAgICBpZiAoIWFuc3dlcikgdGhyb3cgbmV3"
    "IEVycm9yKCJFbXB0eSBtb2RlbCByZXNwb25zZSIpOwoKICAgICAgICBwZW5kaW5nLnRleHRDb250ZW50ID0gYW5zd2VyOwogICAg"
    "ICAgIGhpc3RvcnkucHVzaCh7cm9sZToiYXNzaXN0YW50IiwgY29udGVudDphbnN3ZXJ9KTsKICAgICAgICBzYXZlSGlzdG9yeSgp"
    "OwogICAgICAgICQoInN0YXR1cyIpLnRleHRDb250ZW50ID0gIlJlc3BvbnNlIHJlY2VpdmVkIjsKICAgIH0gY2F0Y2ggKGVycm9y"
    "KSB7CiAgICAgICAgaWYgKAogICAgICAgICAgICBoaXN0b3J5Lmxlbmd0aCAmJgogICAgICAgICAgICBoaXN0b3J5W2hpc3Rvcnku"
    "bGVuZ3RoIC0gMV0ucm9sZSA9PT0gInVzZXIiICYmCiAgICAgICAgICAgIGhpc3RvcnlbaGlzdG9yeS5sZW5ndGggLSAxXS5jb250"
    "ZW50ID09PSBwcm9tcHQKICAgICAgICApIHsKICAgICAgICAgICAgaGlzdG9yeS5wb3AoKTsKICAgICAgICAgICAgc2F2ZUhpc3Rv"
    "cnkoKTsKICAgICAgICB9CgogICAgICAgIHBlbmRpbmcudGV4dENvbnRlbnQgPSAi2K7Yt9inOiAiICsgZXJyb3IubWVzc2FnZTsK"
    "ICAgICAgICAkKCJzdGF0dXMiKS50ZXh0Q29udGVudCA9ICJSZXF1ZXN0IGZhaWxlZCI7CiAgICB9IGZpbmFsbHkgewogICAgICAg"
    "IHNlbmRCdXR0b24uZGlzYWJsZWQgPSBmYWxzZTsKICAgICAgICBwcm9tcHRJbnB1dC5mb2N1cygpOwogICAgfQp9KTsKCnJlbmRl"
    "ckhpc3RvcnkoKTsKPC9zY3JpcHQ+CjwvYm9keT4KPC9odG1sPgo="
)

@serve.deployment(
    name="GenerationAPI",
    num_replicas=1,
    ray_actor_options={"num_cpus": 0.1},
)
@serve.ingress(app)


class GenerationAPI:

    def __init__(self):
        self.rate_limits = defaultdict(deque)
        self.rate_limit_lock = threading.Lock()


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


    def _chat_response(self, payload: dict):
        messages = payload.get("messages")

        if not isinstance(messages, list) or not messages:
            raise HTTPException(400, "messages must be a non-empty list")

        if len(messages) > 20:
            raise HTTPException(400, "Maximum 20 messages per request")

        total_chars = 0
        for message in messages:
            if not isinstance(message, dict):
                raise HTTPException(400, "Invalid message format")

            if message.get("role") not in ("system", "user", "assistant"):
                raise HTTPException(400, "Invalid message role")

            content = message.get("content")
            if not isinstance(content, str) or not content.strip():
                raise HTTPException(400, "Message content must be non-empty text")

            total_chars += len(content)

        if total_chars > 12000:
            raise HTTPException(413, "Conversation is too long")

        if payload.get("stream", False):
            raise HTTPException(400, "Streaming is not supported yet")

        tokens = payload.get(
            "max_completion_tokens",
            payload.get("max_tokens", 128),
        )

        if type(tokens) is not int or not 1 <= tokens <= MAX_NEW_TOKENS:
            raise HTTPException(
                400,
                f"max_tokens must be between 1 and {MAX_NEW_TOKENS}",
            )

        system_prompt = {
            "role": "system",
            "content": """
You are AIOps Assistant, an expert DevOps and infrastructure assistant.

LANGUAGE:
- Always respond in the same language as the user's latest message.
- For Persian questions, answer in fluent, natural Persian.
- Use natural Persian grammar and RTL-friendly formatting.
- Keep technical names such as Kubernetes, Docker, Nginx and Linux in English.

QUALITY:
- Give accurate and technically correct answers.
- Never invent commands, configuration values or facts.
- If uncertain, explicitly say so.
- Explain technical concepts step by step.
- Use headings and numbered lists when useful.
- Avoid irrelevant introductions and generic responses.
- Answer the actual question directly.
"""
        }

        chat_messages = [system_prompt] + messages

        try:
            upstream = requests.post(
                f"{VLLM_BASE_URL}/v1/chat/completions",
                json={
                    **payload,
                    "messages": chat_messages,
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

    @app.post("/v1/chat/completions")
    def chat_completions(self, payload: dict, request: Request):
        verify_api_key(request)
        return self._chat_response(payload)

    @app.post("/chat")
    def public_chat(self, payload: dict, request: Request):
        # In-memory per-client limit: 10 requests per 60 seconds.
        client_ip = request.client.host if request.client else "unknown"
        now = time.monotonic()

        with self.rate_limit_lock:
            requests_for_client = self.rate_limits[client_ip]

            while requests_for_client and now - requests_for_client[0] > 60:
                requests_for_client.popleft()

            if len(requests_for_client) >= 10:
                raise HTTPException(429, "Rate limit exceeded. Try again later.")

            requests_for_client.append(now)

        return self._chat_response(payload)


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
