# AIOps Judge API

## Endpoint

Base URL:
https://chat.mojiweb.ir/v1

Chat Completions:
POST /chat/completions

## Authentication

Authorization: Bearer <JUDGE_API_KEY>

A dedicated API key is required.

## Model

Qwen/Qwen2.5-0.5B-Instruct

## Request

```json
{
  "model": "Qwen/Qwen2.5-0.5B-Instruct",
  "messages": [
    {
      "role": "user",
      "content": "Explain Kubernetes architecture."
    }
  ],
  "max_tokens": 128,
  "stream": false
}
