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

## Authentication Responses

| Condition | HTTP |
|---|---:|
| Valid key | 200 |
| Invalid key | 401 |
| Missing key | 401 |

## Performance

- Observed response time: 11.08 seconds
- Tested output limit: 128 tokens
- CDN timeout constraint: 30 seconds

## Model Configuration

- Inference: CPU
- Context window: 1024 tokens
- Maximum output: 128 tokens

Responses may be truncated when finish_reason is length.

## Security

- Never commit API keys.
- Provide judge credentials separately.
- Use HTTPS for all requests.
