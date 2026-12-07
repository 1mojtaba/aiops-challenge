# AIOps Inference Benchmark - Baseline

## Environment
- Model: Qwen/Qwen2.5-0.5B-Instruct
- Runtime: vLLM 0.34.0 CPU
- Orchestration: Kubernetes + KubeRay + Ray Serve
- Inference Node: worker-3
- Worker-3 Capacity: 6 vCPU / 16 GB RAM
- API: POST /generate

## Test Configuration
- Total Requests: 10
- Concurrency: 2
- Max New Tokens: 48
- Prompt Type: Randomized topic prompts
- Test Date: 2026-12-07

## Results

| Metric | Value |
|---|---:|
| Successful Requests | 10 |
| Failed Requests | 0 |
| Success Rate | 100% |
| Total Duration | 44.588 s |
| Average Latency | 8.455 s |
| Median Latency | 8.785 s |
| Minimum Latency | 4.541 s |
| Maximum Latency | 9.463 s |
| Throughput | 0.224 req/s |

## Notes
- All requests completed successfully.
- No application-level errors were observed.
- Results represent end-to-end API latency.
- This is an initial baseline, not a production capacity benchmark.
- TTFT and token throughput must be evaluated separately
  using vLLM Prometheus metrics.
