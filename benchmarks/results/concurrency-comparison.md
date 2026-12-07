# AIOps Inference Concurrency Benchmark

## Environment
- Model: Qwen/Qwen2.5-0.5B-Instruct
- vLLM: 0.34.0 CPU
- Worker: worker-3
- Hardware: 6 vCPU / 16 GB RAM
- Max output tokens: 48
- Requests per test: 10

## Results

| Metric | C=1 | C=2 | C=3 |
|---|---:|---:|---:|
| Successful Requests | 10 | 10 | 10 |
| Failed Requests | 0 | 0 | 0 |
| Total Duration (s) | 43.748 | 43.750 | 43.562 |
| Average Latency (s) | 4.375 | 8.322 | 11.730 |
| Median Latency (s) | 4.373 | 8.760 | 13.004 |
| P95 Latency (s) | 4.476 | 8.848 | 13.221 |
| Throughput (req/s) | 0.229 | 0.229 | 0.230 |

## Analysis

- Concurrency 1 provides the lowest request latency.
- Concurrency 2 does not provide meaningful throughput improvement.
- Concurrency 3 increases latency substantially.
- No failed requests were observed.

## Initial Conclusion

Concurrency 1 is the preferred configuration for latency-sensitive
workloads in the current CPU-only environment.

Increasing concurrency did not meaningfully increase throughput.

P95 values are preliminary estimates based on only 10 samples.

Further testing is required to identify CPU, memory and inference
engine bottlenecks before optimization.
