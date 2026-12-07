# Optimization 1: max-num-seqs = 2

## Configuration
- Model: Qwen2.5-0.5B-Instruct
- Runtime: vLLM 0.34.0 CPU
- Worker: worker-3
- CPU limit: 5
- Memory limit: 12Gi
- max-num-seqs: 2
- max-num-batched-tokens: 128

## Results

| Metric | C=1 | C=2 | C=3 |
|---|---:|---:|---:|
| Success | 10 | 10 | 10 |
| Errors | 0 | 0 | 0 |
| Duration (s) | 78.681 | 39.292 | 35.655 |
| Average Latency (s) | 7.868 | 7.850 | 10.064 |
| Median (s) | 4.384 | 7.239 | 8.068 |
| P95 (s) | 39.014 | 10.314 | 14.329 |
| Throughput (req/s) | 0.127 | 0.255 | 0.280 |

## Baseline Comparison

| Concurrency | Baseline | Optimized |
|---|---:|---:|
| 1 | 0.229 | 0.127 |
| 2 | 0.229 | 0.255 |
| 3 | 0.230 | 0.280 |

## Conclusion

At concurrency 2 and 3, throughput improved.
Concurrency 2 also showed lower average latency.

Concurrency 1 showed an anomalous long-running request.
More repeated tests with warm-up are required before
declaring the optimization statistically conclusive.

Current preferred interactive setting: concurrency 2.
