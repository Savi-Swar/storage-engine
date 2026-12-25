| Offload run | CPU | C | B | R: B median | R: C median | R: C/B per round | S: C/B per round | B spread (R, S) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 51644791956 | AMD EPYC 7763 64-Core Processor | batched insert | main | 319,507 | 405,676 | 1.273, 1.280, 1.199, 1.267 | 1.021, 1.003, 0.973, 1.004 | 9.4%, 2.2% |
| 51644817285 | INTEL(R) XEON(R) PLATINUM 8573C | batched insert | main | 329,778 | 406,312 | 1.216, 1.194, 1.244, 1.224 | 1.012, 0.982, 1.059, 1.052 | 4.3%, 3.0% |
| 51647631885 | Intel(R) Xeon(R) 6975P-C | WAL helper thread | batched insert | 578,133 | 618,882 | 1.101, 1.085, 1.057, 1.057 | 1.035, 1.014, 1.006, 1.015 | 4.5%, 2.2% |
| 51647655264 | Intel(R) Xeon(R) 6973P-C | WAL helper thread | batched insert | 473,753 | 474,062 | 1.017, 0.935, 1.051, 0.990 | 1.180, 1.069, 0.996, 1.089 | 5.2%, 13.1% |
| 51647678032 | AMD EPYC 9V74 80-Core Processor | WAL helper thread | batched insert | 416,455 | 449,811 | 1.091, 1.125, 1.045, 1.070 | 0.943, 0.948, 0.953, 0.951 | 2.2%, 4.9% |
| 51652545803 | INTEL(R) XEON(R) PLATINUM 8573C | leader keeps the lock | batched insert | 379,161 | 380,536 | 1.034, 0.992, 0.968, 1.012 | 1.157, 1.039, 1.103, 1.128 | 2.1%, 6.1% |
| 51652566881 | Intel(R) Xeon(R) 6975P-C | leader keeps the lock | batched insert | 525,874 | 513,949 | 1.018, 0.973, 0.988, 0.920 | 1.132, 1.129, 1.141, 1.116 | 8.6%, 4.4% |
| 51653023460 | INTEL(R) XEON(R) PLATINUM 8573C | leader keeps the lock | batched insert | 464,940 | 460,318 | 1.039, 0.923, 1.037, 1.006 | 1.172, 1.136, 1.095, 1.053 | 15.4%, 11.9% |
| 51655302636 | INTEL(R) XEON(R) PLATINUM 8573C | leader keeps it with 4 queued | batched insert | 437,324 | 445,980 | 1.094, 0.974, 1.052, 0.963 | 1.051, 0.943, 1.035, 0.997 | 9.0%, 5.8% |
| 51655481073 | Intel(R) Xeon(R) 6975P-C | leader keeps it with 4 queued | batched insert | 579,926 | 574,374 | 1.042, 0.973, 0.993, 0.980 | 0.967, 1.002, 0.984, 0.973 | 5.7%, 3.1% |
| 51659070035 | AMD EPYC 9V74 80-Core Processor | insert hints | batched insert | 383,375 | 401,866 | 1.049, 1.063, 1.035, 1.051 | 1.018, 1.019, 1.021, 1.085 | 1.4%, 5.5% |
| 51659846450 | AMD EPYC 7763 64-Core Processor | insert hints | batched insert | 393,114 | 415,705 | 1.077, 1.056, 1.028, 1.065 | 1.054, 1.056, 1.041, 1.033 | 1.9%, 2.2% |

| Offload run | Build | Lock held per write, µs | of it memtable | of it WAL write | Writes per group | Lock held, share of the run | CPUs busy | Client CPU per write, µs | Background CPU per write, µs |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 51644791956 | main | 2.28 | 1.57 | 0.65 to 0.66 | 4.52 to 4.53 | 76 to 77% | 3.79 to 3.86 | 9.34 to 9.46 | 2.00 to 2.01 |
| 51644791956 | batched insert | 1.76 to 1.79 | 1.05 to 1.08 | 0.65 to 0.66 | 4.50 to 4.56 | 71% | 3.82 to 3.84 | 7.52 to 7.64 | 2.00 to 2.01 |
| 51644817285 | main | 2.62 to 2.63 | 1.77 to 1.79 | 0.73 to 0.75 | 4.40 to 4.44 | 83 to 84% | 3.53 to 3.57 | 9.54 to 9.71 | 1.50 to 1.53 |
| 51644817285 | batched insert | 1.94 | 1.15 | 0.68 | 4.48 to 4.49 | 79% | 3.53 to 3.55 | 7.40 to 7.41 | 1.25 to 1.26 |
| 51647631885 | batched insert | 1.44 to 1.51 | 0.91 to 1.01 | 0.40 to 0.41 | 4.29 to 4.34 | 78 to 79% | 3.71 to 3.72 | 5.65 to 5.83 | 1.23 to 1.31 |
| 51647631885 | WAL helper thread | 1.30 to 1.35 | 0.91 to 0.97 | 0.18 | 4.30 to 4.40 | 76% | 3.70 to 3.71 | 5.17 to 5.33 | 1.16 to 1.22 |
| 51647655264 | batched insert | 1.82 to 1.84 | 0.86 to 0.87 | 0.66 to 0.69 | 4.45 to 4.46 | 81% | 2.93 to 2.97 | 5.59 | 1.06 |
| 51647655264 | WAL helper thread | 1.69 to 1.71 | 0.86 to 0.91 | 0.17 to 0.18 | 4.51 to 4.52 | 80 to 81% | 2.96 to 3.03 | 5.29 | 1.02 to 1.05 |
| 51647678032 | batched insert | 1.72 to 1.76 | 0.96 to 0.97 | 0.70 to 0.73 | 4.49 to 4.54 | 73% | 3.60 to 3.63 | 7.21 to 7.41 | 1.30 to 1.34 |
| 51647678032 | WAL helper thread | 1.55 to 1.64 | 0.91 to 0.96 | 0.21 to 0.24 | 4.56 to 4.59 | 71% | 3.51 | 6.48 to 6.86 | 1.21 to 1.29 |
| 51652545803 | batched insert | 2.05 to 2.06 | 1.31 to 1.34 | 0.60 to 0.63 | 4.42 to 4.49 | 79% | 3.62 to 3.68 | 8.11 to 8.19 | 1.30 to 1.32 |
| 51652545803 | leader keeps the lock | 2.50 to 2.63 | 1.54 to 1.61 | 0.74 to 0.80 | 2.65 to 2.67 | 91 to 92% | 3.64 to 3.70 | 8.75 to 8.98 | 1.39 to 1.44 |
| 51652566881 | batched insert | 1.46 to 1.48 | 0.96 to 0.97 | 0.39 to 0.40 | 4.28 to 4.31 | 78% | 3.71 to 3.72 | 5.69 to 5.75 | 1.27 |
| 51652566881 | leader keeps the lock | 1.78 to 1.80 | 1.10 to 1.13 | 0.47 to 0.48 | 2.62 | 90% | 3.77 to 3.79 | 6.19 to 6.31 | 1.27 to 1.28 |
| 51653023460 | batched insert | 1.72 to 1.73 | 0.94 to 0.96 | 0.60 to 0.62 | 4.47 to 4.49 | 79% | 3.35 to 3.41 | 6.22 to 6.31 | 1.06 |
| 51653023460 | leader keeps the lock | 2.06 to 2.07 | 1.07 to 1.08 | 0.77 to 0.79 | 2.65 to 2.68 | 91% | 3.40 | 6.61 | 1.04 to 1.09 |
| 51655302636 | batched insert | 1.73 to 1.84 | 1.04 | 0.58 to 0.68 | 4.48 to 4.50 | 78 to 79% | 3.46 to 3.63 | 6.87 to 6.94 | 1.15 |
| 51655302636 | leader keeps it with 4 queued | 1.92 to 1.95 | 1.05 to 1.06 | 0.70 to 0.76 | 4.04 to 4.07 | 80% | 3.37 to 3.45 | 7.00 to 7.07 | 1.16 to 1.19 |
| 51655481073 | batched insert | 1.33 to 1.35 | 0.82 to 0.85 | 0.40 to 0.41 | 4.34 | 78% | 3.76 | 5.39 to 5.43 | 1.03 to 1.09 |
| 51655481073 | leader keeps it with 4 queued | 1.38 to 1.40 | 0.84 to 0.85 | 0.41 | 3.87 to 3.90 | 79% | 3.76 | 5.47 to 5.55 | 1.08 to 1.11 |
| 51659070035 | batched insert | 1.87 to 1.93 | 1.13 to 1.18 | 0.69 | 4.47 to 4.48 | 71 to 72% | 3.85 to 3.86 | 8.09 to 8.27 | 2.09 to 2.11 |
| 51659070035 | insert hints | 1.09 | 0.34 | 0.69 | 4.34 to 4.37 | 44% | 3.86 to 3.87 | 7.46 to 7.57 | 2.06 to 2.09 |
| 51659846450 | batched insert | 1.83 to 1.85 | 1.09 to 1.13 | 0.67 to 0.68 | 4.38 to 4.48 | 71% | 3.75 | 7.71 to 7.72 | 2.00 to 2.06 |
| 51659846450 | insert hints | 1.09 to 1.10 | 0.35 to 0.36 | 0.68 to 0.69 | 4.35 to 4.37 | 45% | 3.78 to 3.79 | 7.17 to 7.18 | 2.07 |

| Offload run | C | R: CPU per write, C/B per round |
| --- | --- | --- |
| 51644791956 | batched insert | 0.777, 0.788, 0.847, 0.801 |
| 51644817285 | batched insert | 0.773, 0.786, 0.787, 0.775 |
| 51647631885 | WAL helper thread | 0.912, 0.916, 0.943, 0.937 |
| 51647655264 | WAL helper thread | 0.929, 0.963, 0.974, 0.935 |
| 51647678032 | WAL helper thread | 0.984, 0.920, 0.958, 0.926 |
| 51652545803 | leader keeps the lock | 1.030, 1.047, 1.065, 1.026 |
| 51652566881 | leader keeps the lock | 1.013, 1.027, 1.023, 1.082 |
| 51653023460 | leader keeps the lock | 1.018, 1.021, 1.013, 1.012 |
| 51655302636 | leader keeps it with 4 queued | 1.010, 1.011, 1.009, 1.014 |
| 51655481073 | leader keeps it with 4 queued | 0.982, 1.028, 1.014, 1.025 |
| 51659070035 | insert hints | 0.947, 0.938, 0.964, 0.951 |
| 51659846450 | insert hints | 0.927, 0.925, 0.959, 0.949 |
