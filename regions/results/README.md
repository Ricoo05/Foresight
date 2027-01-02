# Simulated regions on one computer

Each cell gives on-time answers / visitors, then p99 time to answer or give up. Columns group visitors by home. See the [method](../README.md).

## Site A stops at 11 seconds and returns at 18

| Case | Mode | All | A | B | C |
| --- | --- | --- | --- | --- | --- |
| full | instant | 2928/3115 (94.0%) · 501.0 ms | 1218/1338 (91.0%) · 501.1 ms | 845/902 (93.7%) · 501.1 ms | 865/875 (98.9%) · 500.1 ms |
| full | gradual | 2884/3115 (92.6%) · 293.0 ms | 1107/1338 (82.7%) · 349.4 ms | 902/902 (100.0%) · 207.8 ms | 875/875 (100.0%) · 209.6 ms |
| outage | instant | 719/893 (80.5%) · 501.6 ms | 283/393 (72.0%) · 501.6 ms | 193/247 (78.1%) · 501.6 ms | 243/253 (96.0%) · 500.9 ms |
| outage | gradual | 699/893 (78.3%) · 199.9 ms | 199/393 (50.6%) · 191.9 ms | 247/247 (100.0%) · 204.9 ms | 253/253 (100.0%) · 205.7 ms |
| recovery | instant | 811/818 (99.1%) · 305.5 ms | 332/336 (98.8%) · 326.2 ms | 255/258 (98.8%) · 280.1 ms | 224/224 (100.0%) · 171.3 ms |
| recovery | gradual | 787/818 (96.2%) · 216.7 ms | 305/336 (90.8%) · 216.7 ms | 258/258 (100.0%) · 224.4 ms | 224/224 (100.0%) · 193.4 ms |
