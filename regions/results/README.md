# Simulated regions on one computer

Each cell gives on-time answers / visitors, then p99 time to answer or give up. Columns group visitors by home. See the [method](../README.md).

## Site A stops at 11 seconds and returns at 18

| Case | Mode | All | A | B | C |
| --- | --- | --- | --- | --- | --- |
| full | instant | 2909/3115 (93.4%) · 501.1 ms | 1211/1338 (90.5%) · 501.2 ms | 834/902 (92.5%) · 501.0 ms | 864/875 (98.7%) · 500.3 ms |
| full | gradual | 2887/3115 (92.7%) · 292.1 ms | 1110/1338 (83.0%) · 341.8 ms | 902/902 (100.0%) · 202.9 ms | 875/875 (100.0%) · 209.6 ms |
| outage | instant | 700/893 (78.4%) · 501.5 ms | 276/393 (70.2%) · 502.1 ms | 182/247 (73.7%) · 501.4 ms | 242/253 (95.7%) · 501.1 ms |
| outage | gradual | 702/893 (78.6%) · 204.6 ms | 202/393 (51.4%) · 194.7 ms | 247/247 (100.0%) · 205.3 ms | 253/253 (100.0%) · 208.1 ms |
| recovery | instant | 811/818 (99.1%) · 303.7 ms | 332/336 (98.8%) · 328.2 ms | 255/258 (98.8%) · 280.0 ms | 224/224 (100.0%) · 173.4 ms |
| recovery | gradual | 787/818 (96.2%) · 217.4 ms | 305/336 (90.8%) · 226.5 ms | 258/258 (100.0%) · 220.5 ms | 224/224 (100.0%) · 211.0 ms |
