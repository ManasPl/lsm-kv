# Crash test results

`python -m bench.crash --rounds 30`: 8 clients writing, the server killed with SIGKILL at a random moment (0.3–1.2 s into each round), restarted, and every acknowledged write read back. 50 KB memtable, so kills also land during flushes and compactions.

| fsync mode | Kills | Writes acknowledged | Reads checked after restarts | Acknowledged writes lost | Restart time (median / max) |
| --- | ---: | ---: | ---: | ---: | --- |
| always | 30 | 7,595 | 115,295 | **0** | 0.07 s / 0.09 s |
| group | 30 | 28,793 | 439,014 | **0** | 0.07 s / 0.08 s |
| never | 30 | 1,132,290 | 17,027,530 | **0** | 0.06 s / 0.07 s |

`never` survives these kills too: a killed process's data is still in the OS page cache. Only a power failure or OS crash would show the difference, and this test can't cause one.
