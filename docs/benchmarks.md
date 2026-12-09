# kosut compared with similar libraries

Measured on 2026-12-10, kosut 1.0.2 against the libraries a Python program would otherwise use to run work from
asyncio in other processes. Every cell is a measurement; nothing here comes from documentation.

**Setup.** 4 workers for every library. Windows 11 with CPython 3.14.7 on a 32-thread desktop that was busy with
other work. Linux: Docker Desktop's VM on the same machine (`ghcr.io/astral-sh/uv:bookworm-slim`, CPython 3.14.3,
`--init`), where thread wakeups and syscalls cost more than on bare metal, so the two OS columns are not a Windows
against Linux comparison. Versions: pebble 5.2.3, loky 3.7.0, anyio 4.16.0, aiomultiprocess 0.9.1, mpire 2.10.2,
trio-parallel 1.3.0; `ProcessPoolExecutor` driven through `loop.run_in_executor` is the stdlib baseline and
`asyncio.to_thread` the thread baseline. Each library ran with its own default start method and its own idiom
(pebble's `future.cancel()` and `timeout=`, mpire's `apply_async` callbacks and `task_timeout=`, trio-parallel under
trio with `kill_on_cancel=True`, aiomultiprocess with the job wrapped in a coroutine). loky ran without psutil.

**Method.** One fresh process per library, scenario and run, each bounded by an outer time limit, libraries in a
different order each run. Performance: 5 runs; behaviour: 2 runs (they agreed in every cell). A cell is the median
with [min-max]. A process counts as alive by a handle opened while it lived (Windows) or `/proc/<pid>/stat`
(Linux). In scenario 12 `asyncio.to_thread` is the control: a job with no library around it, whose child outlives
the killed caller on both systems.

**Names.** `kosut` is `kosut.pool`, `kosut_process` is `kosut.process`, `ppe` is `ProcessPoolExecutor`,
`anyio_cancellable` is anyio with `cancellable=True`. The kosut rows of scenarios 7 and 9 are from kosut 1.0.2;
the other kosut rows were measured on the same code without 1.0.2's spare worker, which changes only what happens
after a worker dies.

### 1 cold start (win, n=5)

| library | first result s | import s | start |
|---|---|---|---|
| kosut | 0.257 [0.244-0.27] | 0.0087 [0.0085-0.0093] | spawn |
| kosut_process | 0.261 [0.23-0.271] | 0.0089 [0.0085-0.0096] | spawn |
| ppe | 0.256 [0.237-0.263] | 0 [0-0] | spawn |
| to_thread | 0.0045 [0.0043-0.0048] | 0 [0-0] | thread |
| pebble | 0.299 [0.288-0.313] | 0.0663 [0.0624-0.0721] | spawn |
| loky | 0.284 [0.278-0.293] | 0.0761 [0.0735-0.0802] | loky |
| anyio | 0.341 [0.332-0.35] | 0.0915 [0.0886-0.0932] | subprocess |
| anyio_cancellable | 0.329 [0.317-0.345] | 0.0909 [0.0867-0.0916] | subprocess |
| aiomultiprocess | 0.614 [0.586-0.619] | 0.0589 [0.0554-0.0622] | spawn |
| mpire | 0.56 [0.541-0.567] | 0.266 [0.262-0.288] | spawn |
| trio_parallel | 0.304 [0.294-0.31] | 0.1 [0.095-0.108] | spawn |

### 1 cold start (linux, n=5)

| library | first result s | import s | start |
|---|---|---|---|
| kosut | 0.0605 [0.0583-0.0704] | 0.0009 [0.0008-0.0073] | spawn |
| kosut_process | 0.058 [0.057-0.0677] | 0.0009 [0.0008-0.001] | spawn |
| ppe | 0.0662 [0.065-0.0812] | 0 [0-0] | forkserver |
| to_thread | 0.001 [0.0008-0.0022] | 0 [0-0] | thread |
| pebble | 0.0747 [0.0687-0.0807] | 0.013 [0.0124-0.0243] | forkserver |
| loky | 0.0541 [0.0516-0.0601] | 0.014 [0.0132-0.0225] | loky |
| anyio | 0.0722 [0.0651-0.0791] | 0.0139 [0.013-0.0203] | subprocess |
| anyio_cancellable | 0.0685 [0.0668-0.0798] | 0.0134 [0.0129-0.016] | subprocess |
| aiomultiprocess | 0.141 [0.136-0.151] | 0.0129 [0.0118-0.0154] | spawn |
| mpire | 0.0138 [0.0125-0.0146] | 0.0344 [0.0302-0.0538] | fork |
| trio_parallel | 0.066 [0.0648-0.073] | 0.009 [0.0078-0.0136] | spawn |

### 2 round trip (win, n=5)

| library | median us | p95 us | p99 us |
|---|---|---|---|
| kosut | 87 [85-103] | 220 [189-242] | 285 [264-326] |
| kosut_process | 241532 [236974-254191] | 263579 [244390-273624] | 263579 [244390-273624] |
| ppe | 273 [211-316] | 464 [409-556] | 567 [515-684] |
| to_thread | 57 [49-69] | 151 [127-180] | 210 [177-250] |
| pebble | 240 [228-246] | 406 [365-412] | 504 [455-517] |
| loky | 360 [332-383] | 598 [562-633] | 711 [663-753] |
| anyio | 71 [52-97] | 201 [154-216] | 258 [230-273] |
| anyio_cancellable | 53 [52-70] | 155 [136-202] | 234 [225-255] |
| aiomultiprocess | 46751 [46715-46782] | 47875 [47796-47962] | 48372 [48271-48382] |
| mpire | 218 [192-267] | 401 [336-483] | 489 [427-589] |
| trio_parallel | 68 [60-140] | 215 [205-275] | 283 [269-328] |

### 2 round trip (linux, n=5)

| library | median us | p95 us | p99 us |
|---|---|---|---|
| kosut | 259 [246-298] | 415 [305-469] | 498 [339-582] |
| kosut_process | 61505 [55987-62158] | 72338 [59784-74137] | 72338 [59784-74137] |
| ppe | 392 [365-424] | 692 [637-713] | 820 [741-835] |
| to_thread | 107 [103-122] | 229 [227-266] | 297 [274-341] |
| pebble | 376 [352-435] | 598 [543-642] | 726 [640-780] |
| loky | 439 [390-546] | 745 [669-869] | 861 [803-1011] |
| anyio | 156 [135-223] | 295 [274-395] | 372 [364-460] |
| anyio_cancellable | 168 [132-213] | 299 [252-375] | 381 [310-440] |
| aiomultiprocess | 10450 [10414-10514] | 10649 [10600-10731] | 10794 [10714-15800] |
| mpire | 351 [320-384] | 661 [394-707] | 754 [456-808] |
| trio_parallel | 158 [156-188] | 286 [207-353] | 381 [240-432] |

### 3 20000 gathered (win, n=5)

| library | s | jobs/s | worst lag ms | idle lag ms |
|---|---|---|---|---|
| kosut | 2.98 [2.55-3.15] | 6716 [6351-7835] | 22 [17-29] | 7 [6-15] |
| kosut_process | n/a | n/a | n/a | n/a |
| ppe | 6.85 [5.83-7.43] | 2920 [2693-3428] | 12 [6-15] | 9 [6-14] |
| to_thread | 0.808 [0.756-0.865] | 24752 [23116-26470] | 398 [360-419] | 11 [7-15] |
| pebble | 4.22 [4.1-4.65] | 4743 [4297-4875] | 1 [0-1] | 6 [6-7] |
| loky | 7.26 [6.57-7.58] | 2755 [2640-3046] | 7 [7-7] | 6 [6-14] |
| anyio | 1.21 [1.14-1.28] | 16558 [15651-17560] | 271 [251-303] | 8 [6-12] |
| anyio_cancellable | 1.18 [1.14-1.19] | 16953 [16778-17496] | 260 [244-263] | 7 [6-7] |
| aiomultiprocess | 1.61 [1.54-1.66] | 12435 [12069-12962] | 570 [366-711] | 7 [6-7] |
| mpire | 3.03 [2.93-3.11] | 6605 [6430-6823] | 2 [1-3] | 7 [6-13] |
| trio_parallel | 1.36 [1.28-1.42] | 14713 [14062-15620] | 0 [0-378] | 6 [6-11] |

### 3 20000 gathered (linux, n=5)

| library | s | jobs/s | worst lag ms | idle lag ms |
|---|---|---|---|---|
| kosut | 6.78 [6.56-7.14] | 2951 [2800-3048] | 15 [14-18] | 0 [0-0] |
| kosut_process | n/a | n/a | n/a | n/a |
| ppe | 5.77 [5.57-6.31] | 3469 [3170-3591] | 3 [2-3] | 0 [0-0] |
| to_thread | 1.33 [1.32-1.4] | 14986 [14311-15183] | 208 [201-260] | 0 [0-0] |
| pebble | 4.1 [4-4.42] | 4878 [4527-5005] | 3 [2-4] | 0 [0-0] |
| loky | 5.38 [5.17-5.82] | 3717 [3436-3867] | 3 [3-4] | 0 [0-0] |
| anyio | 1.66 [1.61-1.75] | 12026 [11439-12449] | 192 [173-230] | 0 [0-0] |
| anyio_cancellable | 1.64 [1.6-1.65] | 12188 [12137-12528] | 182 [177-196] | 0 [0-0] |
| aiomultiprocess | 1.37 [1.35-1.51] | 14567 [13270-14857] | 220 [180-275] | 1 [0-1] |
| mpire | 4.83 [4.58-5.41] | 4140 [3697-4368] | 4 [3-6] | 0 [0-0] |
| trio_parallel | 2.13 [2.07-2.25] | 9382 [8881-9660] | 0 [0-0] | 0 [0-1] |

### 4 map 200000 (win, n=5)

| library | s | worst lag ms | chunking |
|---|---|---|---|
| kosut | 0.023 [0.023-0.028] | 1 [0-2] | auto |
| kosut_process | n/a | n/a | n/a |
| ppe | 0.053 [0.051-0.055] | 9 [8-14] | chunksize given |
| to_thread | 0.012 [0.012-0.013] | 2 [0-2] | none (threads) |
| pebble | 0.193 [0.178-0.204] | 172 [156-181] | chunksize given |
| loky | 0.06 [0.052-0.064] | 10 [6-16] | chunksize given |
| anyio | 0.024 [0.022-0.025] | 2 [1-4] | hand-chunked gather |
| anyio_cancellable | 0.021 [0.02-0.026] | 0 [0-0] | hand-chunked gather |
| aiomultiprocess | 8.56 [6.98-8.86] | 44 [40-78] | none (one task per item) |
| mpire | 2.73 [2.5-2.85] | 15 [12-18] | auto |
| trio_parallel | 0.022 [0.019-0.024] | 0 [0-1] | hand-chunked nursery |

### 4 map 200000 (linux, n=5)

| library | s | worst lag ms | chunking |
|---|---|---|---|
| kosut | 0.04 [0.038-0.046] | 1 [1-3] | auto |
| kosut_process | n/a | n/a | n/a |
| ppe | 0.066 [0.064-0.07] | 1 [0-18] | chunksize given |
| to_thread | 0.011 [0.01-0.011] | 1 [0-1] | none (threads) |
| pebble | 0.179 [0.174-0.182] | 164 [144-171] | chunksize given |
| loky | 0.068 [0.066-0.069] | 1 [1-18] | chunksize given |
| anyio | 0.023 [0.022-0.024] | 1 [1-3] | hand-chunked gather |
| anyio_cancellable | 0.023 [0.022-0.024] | 1 [0-2] | hand-chunked gather |
| aiomultiprocess | 11.4 [11.1-12.3] | 110 [72-151] | none (one task per item) |
| mpire | 0.59 [0.579-0.726] | 8 [5-13] | auto |
| trio_parallel | 0.025 [0.023-0.029] | 0 [0-1] | hand-chunked nursery |

### 5 1 MB in and out (win, n=5)

| library | median ms | 16 at once s | worst lag ms |
|---|---|---|---|
| kosut | 2.5 [2.34-2.67] | 0.021 [0.02-0.022] | 0 [0-2] |
| kosut_process | 268 [246-274] | 0.55 [0.514-0.567] | 7 [6-15] |
| ppe | 2.53 [2.49-2.95] | 0.023 [0.022-0.029] | 1 [1-1] |
| to_thread | 0.067 [0.06-0.11] | 0.001 [0.001-0.001] | 0 [0-0] |
| pebble | 2.59 [2.45-2.61] | 0.024 [0.022-0.027] | 1 [0-1] |
| loky | 2.73 [2.58-2.78] | 0.024 [0.024-0.026] | 1 [0-1] |
| anyio | 3.32 [3.04-3.53] | 0.038 [0.037-0.04] | 3 [2-4] |
| anyio_cancellable | 3.19 [2.76-3.66] | 0.037 [0.037-0.045] | 2 [1-3] |
| aiomultiprocess | 46.6 [46.3-46.8] | 0.14 [0.124-0.186] | 8 [8-21] |
| mpire | 2.67 [2.58-2.87] | 0.022 [0.021-0.025] | 0 [0-2] |
| trio_parallel | 1.94 [1.77-2.18] | 0.017 [0.016-0.02] | 1 [1-2] |

### 5 1 MB in and out (linux, n=5)

| library | median ms | 16 at once s | worst lag ms |
|---|---|---|---|
| kosut | 2.96 [2.73-3.29] | 0.031 [0.03-0.033] | 1 [1-2] |
| kosut_process | 60.9 [60.1-65.7] | 0.132 [0.128-0.164] | 44 [34-48] |
| ppe | 4.41 [4.14-5.14] | 0.042 [0.038-0.051] | 1 [1-2] |
| to_thread | 0.104 [0.102-0.115] | 0.002 [0.001-0.002] | 0 [0-0] |
| pebble | 3.63 [3.3-4.02] | 0.052 [0.048-0.054] | 1 [0-1] |
| loky | 4.54 [4.26-5.16] | 0.043 [0.039-0.047] | 1 [0-1] |
| anyio | 4.72 [4.18-5.07] | 0.056 [0.054-0.059] | 2 [1-2] |
| anyio_cancellable | 5.09 [4.37-5.28] | 0.056 [0.051-0.059] | 2 [1-3] |
| aiomultiprocess | 12.4 [12.4-12.5] | 0.065 [0.057-0.082] | 29 [25-31] |
| mpire | 4.6 [4.16-4.74] | 0.041 [0.037-0.045] | 1 [1-1] |
| trio_parallel | 5.63 [5.14-6.58] | 0.06 [0.056-0.061] | 1 [1-2] |

### 6 loop lag under 4 CPU jobs (win, n=5)

| library | worst lag ms | idle lag ms | wall s |
|---|---|---|---|
| kosut | 6.6 [6.5-6.7] | 6.6 [6.2-15.2] | 2 [2-2] |
| kosut_process | 6.6 [6.6-8.4] | 12.7 [6.4-15.8] | 2.29 [2.28-2.32] |
| ppe | 6.7 [6.6-7.1] | 8.6 [6.2-14.8] | 2 [2-2] |
| to_thread | 195.2 [193.4-257.0] | 6.5 [6.3-14.5] | 2.11 [2.08-2.2] |
| pebble | 6.7 [6.6-7.0] | 6.3 [6.2-6.8] | 2 [2-2] |
| loky | 6.6 [6.6-6.7] | 6.4 [6.1-6.8] | 2 [2-2] |
| anyio | 6.6 [6.5-6.7] | 6.6 [6.2-15.3] | 2 [2-2] |
| anyio_cancellable | 6.6 [6.6-6.6] | 6.2 [6.1-9.7] | 2 [2-2] |
| aiomultiprocess | 6.9 [6.8-7.0] | 6.2 [6.0-6.4] | 8.04 [4.04-8.04] |
| mpire | 6.6 [6.6-6.6] | 9.6 [6.1-12.5] | 2 [2-2] |
| trio_parallel | 6.6 [6.5-6.7] | 9.3 [6.4-14.6] | 2 [2-2] |

### 6 loop lag under 4 CPU jobs (linux, n=5)

| library | worst lag ms | idle lag ms | wall s |
|---|---|---|---|
| kosut | 0.6 [0.5-0.9] | 0.3 [0.2-0.3] | 2 [2-2] |
| kosut_process | 1.0 [0.7-1.2] | 0.3 [0.2-0.5] | 2.06 [2.06-2.07] |
| ppe | 0.3 [0.2-0.3] | 0.2 [0.2-0.4] | 2 [2-2] |
| to_thread | 242.7 [206.1-281.3] | 0.2 [0.2-0.3] | 2.09 [2.06-2.27] |
| pebble | 0.3 [0.2-0.4] | 0.3 [0.2-0.3] | 2 [2-2] |
| loky | 0.3 [0.3-0.3] | 0.3 [0.2-0.3] | 2 [2-2] |
| anyio | 0.5 [0.4-0.6] | 0.2 [0.2-0.3] | 2 [2-2] |
| anyio_cancellable | 0.5 [0.5-0.8] | 0.3 [0.2-0.3] | 2 [2-2] |
| aiomultiprocess | 0.9 [0.8-1.0] | 0.5 [0.5-0.6] | 6.01 [6.01-8.02] |
| mpire | 0.3 [0.2-1.4] | 0.3 [0.2-0.3] | 2 [2-2] |
| trio_parallel | 0.6 [0.4-0.9] | 0.3 [0.3-0.4] | 2 [2-2] |

### 14 tiny requests beside 2 big jobs (win, n=5)

| library | median ms | p99 ms | max ms | requests |
|---|---|---|---|---|
| kosut | 0.121 [0.107-0.138] | 0.353 [0.337-0.377] | 2.24 [1.76-7.1] | 17461 [16272-19742] |
| kosut_process | n/a | n/a | n/a | n/a |
| ppe | 0.328 [0.289-0.401] | 0.683 [0.637-0.694] | 0.899 [0.886-1] | 7145 [6204-7959] |
| to_thread | 116 [93.8-124] | 188 [170-222] | 217 [175-266] | 22 [20-22] |
| pebble | 0.277 [0.242-0.295] | 0.59 [0.557-0.592] | 0.996 [0.928-1.25] | 8310 [7989-9229] |
| loky | 0.433 [0.334-0.447] | 0.805 [0.603-0.837] | 1.25 [0.983-2.96] | 5474 [5386-7378] |
| anyio | 0.067 [0.065-0.08] | 0.264 [0.255-0.273] | 0.471 [0.444-0.668] | 27548 [24562-29189] |
| anyio_cancellable | 0.068 [0.06-0.076] | 0.262 [0.251-0.266] | 0.482 [0.417-0.64] | 27244 [25648-30867] |
| aiomultiprocess | 46.8 [46.5-47.3] | 48.2 [47.8-48.7] | 48.3 [48-49.1] | 54 [53-54] |
| mpire | 0.276 [0.256-0.294] | 0.592 [0.554-0.641] | 1.06 [0.917-1.33] | 8239 [7792-8979] |
| trio_parallel | 0.095 [0.073-0.111] | 0.32 [0.29-0.332] | 0.807 [0.67-1.09] | 21221 [19455-24590] |

### 14 tiny requests beside 2 big jobs (linux, n=5)

| library | median ms | p99 ms | max ms | requests |
|---|---|---|---|---|
| kosut | 0.312 [0.305-0.327] | 0.608 [0.598-0.632] | 2.71 [2.47-3.75] | 7594 [7197-7808] |
| kosut_process | n/a | n/a | n/a | n/a |
| ppe | 0.427 [0.385-0.748] | 0.862 [0.825-5.39] | 1.06 [1.02-7.78] | 5256 [1748-5536] |
| to_thread | 31.8 [26.6-36.3] | 156 [119-285] | 193 [161-359] | 56 [49-60] |
| pebble | 0.37 [0.313-0.535] | 0.753 [0.65-4.32] | 0.998 [0.87-5.88] | 6156 [1970-7154] |
| loky | 0.499 [0.446-0.596] | 0.949 [0.914-1.6] | 2.74 [1.44-3.85] | 4600 [3928-4926] |
| anyio | 0.183 [0.161-0.207] | 0.416 [0.388-0.426] | 0.657 [0.624-1.21] | 12302 [11307-13781] |
| anyio_cancellable | 0.179 [0.162-0.199] | 0.414 [0.394-0.43] | 0.637 [0.589-1.26] | 12522 [11627-13689] |
| aiomultiprocess | 10.9 [10.6-15.9] | 16.3 [16-16.4] | 16.4 [16.3-16.6] | 199 [172-233] |
| mpire | 0.39 [0.351-0.415] | 0.795 [0.758-0.823] | 1.01 [0.944-1.04] | 5700 [5461-6064] |
| trio_parallel | 0.197 [0.173-0.205] | 0.424 [0.399-0.436] | 0.577 [0.528-0.767] | 11546 [11277-12511] |

### 7 cancel four 30 s jobs (win, n=2)

| library | how | cancel returns s | workers alive at 2 s | next job s | next job error |
|---|---|---|---|---|---|
| kosut | asyncio cancel | 0.00025 [0.0002-0.0003] | 0 | 0.0005 [0.0005-0.0005] | None |
| kosut_process | asyncio cancel | 0.0003 [0.0002-0.0004] | 0 | 0.258 [0.243-0.272] | None |
| ppe | asyncio cancel (future only) | 0.0002 [0.0002-0.0002] | 4 | - | TimeoutError:  |
| to_thread | asyncio cancel (future only) | 0.0001 [0.0001-0.0001] | 4 | - | TimeoutError:  |
| pebble | future.cancel() via wrap_future | 0.0001 [0.0001-0.0001] | 0 | 0.00085 [0.0007-0.001] | None |
| loky | asyncio cancel (future only) | 0.0001 [0.0001-0.0001] | 4 | - | TimeoutError:  |
| anyio | asyncio cancel, cancellable=False (default) | 0.0046 [0.0044-0.0048] | 0 | 0.329 [0.315-0.344] | None |
| anyio_cancellable | asyncio cancel, cancellable=True | 0.0045 [0.0039-0.0051] | 0 | 0.334 [0.314-0.353] | None |
| aiomultiprocess | ERR jobs never started | FAIL x2 | ERR jobs never started | FAIL x2 | ERR jobs never started |
| mpire | none (future only) | 0.0001 [0.0001-0.0001] | 4 | - | TimeoutError:  |
| trio_parallel | trio cancel scope, kill_on_cancel=True | 0.0052 [0.0048-0.0056] | 0 | 0.307 [0.288-0.325] | None |

### 7 cancel four 30 s jobs (linux, n=2)

| library | how | cancel returns s | workers alive at 2 s | next job s | next job error |
|---|---|---|---|---|---|
| kosut | asyncio cancel | 0.0018 [0.0018-0.0018] | 0 | 0.00055 [0.0005-0.0006] | None |
| kosut_process | asyncio cancel | 0.0025 [0.0024-0.0026] | 0 | 0.0624 [0.0552-0.0697] | None |
| ppe | asyncio cancel (future only) | 0.0001 [0.0001-0.0001] | 4 | - | TimeoutError:  |
| to_thread | asyncio cancel (future only) | 0.00015 [0.0001-0.0002] | 4 | - | TimeoutError:  |
| pebble | future.cancel() via wrap_future | 0.00015 [0.0001-0.0002] | 0 | 0.001 [0.0009-0.0011] | None |
| loky | asyncio cancel (future only) | 0.0001 [0.0001-0.0001] | 4 | - | TimeoutError:  |
| anyio | asyncio cancel, cancellable=False (default) | 0.00455 [0.0041-0.005] | 0 | 0.0634 [0.0601-0.0667] | None |
| anyio_cancellable | asyncio cancel, cancellable=True | 0.0047 [0.0046-0.0048] | 0 | 0.0623 [0.0613-0.0633] | None |
| aiomultiprocess | ERR jobs never started | FAIL x2 | ERR jobs never started | FAIL x2 | ERR jobs never started |
| mpire | none (future only) | 0.00025 [0.0002-0.0003] | 4 | - | TimeoutError:  |
| trio_parallel | trio cancel scope, kill_on_cancel=True | 0.0054 [0.0051-0.0057] | 0 | 0.0721 [0.068-0.0762] | None |

### 8 timeout, job has a child (win, n=2)

| library | how | returned s | raised | worker at 7 s | child at 7 s | note |
|---|---|---|---|---|---|---|
| kosut | asyncio.timeout | 2.01 [2.01-2.01] | TimeoutError:  | gone | gone | None |
| kosut_process | asyncio.timeout | 2.01 [2-2.01] | TimeoutError:  | gone | gone | None |
| ppe | asyncio.timeout | 2.01 [2.01-2.02] | TimeoutError:  | alive | alive | None |
| to_thread | asyncio.timeout | 2 [2-2.01] | TimeoutError:  | alive | alive | None |
| pebble | native schedule(timeout=) | 2.05 [2.02-2.08] | TimeoutError: [Errno Task timeout] 2.0 | gone | alive | None |
| loky | asyncio.timeout | 2 [2-2.01] | TimeoutError:  | alive | alive | None |
| anyio | asyncio.timeout | 2.02 [2.01-2.02] | TimeoutError:  | gone | alive | None |
| anyio_cancellable | asyncio.timeout | 2.01 [2.01-2.02] | TimeoutError:  | gone | alive | None |
| aiomultiprocess | asyncio.timeout | 2 [2-2] | TimeoutError:  | alive | alive | None |
| mpire | native task_timeout= | 2.04 [2.02-2.06] | TimeoutError: Worker-0 task timed out (timeout=2.0) | alive | alive | None |
| trio_parallel | trio.move_on_after, kill_on_cancel=True | 2.02 [2.02-2.02] | TooSlowError:  | gone | alive | None |

### 8 timeout, job has a child (linux, n=2)

| library | how | returned s | raised | worker at 7 s | child at 7 s | note |
|---|---|---|---|---|---|---|
| kosut | asyncio.timeout | 2 [2-2] | TimeoutError:  | gone | gone | None |
| kosut_process | asyncio.timeout | 2 [2-2] | TimeoutError:  | gone | gone | None |
| ppe | asyncio.timeout | 2 [2-2] | TimeoutError:  | alive | alive | None |
| to_thread | asyncio.timeout | 2 [2-2] | TimeoutError:  | alive | alive | None |
| pebble | native schedule(timeout=) | 2.1 [2.1-2.1] | TimeoutError: [Errno Task timeout] 2.0 | gone | alive | None |
| loky | asyncio.timeout | 2 [2-2] | TimeoutError:  | alive | alive | None |
| anyio | asyncio.timeout | 2.01 [2.01-2.01] | TimeoutError:  | gone | alive | None |
| anyio_cancellable | asyncio.timeout | 2.01 [2.01-2.01] | TimeoutError:  | gone | alive | None |
| aiomultiprocess | asyncio.timeout | 2 [2-2] | TimeoutError:  | alive | alive | None |
| mpire | native task_timeout= | 2.1 [2.1-2.1] | TimeoutError: Worker-1 task timed out (timeout=2.0) / TimeoutError: Worker-0 task timed out (timeout=2.0) | alive | alive | None |
| trio_parallel | trio.move_on_after, kill_on_cancel=True | 2 [2-2.01] | TooSlowError:  | gone | alive | None |

### 10 job ignores SIGTERM (win, n=2)

| library | cancel returns s | gone after s |
|---|---|---|
| kosut | n/a | n/a |
| kosut_process | n/a | n/a |
| ppe | n/a | n/a |
| to_thread | n/a | n/a |
| pebble | n/a | n/a |
| loky | n/a | n/a |
| anyio | n/a | n/a |
| anyio_cancellable | n/a | n/a |
| aiomultiprocess | n/a | n/a |
| mpire | n/a | n/a |
| trio_parallel | n/a | n/a |

### 10 job ignores SIGTERM (linux, n=2)

| library | cancel returns s | gone after s |
|---|---|---|
| kosut | 0.0007 [0.0007-0.0007] | 5.04 [5.03-5.04] |
| kosut_process | 0.00055 [0.0005-0.0006] | 5.04 [5.03-5.04] |
| ppe | 0.0001 [0.0001-0.0001] | - |
| to_thread | n/a | n/a |
| pebble | 0.0001 [0.0001-0.0001] | 3.12 [3.12-3.12] |
| loky | 0.0001 [0.0001-0.0001] | - |
| anyio | 0.0034 [0.0028-0.004] | 0 [0-0] |
| anyio_cancellable | 0.00305 [0.003-0.0031] | 0 [0-0] |
| aiomultiprocess | 0.0001 [0.0001-0.0001] | - |
| mpire | 0.0002 [0.0002-0.0002] | - |
| trio_parallel | 0.003 [0.003-0.003] | 0 [0-0] |

### 12 caller killed hard (win, n=2)

| library | worker at 7 s | child at 7 s | others |
|---|---|---|---|
| kosut | gone | gone | [] |
| kosut_process | gone | gone | [] |
| ppe | alive | alive | [] |
| to_thread | gone | alive | [] |
| pebble | alive | alive | [] |
| loky | alive | alive | ['python.exe:alive', 'python.exe:alive', 'python.exe:alive', 'python.exe:alive'] |
| anyio | alive | alive | [] |
| anyio_cancellable | alive | alive | [] |
| aiomultiprocess | alive | alive | ['python.exe:alive', 'python.exe:alive', 'python.exe:alive', 'python.exe:alive'] |
| mpire | alive | alive | ['python.exe:alive', 'python.exe:alive', 'python.exe:alive'] |
| trio_parallel | alive | alive | [] |

### 12 caller killed hard (linux, n=2)

| library | worker at 7 s | child at 7 s | others |
|---|---|---|---|
| kosut | gone | gone | [] |
| kosut_process | gone | gone | [] |
| ppe | alive | alive | ['python3.14:alive', 'python3.14:alive'] |
| to_thread | zombie | alive | [] |
| pebble | alive | alive | ['python3.14:alive', 'python3.14:alive'] |
| loky | alive | alive | ['python3.14:alive', 'python3.14:alive', 'python3.14:alive', 'python3.14:alive', 'python3.14:alive'] |
| anyio | alive | alive | [] |
| anyio_cancellable | alive | alive | [] |
| aiomultiprocess | alive | alive | ['python3.14:alive', 'python3.14:alive', 'python3.14:alive', 'python3.14:alive', 'python3.14:alive'] |
| mpire | alive | alive | ['python3.14:alive', 'python3.14:alive', 'python3.14:alive'] |
| trio_parallel | alive | alive | ['python3.14:alive'] |

### 13 exit with a job running (win, n=2)

| library | exit s | worker after | child after | others |
|---|---|---|---|---|
| kosut | 0.02 [0.02-0.02] | gone | gone | [] |
| kosut_process | 0.02 [0.02-0.02] | gone | gone | [] |
| ppe | 28.5 [28.5-28.5] | gone | gone | [] |
| to_thread | 28.5 [28.5-28.5] | gone | gone | [] |
| pebble | 0.03 [0.03-0.03] | gone | alive | [] |
| loky | 28.5 [28.5-28.5] | gone | gone | [] |
| anyio | 0.02 [0.02-0.02] | gone | alive | [] |
| anyio_cancellable | 0.02 [0.02-0.02] | gone | alive | [] |
| aiomultiprocess | - | alive | gone | ['python.exe:alive', 'python.exe:alive', 'python.exe:alive'] |
| mpire | 0.03 [0.03-0.03] | gone | alive | [] |
| trio_parallel | 0.03 [0.03-0.03] | gone | alive | [] |

### 13 exit with a job running (linux, n=2)

| library | exit s | worker after | child after | others |
|---|---|---|---|---|
| kosut | 0.065 [0.06-0.07] | gone | gone | [] |
| kosut_process | 0.07 [0.07-0.07] | gone | gone | [] |
| ppe | 28.5 [28.5-28.6] | gone | gone | [] |
| to_thread | 28.5 [28.5-28.5] | gone | gone | [] |
| pebble | 0.045 [0.03-0.06] | gone | alive | [] |
| loky | 28.5 [28.5-28.5] | gone | gone | [] |
| anyio | 0.065 [0.06-0.07] | gone | alive | [] |
| anyio_cancellable | 0.07 [0.06-0.08] | gone | alive | [] |
| aiomultiprocess | - | alive | gone | ['python3.14:alive', 'python3.14:alive', 'python3.14:alive', 'python3.14:alive'] |
| mpire | - | alive | zombie | [] |
| trio_parallel | 0.07 [0.07-0.07] | gone | alive | [] |

### 9 worker crash (win, n=2)

| library | crashed job | seen after s | siblings failed | sibling error | 4 jobs after s | after error |
|---|---|---|---|---|---|---|
| kosut | WorkerDied, exit code 3 | 0.31 [0.31-0.31] | 0 | None | 0.101 [0.101-0.101] | None |
| kosut_process | WorkerDied, exit code 3 | 0.575 [0.57-0.58] | 0 | None | 0.401 [0.379-0.423] | None |
| ppe | BrokenProcessPool: A process in the process pool was terminated abruptly while the future | 0.31 [0.31-0.31] | 3 | BrokenProcessPool: A process in the process pool was terminated abruptly while the future | - | BrokenProcessPool: A child process terminated abruptly, the process pool is not usable an |
| to_thread | n/a | n/a | n/a | n/a | n/a | n/a |
| pebble | ProcessExpired: Abnormal termination | 0.325 [0.32-0.33] | 0 | None | 0.102 [0.102-0.102] | None |
| loky | TerminatedWorkerError: A worker process managed by the executor was unexpectedly terminated.  | 0.31 [0.31-0.31] | 3 | TerminatedWorkerError: A worker process managed by the executor was unexpectedly terminated.  | - | TerminatedWorkerError: A worker process managed by the executor was unexpectedly terminated.  |
| anyio | BrokenWorkerProcess:  | 0.3 [0.3-0.3] | 0 | None | 0.392 [0.38-0.404] | None |
| anyio_cancellable | BrokenWorkerProcess:  | 0.3 [0.3-0.3] | 0 | None | 0.393 [0.384-0.401] | None |
| aiomultiprocess | ERR gather: TimeoutError:  | FAIL x2 | ERR gather: TimeoutError:  | ERR gather: TimeoutError:  | FAIL x2 | ERR gather: TimeoutError:  |
| mpire | RuntimeError: Worker-0 died unexpectedly | 0.32 [0.32-0.32] | 3 | RuntimeError: Worker-0 died unexpectedly | - | TimeoutError:  |
| trio_parallel | BrokenWorkerProcessError: ('Worker died unexpectedly:', <SpawnProcess name='trio-parallel worker | 0.31 [0.31-0.31] | 0 | None | 0.431 [0.422-0.441] | None |

### 9 worker crash (linux, n=2)

| library | crashed job | seen after s | siblings failed | sibling error | 4 jobs after s | after error |
|---|---|---|---|---|---|---|
| kosut | WorkerDied, exit code 3 | 0.3 [0.3-0.3] | 0 | None | 0.102 [0.101-0.102] | None |
| kosut_process | WorkerDied, exit code 3 | 0.365 [0.36-0.37] | 0 | None | 0.164 [0.162-0.165] | None |
| ppe | BrokenProcessPool: A process in the process pool was terminated abruptly while the future | 0.3 [0.3-0.3] | 3 | BrokenProcessPool: A process in the process pool was terminated abruptly while the future | - | BrokenProcessPool: A child process terminated abruptly, the process pool is not usable an |
| to_thread | n/a | n/a | n/a | n/a | n/a | n/a |
| pebble | ProcessExpired: Abnormal termination | 0.39 [0.39-0.39] | 0 | None | 0.102 [0.102-0.102] | None |
| loky | TerminatedWorkerError: A worker process managed by the executor was unexpectedly terminated.  | 0.3 [0.3-0.3] | 3 | TerminatedWorkerError: A worker process managed by the executor was unexpectedly terminated.  | - | TerminatedWorkerError: A worker process managed by the executor was unexpectedly terminated.  |
| anyio | BrokenWorkerProcess:  | 0.3 [0.3-0.3] | 0 | None | 0.165 [0.163-0.166] | None |
| anyio_cancellable | BrokenWorkerProcess:  | 0.3 [0.3-0.3] | 0 | None | 0.166 [0.164-0.168] | None |
| aiomultiprocess | ERR gather: TimeoutError:  | FAIL x2 | ERR gather: TimeoutError:  | ERR gather: TimeoutError:  | FAIL x2 | ERR gather: TimeoutError:  |
| mpire | RuntimeError: Worker-0 died unexpectedly | 0.4 [0.4-0.4] | 3 | RuntimeError: Worker-0 died unexpectedly | - | TimeoutError:  |
| trio_parallel | BrokenWorkerProcessError: ('Worker died unexpectedly:', <SpawnProcess name='trio-parallel worker | 0.3 [0.3-0.3] | 0 | None | 0.166 [0.165-0.167] | None |

### 11 exceptions (win, n=2)

| library | custom | type kept | remote tb | sys.exit() | job after s | after error |
|---|---|---|---|---|---|---|
| kosut | JobError | True | True | RuntimeError: the job raised SystemExit(2) | 0 [0-0] | None |
| kosut_process | JobError | True | True | RuntimeError: the job raised SystemExit(2) | 0.269 [0.257-0.28] | None |
| ppe | JobError | True | True | SystemExit: 2 | 0.0005 [0-0.001] | None |
| to_thread | JobError | True | True | SystemExit: 2 | 0 [0-0] | None |
| pebble | JobError | True | True | SystemExit: 2 | 0.0005 [0-0.001] | None |
| loky | JobError | True | True | SystemExit: 2 | 0.0005 [0-0.001] | None |
| anyio | JobError | True | False | SystemExit: 2 | - | BrokenWorkerProcess:  |
| anyio_cancellable | JobError | True | False | SystemExit: 2 | - | BrokenWorkerProcess:  |
| aiomultiprocess | ProxyException | False | True | TimeoutError:  | 0.0535 [0.046-0.061] | None |
| mpire | JobError | True | True | RuntimeError: SystemExit(2) | 0.0005 [0-0.001] | None |
| trio_parallel | JobError | True | True | SystemExit: 2 | 0 [0-0] | None |

### 11 exceptions (linux, n=2)

| library | custom | type kept | remote tb | sys.exit() | job after s | after error |
|---|---|---|---|---|---|---|
| kosut | JobError | True | True | RuntimeError: the job raised SystemExit(2) | 0.0005 [0-0.001] | None |
| kosut_process | JobError | True | True | RuntimeError: the job raised SystemExit(2) | 0.059 [0.058-0.06] | None |
| ppe | JobError | True | True | SystemExit: 2 | 0 [0-0] | None |
| to_thread | JobError | True | True | SystemExit: 2 | 0 [0-0] | None |
| pebble | JobError | True | True | SystemExit: 2 | 0.001 [0.001-0.001] | None |
| loky | JobError | True | True | SystemExit: 2 | 0.001 [0.001-0.001] | None |
| anyio | JobError | True | False | SystemExit: 2 | - | BrokenWorkerProcess:  |
| anyio_cancellable | JobError | True | False | SystemExit: 2 | - | BrokenWorkerProcess:  |
| aiomultiprocess | ProxyException | False | True | TimeoutError:  | 0.0135 [0.011-0.016] | None |
| mpire | JobError | True | True | RuntimeError: SystemExit(2) | 0.001 [0.001-0.001] | None |
| trio_parallel | JobError | True | True | SystemExit: 2 | 0 [0-0] | None |

### Runs that failed

- ('linux', '7', 'aiomultiprocess') rep 0 jobs never started | 
- ('linux', '7', 'aiomultiprocess') rep 1 jobs never started | 
- ('linux', '9', 'aiomultiprocess') rep 0 gather: TimeoutError:  | 
- ('linux', '9', 'aiomultiprocess') rep 1 gather: TimeoutError:  | 
- ('win', '7', 'aiomultiprocess') rep 0 jobs never started | 
- ('win', '7', 'aiomultiprocess') rep 1 jobs never started | 
- ('win', '9', 'aiomultiprocess') rep 0 gather: TimeoutError:  | 
- ('win', '9', 'aiomultiprocess') rep 1 gather: TimeoutError:  | 
