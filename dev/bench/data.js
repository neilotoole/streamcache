window.BENCHMARK_DATA = {
  "lastUpdate": 1796102139814,
  "repoUrl": "https://github.com/neilotoole/streamcache",
  "entries": {
    "streamcache benchmarks": [
      {
        "commit": {
          "author": {
            "email": "neilotoole@apache.org",
            "name": "Neil O'Toole",
            "username": "neilotoole"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "e2a37a7632627d9ee52e400dd9060dd264f3cf76",
          "message": "ci: track benchmarks on GitHub Pages and compare them on PRs (#22)\n\nFollowing fifomu's setup:\n\n- bench (pushes to master): runs the benchmarks and appends the result\n  to the orphan benchmark-data branch with github-action-benchmark. That\n  branch is served by GitHub Pages, with the trend chart at dev/bench/.\n  Regression alerts are off, since consecutive runs often land on\n  different CPU models.\n- bench-compare (pull requests): builds the base and head test binaries,\n  runs them alternately on the same runner for 6 rounds each, and writes\n  a benchstat comparison to the job summary. It fails only if a build or\n  benchmark run fails.\n\nAdd a Benchmarks section and badge to the README.",
          "timestamp": "2026-11-29T14:43:04-07:00",
          "tree_id": "698cb3593d98905f886e437713daaccda6fc179a",
          "url": "https://github.com/neilotoole/streamcache/commit/e2a37a7632627d9ee52e400dd9060dd264f3cf76"
        },
        "date": 1795988634803,
        "tool": "go",
        "benches": [
          {
            "name": "BenchmarkDevelop",
            "value": 70197555,
            "unit": "ns/op\t295185505 B/op\t   35393 allocs/op",
            "extra": "22 times\n4 procs"
          },
          {
            "name": "BenchmarkDevelop - ns/op",
            "value": 70197555,
            "unit": "ns/op",
            "extra": "22 times\n4 procs"
          },
          {
            "name": "BenchmarkDevelop - B/op",
            "value": 295185505,
            "unit": "B/op",
            "extra": "22 times\n4 procs"
          },
          {
            "name": "BenchmarkDevelop - allocs/op",
            "value": 35393,
            "unit": "allocs/op",
            "extra": "22 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/sealed",
            "value": 188816,
            "unit": "ns/op\t 1581356 B/op\t      28 allocs/op",
            "extra": "8300 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/sealed - ns/op",
            "value": 188816,
            "unit": "ns/op",
            "extra": "8300 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/sealed - B/op",
            "value": 1581356,
            "unit": "B/op",
            "extra": "8300 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/sealed - allocs/op",
            "value": 28,
            "unit": "allocs/op",
            "extra": "8300 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/unsealed",
            "value": 190677,
            "unit": "ns/op\t 1581599 B/op\t      28 allocs/op",
            "extra": "6450 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/unsealed - ns/op",
            "value": 190677,
            "unit": "ns/op",
            "extra": "6450 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/unsealed - B/op",
            "value": 1581599,
            "unit": "B/op",
            "extra": "6450 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/unsealed - allocs/op",
            "value": 28,
            "unit": "allocs/op",
            "extra": "6450 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/sealed",
            "value": 74948,
            "unit": "ns/op\t  244093 B/op\t     145 allocs/op",
            "extra": "15986 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/sealed - ns/op",
            "value": 74948,
            "unit": "ns/op",
            "extra": "15986 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/sealed - B/op",
            "value": 244093,
            "unit": "B/op",
            "extra": "15986 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/sealed - allocs/op",
            "value": 145,
            "unit": "allocs/op",
            "extra": "15986 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/unsealed",
            "value": 76275,
            "unit": "ns/op\t  244090 B/op\t     145 allocs/op",
            "extra": "15550 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/unsealed - ns/op",
            "value": 76275,
            "unit": "ns/op",
            "extra": "15550 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/unsealed - B/op",
            "value": 244090,
            "unit": "B/op",
            "extra": "15550 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/unsealed - allocs/op",
            "value": 145,
            "unit": "allocs/op",
            "extra": "15550 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/sealed",
            "value": 730686,
            "unit": "ns/op\t 2654519 B/op\t    1722 allocs/op",
            "extra": "1580 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/sealed - ns/op",
            "value": 730686,
            "unit": "ns/op",
            "extra": "1580 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/sealed - B/op",
            "value": 2654519,
            "unit": "B/op",
            "extra": "1580 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/sealed - allocs/op",
            "value": 1722,
            "unit": "allocs/op",
            "extra": "1580 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/unsealed",
            "value": 717309,
            "unit": "ns/op\t 2654564 B/op\t    1722 allocs/op",
            "extra": "1728 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/unsealed - ns/op",
            "value": 717309,
            "unit": "ns/op",
            "extra": "1728 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/unsealed - B/op",
            "value": 2654564,
            "unit": "B/op",
            "extra": "1728 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/unsealed - allocs/op",
            "value": 1722,
            "unit": "allocs/op",
            "extra": "1728 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/sealed",
            "value": 2119221,
            "unit": "ns/op\t14604207 B/op\t     244 allocs/op",
            "extra": "588 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/sealed - ns/op",
            "value": 2119221,
            "unit": "ns/op",
            "extra": "588 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/sealed - B/op",
            "value": 14604207,
            "unit": "B/op",
            "extra": "588 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/sealed - allocs/op",
            "value": 244,
            "unit": "allocs/op",
            "extra": "588 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/unsealed",
            "value": 2145845,
            "unit": "ns/op\t14589318 B/op\t     243 allocs/op",
            "extra": "559 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/unsealed - ns/op",
            "value": 2145845,
            "unit": "ns/op",
            "extra": "559 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/unsealed - B/op",
            "value": 14589318,
            "unit": "B/op",
            "extra": "559 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/unsealed - allocs/op",
            "value": 243,
            "unit": "allocs/op",
            "extra": "559 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/sealed",
            "value": 23622311,
            "unit": "ns/op\t176194274 B/op\t    2998 allocs/op",
            "extra": "69 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/sealed - ns/op",
            "value": 23622311,
            "unit": "ns/op",
            "extra": "69 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/sealed - B/op",
            "value": 176194274,
            "unit": "B/op",
            "extra": "69 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/sealed - allocs/op",
            "value": 2998,
            "unit": "allocs/op",
            "extra": "69 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/unsealed",
            "value": 24033815,
            "unit": "ns/op\t174803789 B/op\t    2995 allocs/op",
            "extra": "61 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/unsealed - ns/op",
            "value": 24033815,
            "unit": "ns/op",
            "extra": "61 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/unsealed - B/op",
            "value": 174803789,
            "unit": "B/op",
            "extra": "61 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/unsealed - allocs/op",
            "value": 2995,
            "unit": "allocs/op",
            "extra": "61 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/stdlib-bytes-reader",
            "value": 1040,
            "unit": "ns/op\t     576 B/op\t       3 allocs/op",
            "extra": "1000000 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/stdlib-bytes-reader - ns/op",
            "value": 1040,
            "unit": "ns/op",
            "extra": "1000000 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/stdlib-bytes-reader - B/op",
            "value": 576,
            "unit": "B/op",
            "extra": "1000000 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/stdlib-bytes-reader - allocs/op",
            "value": 3,
            "unit": "allocs/op",
            "extra": "1000000 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-sealed",
            "value": 1479,
            "unit": "ns/op\t    1160 B/op\t      11 allocs/op",
            "extra": "785047 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-sealed - ns/op",
            "value": 1479,
            "unit": "ns/op",
            "extra": "785047 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-sealed - B/op",
            "value": 1160,
            "unit": "B/op",
            "extra": "785047 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-sealed - allocs/op",
            "value": 11,
            "unit": "allocs/op",
            "extra": "785047 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-unsealed",
            "value": 1500,
            "unit": "ns/op\t    1160 B/op\t      11 allocs/op",
            "extra": "701870 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-unsealed - ns/op",
            "value": 1500,
            "unit": "ns/op",
            "extra": "701870 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-unsealed - B/op",
            "value": 1160,
            "unit": "B/op",
            "extra": "701870 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-unsealed - allocs/op",
            "value": 11,
            "unit": "allocs/op",
            "extra": "701870 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/stdlib-bytes-reader",
            "value": 377890,
            "unit": "ns/op\t 1965904 B/op\t      28 allocs/op",
            "extra": "3237 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/stdlib-bytes-reader - ns/op",
            "value": 377890,
            "unit": "ns/op",
            "extra": "3237 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/stdlib-bytes-reader - B/op",
            "value": 1965904,
            "unit": "B/op",
            "extra": "3237 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/stdlib-bytes-reader - allocs/op",
            "value": 28,
            "unit": "allocs/op",
            "extra": "3237 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-sealed",
            "value": 371252,
            "unit": "ns/op\t 1966488 B/op\t      36 allocs/op",
            "extra": "2884 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-sealed - ns/op",
            "value": 371252,
            "unit": "ns/op",
            "extra": "2884 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-sealed - B/op",
            "value": 1966488,
            "unit": "B/op",
            "extra": "2884 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-sealed - allocs/op",
            "value": 36,
            "unit": "allocs/op",
            "extra": "2884 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-unsealed",
            "value": 815007,
            "unit": "ns/op\t 4752904 B/op\t      54 allocs/op",
            "extra": "1381 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-unsealed - ns/op",
            "value": 815007,
            "unit": "ns/op",
            "extra": "1381 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-unsealed - B/op",
            "value": 4752904,
            "unit": "B/op",
            "extra": "1381 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-unsealed - allocs/op",
            "value": 54,
            "unit": "allocs/op",
            "extra": "1381 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/stdlib-bytes-reader",
            "value": 2921951,
            "unit": "ns/op\t14966621 B/op\t      33 allocs/op",
            "extra": "358 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/stdlib-bytes-reader - ns/op",
            "value": 2921951,
            "unit": "ns/op",
            "extra": "358 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/stdlib-bytes-reader - B/op",
            "value": 14966621,
            "unit": "B/op",
            "extra": "358 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/stdlib-bytes-reader - allocs/op",
            "value": 33,
            "unit": "allocs/op",
            "extra": "358 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-sealed",
            "value": 3125744,
            "unit": "ns/op\t14967211 B/op\t      41 allocs/op",
            "extra": "368 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-sealed - ns/op",
            "value": 3125744,
            "unit": "ns/op",
            "extra": "368 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-sealed - B/op",
            "value": 14967211,
            "unit": "B/op",
            "extra": "368 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-sealed - allocs/op",
            "value": 41,
            "unit": "allocs/op",
            "extra": "368 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-unsealed",
            "value": 8045999,
            "unit": "ns/op\t35268131 B/op\t      64 allocs/op",
            "extra": "147 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-unsealed - ns/op",
            "value": 8045999,
            "unit": "ns/op",
            "extra": "147 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-unsealed - B/op",
            "value": 35268131,
            "unit": "B/op",
            "extra": "147 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-unsealed - allocs/op",
            "value": 64,
            "unit": "allocs/op",
            "extra": "147 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-2",
            "value": 1942665,
            "unit": "ns/op\t 8042662 B/op\t     103 allocs/op",
            "extra": "619 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-2 - ns/op",
            "value": 1942665,
            "unit": "ns/op",
            "extra": "619 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-2 - B/op",
            "value": 8042662,
            "unit": "B/op",
            "extra": "619 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-2 - allocs/op",
            "value": 103,
            "unit": "allocs/op",
            "extra": "619 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-16",
            "value": 7690093,
            "unit": "ns/op\t35570648 B/op\t     565 allocs/op",
            "extra": "153 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-16 - ns/op",
            "value": 7690093,
            "unit": "ns/op",
            "extra": "153 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-16 - B/op",
            "value": 35570648,
            "unit": "B/op",
            "extra": "153 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-16 - allocs/op",
            "value": 565,
            "unit": "allocs/op",
            "extra": "153 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-128",
            "value": 50363430,
            "unit": "ns/op\t255780768 B/op\t    4128 allocs/op",
            "extra": "22 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-128 - ns/op",
            "value": 50363430,
            "unit": "ns/op",
            "extra": "22 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-128 - B/op",
            "value": 255780768,
            "unit": "B/op",
            "extra": "22 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-128 - allocs/op",
            "value": 4128,
            "unit": "allocs/op",
            "extra": "22 times\n4 procs"
          },
          {
            "name": "BenchmarkMixedReadSizes",
            "value": 5893679,
            "unit": "ns/op\t 4482932 B/op\t     174 allocs/op",
            "extra": "174 times\n4 procs"
          },
          {
            "name": "BenchmarkMixedReadSizes - ns/op",
            "value": 5893679,
            "unit": "ns/op",
            "extra": "174 times\n4 procs"
          },
          {
            "name": "BenchmarkMixedReadSizes - B/op",
            "value": 4482932,
            "unit": "B/op",
            "extra": "174 times\n4 procs"
          },
          {
            "name": "BenchmarkMixedReadSizes - allocs/op",
            "value": 174,
            "unit": "allocs/op",
            "extra": "174 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-0",
            "value": 86.29,
            "unit": "ns/op\t     112 B/op\t       3 allocs/op",
            "extra": "13809424 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-0 - ns/op",
            "value": 86.29,
            "unit": "ns/op",
            "extra": "13809424 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-0 - B/op",
            "value": 112,
            "unit": "B/op",
            "extra": "13809424 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-0 - allocs/op",
            "value": 3,
            "unit": "allocs/op",
            "extra": "13809424 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-1000",
            "value": 432.2,
            "unit": "ns/op\t     112 B/op\t       3 allocs/op",
            "extra": "2826478 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-1000 - ns/op",
            "value": 432.2,
            "unit": "ns/op",
            "extra": "2826478 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-1000 - B/op",
            "value": 112,
            "unit": "B/op",
            "extra": "2826478 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-1000 - allocs/op",
            "value": 3,
            "unit": "allocs/op",
            "extra": "2826478 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/unlimited",
            "value": 2213619,
            "unit": "ns/op\t14723084 B/op\t     244 allocs/op",
            "extra": "614 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/unlimited - ns/op",
            "value": 2213619,
            "unit": "ns/op",
            "extra": "614 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/unlimited - B/op",
            "value": 14723084,
            "unit": "B/op",
            "extra": "614 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/unlimited - allocs/op",
            "value": 244,
            "unit": "allocs/op",
            "extra": "614 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/limited",
            "value": 2146133,
            "unit": "ns/op\t14646561 B/op\t     243 allocs/op",
            "extra": "542 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/limited - ns/op",
            "value": 2146133,
            "unit": "ns/op",
            "extra": "542 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/limited - B/op",
            "value": 14646561,
            "unit": "B/op",
            "extra": "542 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/limited - allocs/op",
            "value": 243,
            "unit": "allocs/op",
            "extra": "542 times\n4 procs"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "neilotoole@apache.org",
            "name": "Neil O'Toole",
            "username": "neilotoole"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "f802a45e00a0282b9a622c14ebe6e35741e4a9e2",
          "message": "fix: address code review findings before v0.5.0 (#23)\n\nCorrect the FIFO and locking comments, free removed Readers (removeElement uses slices.Delete), document that Reader.Close must not run during the same Reader's Read (#24), and wait for reader goroutines in the concurrent tests. CI: compare PR benchmarks against the merge commit's first parent, give each master push its own concurrency group, pin github-action-benchmark and benchstat, and lint on Go 1.27.",
          "timestamp": "2026-11-29T19:12:23-07:00",
          "tree_id": "7072aa2c7795fc26b7c406504dda5901654e3142",
          "url": "https://github.com/neilotoole/streamcache/commit/f802a45e00a0282b9a622c14ebe6e35741e4a9e2"
        },
        "date": 1796004795356,
        "tool": "go",
        "benches": [
          {
            "name": "BenchmarkDevelop",
            "value": 67329499,
            "unit": "ns/op\t295147685 B/op\t   35071 allocs/op",
            "extra": "24 times\n4 procs"
          },
          {
            "name": "BenchmarkDevelop - ns/op",
            "value": 67329499,
            "unit": "ns/op",
            "extra": "24 times\n4 procs"
          },
          {
            "name": "BenchmarkDevelop - B/op",
            "value": 295147685,
            "unit": "B/op",
            "extra": "24 times\n4 procs"
          },
          {
            "name": "BenchmarkDevelop - allocs/op",
            "value": 35071,
            "unit": "allocs/op",
            "extra": "24 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/sealed",
            "value": 184911,
            "unit": "ns/op\t 1581669 B/op\t      28 allocs/op",
            "extra": "5840 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/sealed - ns/op",
            "value": 184911,
            "unit": "ns/op",
            "extra": "5840 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/sealed - B/op",
            "value": 1581669,
            "unit": "B/op",
            "extra": "5840 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/sealed - allocs/op",
            "value": 28,
            "unit": "allocs/op",
            "extra": "5840 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/unsealed",
            "value": 176060,
            "unit": "ns/op\t 1581581 B/op\t      28 allocs/op",
            "extra": "6633 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/unsealed - ns/op",
            "value": 176060,
            "unit": "ns/op",
            "extra": "6633 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/unsealed - B/op",
            "value": 1581581,
            "unit": "B/op",
            "extra": "6633 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/unsealed - allocs/op",
            "value": 28,
            "unit": "allocs/op",
            "extra": "6633 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/sealed",
            "value": 82531,
            "unit": "ns/op\t  244094 B/op\t     145 allocs/op",
            "extra": "14264 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/sealed - ns/op",
            "value": 82531,
            "unit": "ns/op",
            "extra": "14264 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/sealed - B/op",
            "value": 244094,
            "unit": "B/op",
            "extra": "14264 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/sealed - allocs/op",
            "value": 145,
            "unit": "allocs/op",
            "extra": "14264 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/unsealed",
            "value": 81988,
            "unit": "ns/op\t  244094 B/op\t     145 allocs/op",
            "extra": "14414 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/unsealed - ns/op",
            "value": 81988,
            "unit": "ns/op",
            "extra": "14414 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/unsealed - B/op",
            "value": 244094,
            "unit": "B/op",
            "extra": "14414 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/unsealed - allocs/op",
            "value": 145,
            "unit": "allocs/op",
            "extra": "14414 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/sealed",
            "value": 789632,
            "unit": "ns/op\t 2654538 B/op\t    1722 allocs/op",
            "extra": "1501 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/sealed - ns/op",
            "value": 789632,
            "unit": "ns/op",
            "extra": "1501 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/sealed - B/op",
            "value": 2654538,
            "unit": "B/op",
            "extra": "1501 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/sealed - allocs/op",
            "value": 1722,
            "unit": "allocs/op",
            "extra": "1501 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/unsealed",
            "value": 797125,
            "unit": "ns/op\t 2654582 B/op\t    1722 allocs/op",
            "extra": "1425 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/unsealed - ns/op",
            "value": 797125,
            "unit": "ns/op",
            "extra": "1425 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/unsealed - B/op",
            "value": 2654582,
            "unit": "B/op",
            "extra": "1425 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/unsealed - allocs/op",
            "value": 1722,
            "unit": "allocs/op",
            "extra": "1425 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/sealed",
            "value": 2064905,
            "unit": "ns/op\t14667364 B/op\t     244 allocs/op",
            "extra": "612 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/sealed - ns/op",
            "value": 2064905,
            "unit": "ns/op",
            "extra": "612 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/sealed - B/op",
            "value": 14667364,
            "unit": "B/op",
            "extra": "612 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/sealed - allocs/op",
            "value": 244,
            "unit": "allocs/op",
            "extra": "612 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/unsealed",
            "value": 2083056,
            "unit": "ns/op\t14606980 B/op\t     244 allocs/op",
            "extra": "592 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/unsealed - ns/op",
            "value": 2083056,
            "unit": "ns/op",
            "extra": "592 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/unsealed - B/op",
            "value": 14606980,
            "unit": "B/op",
            "extra": "592 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/unsealed - allocs/op",
            "value": 244,
            "unit": "allocs/op",
            "extra": "592 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/sealed",
            "value": 23762365,
            "unit": "ns/op\t171021174 B/op\t    2985 allocs/op",
            "extra": "69 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/sealed - ns/op",
            "value": 23762365,
            "unit": "ns/op",
            "extra": "69 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/sealed - B/op",
            "value": 171021174,
            "unit": "B/op",
            "extra": "69 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/sealed - allocs/op",
            "value": 2985,
            "unit": "allocs/op",
            "extra": "69 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/unsealed",
            "value": 23215010,
            "unit": "ns/op\t167440861 B/op\t    2960 allocs/op",
            "extra": "79 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/unsealed - ns/op",
            "value": 23215010,
            "unit": "ns/op",
            "extra": "79 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/unsealed - B/op",
            "value": 167440861,
            "unit": "B/op",
            "extra": "79 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/unsealed - allocs/op",
            "value": 2960,
            "unit": "allocs/op",
            "extra": "79 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/stdlib-bytes-reader",
            "value": 1137,
            "unit": "ns/op\t     576 B/op\t       3 allocs/op",
            "extra": "1000000 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/stdlib-bytes-reader - ns/op",
            "value": 1137,
            "unit": "ns/op",
            "extra": "1000000 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/stdlib-bytes-reader - B/op",
            "value": 576,
            "unit": "B/op",
            "extra": "1000000 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/stdlib-bytes-reader - allocs/op",
            "value": 3,
            "unit": "allocs/op",
            "extra": "1000000 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-sealed",
            "value": 1502,
            "unit": "ns/op\t    1160 B/op\t      11 allocs/op",
            "extra": "728529 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-sealed - ns/op",
            "value": 1502,
            "unit": "ns/op",
            "extra": "728529 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-sealed - B/op",
            "value": 1160,
            "unit": "B/op",
            "extra": "728529 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-sealed - allocs/op",
            "value": 11,
            "unit": "allocs/op",
            "extra": "728529 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-unsealed",
            "value": 1572,
            "unit": "ns/op\t    1160 B/op\t      11 allocs/op",
            "extra": "759920 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-unsealed - ns/op",
            "value": 1572,
            "unit": "ns/op",
            "extra": "759920 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-unsealed - B/op",
            "value": 1160,
            "unit": "B/op",
            "extra": "759920 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-unsealed - allocs/op",
            "value": 11,
            "unit": "allocs/op",
            "extra": "759920 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/stdlib-bytes-reader",
            "value": 208764,
            "unit": "ns/op\t 1965904 B/op\t      28 allocs/op",
            "extra": "5698 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/stdlib-bytes-reader - ns/op",
            "value": 208764,
            "unit": "ns/op",
            "extra": "5698 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/stdlib-bytes-reader - B/op",
            "value": 1965904,
            "unit": "B/op",
            "extra": "5698 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/stdlib-bytes-reader - allocs/op",
            "value": 28,
            "unit": "allocs/op",
            "extra": "5698 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-sealed",
            "value": 198102,
            "unit": "ns/op\t 1966488 B/op\t      36 allocs/op",
            "extra": "6060 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-sealed - ns/op",
            "value": 198102,
            "unit": "ns/op",
            "extra": "6060 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-sealed - B/op",
            "value": 1966488,
            "unit": "B/op",
            "extra": "6060 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-sealed - allocs/op",
            "value": 36,
            "unit": "allocs/op",
            "extra": "6060 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-unsealed",
            "value": 708041,
            "unit": "ns/op\t 4752907 B/op\t      54 allocs/op",
            "extra": "2179 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-unsealed - ns/op",
            "value": 708041,
            "unit": "ns/op",
            "extra": "2179 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-unsealed - B/op",
            "value": 4752907,
            "unit": "B/op",
            "extra": "2179 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-unsealed - allocs/op",
            "value": 54,
            "unit": "allocs/op",
            "extra": "2179 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/stdlib-bytes-reader",
            "value": 2082655,
            "unit": "ns/op\t14966615 B/op\t      33 allocs/op",
            "extra": "532 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/stdlib-bytes-reader - ns/op",
            "value": 2082655,
            "unit": "ns/op",
            "extra": "532 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/stdlib-bytes-reader - B/op",
            "value": 14966615,
            "unit": "B/op",
            "extra": "532 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/stdlib-bytes-reader - allocs/op",
            "value": 33,
            "unit": "allocs/op",
            "extra": "532 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-sealed",
            "value": 2025804,
            "unit": "ns/op\t14967197 B/op\t      41 allocs/op",
            "extra": "609 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-sealed - ns/op",
            "value": 2025804,
            "unit": "ns/op",
            "extra": "609 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-sealed - B/op",
            "value": 14967197,
            "unit": "B/op",
            "extra": "609 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-sealed - allocs/op",
            "value": 41,
            "unit": "allocs/op",
            "extra": "609 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-unsealed",
            "value": 10837818,
            "unit": "ns/op\t35268123 B/op\t      64 allocs/op",
            "extra": "100 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-unsealed - ns/op",
            "value": 10837818,
            "unit": "ns/op",
            "extra": "100 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-unsealed - B/op",
            "value": 35268123,
            "unit": "B/op",
            "extra": "100 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-unsealed - allocs/op",
            "value": 64,
            "unit": "allocs/op",
            "extra": "100 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-2",
            "value": 1609340,
            "unit": "ns/op\t 8041622 B/op\t     103 allocs/op",
            "extra": "716 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-2 - ns/op",
            "value": 1609340,
            "unit": "ns/op",
            "extra": "716 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-2 - B/op",
            "value": 8041622,
            "unit": "B/op",
            "extra": "716 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-2 - allocs/op",
            "value": 103,
            "unit": "allocs/op",
            "extra": "716 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-16",
            "value": 7619133,
            "unit": "ns/op\t35570694 B/op\t     566 allocs/op",
            "extra": "156 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-16 - ns/op",
            "value": 7619133,
            "unit": "ns/op",
            "extra": "156 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-16 - B/op",
            "value": 35570694,
            "unit": "B/op",
            "extra": "156 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-16 - allocs/op",
            "value": 566,
            "unit": "allocs/op",
            "extra": "156 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-128",
            "value": 50276535,
            "unit": "ns/op\t253664370 B/op\t    4144 allocs/op",
            "extra": "22 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-128 - ns/op",
            "value": 50276535,
            "unit": "ns/op",
            "extra": "22 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-128 - B/op",
            "value": 253664370,
            "unit": "B/op",
            "extra": "22 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-128 - allocs/op",
            "value": 4144,
            "unit": "allocs/op",
            "extra": "22 times\n4 procs"
          },
          {
            "name": "BenchmarkMixedReadSizes",
            "value": 5993632,
            "unit": "ns/op\t 4485978 B/op\t     174 allocs/op",
            "extra": "199 times\n4 procs"
          },
          {
            "name": "BenchmarkMixedReadSizes - ns/op",
            "value": 5993632,
            "unit": "ns/op",
            "extra": "199 times\n4 procs"
          },
          {
            "name": "BenchmarkMixedReadSizes - B/op",
            "value": 4485978,
            "unit": "B/op",
            "extra": "199 times\n4 procs"
          },
          {
            "name": "BenchmarkMixedReadSizes - allocs/op",
            "value": 174,
            "unit": "allocs/op",
            "extra": "199 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-0",
            "value": 90.26,
            "unit": "ns/op\t     112 B/op\t       3 allocs/op",
            "extra": "13261477 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-0 - ns/op",
            "value": 90.26,
            "unit": "ns/op",
            "extra": "13261477 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-0 - B/op",
            "value": 112,
            "unit": "B/op",
            "extra": "13261477 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-0 - allocs/op",
            "value": 3,
            "unit": "allocs/op",
            "extra": "13261477 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-1000",
            "value": 429.8,
            "unit": "ns/op\t     112 B/op\t       3 allocs/op",
            "extra": "2787573 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-1000 - ns/op",
            "value": 429.8,
            "unit": "ns/op",
            "extra": "2787573 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-1000 - B/op",
            "value": 112,
            "unit": "B/op",
            "extra": "2787573 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-1000 - allocs/op",
            "value": 3,
            "unit": "allocs/op",
            "extra": "2787573 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/unlimited",
            "value": 2288859,
            "unit": "ns/op\t14651367 B/op\t     243 allocs/op",
            "extra": "502 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/unlimited - ns/op",
            "value": 2288859,
            "unit": "ns/op",
            "extra": "502 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/unlimited - B/op",
            "value": 14651367,
            "unit": "B/op",
            "extra": "502 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/unlimited - allocs/op",
            "value": 243,
            "unit": "allocs/op",
            "extra": "502 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/limited",
            "value": 2327729,
            "unit": "ns/op\t14681327 B/op\t     244 allocs/op",
            "extra": "543 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/limited - ns/op",
            "value": 2327729,
            "unit": "ns/op",
            "extra": "543 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/limited - B/op",
            "value": 14681327,
            "unit": "B/op",
            "extra": "543 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/limited - allocs/op",
            "value": 244,
            "unit": "allocs/op",
            "extra": "543 times\n4 procs"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "neilotoole@apache.org",
            "name": "Neil O'Toole",
            "username": "neilotoole"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "90ab4de4ad600a4dddf8809e88bedbddc19f6fe5",
          "message": "fix: make Reader.Close safe to call during a Read (#27)\n\nCalling Reader.Close while another goroutine was inside a Read of the same Reader could crash the program (\"close of closed channel\") or make a different Reader silently lose data: Close removed the Reader from the Stream at once, so on a sealed Stream another Reader could become the final one and read the source directly while the closed Reader's Read was still in it.\n\nReader now has a mutex. Read holds it for the whole call. Close takes it, which waits for a Read in progress, marks the Reader closed, and releases it before calling Stream.close. So a Reader is never closed, nor removed from the Stream, while it is reading. Because it waits, Close blocks for as long as that Read does, and closing the last Reader of a sealed Stream no longer closes the source during its Read.\n\nAlso, from review:\n\n- A Read queued for the source now returns when its context is canceled: readMain waits for the src lock with fifomu's LockContext.\n- A panic in the source's Read no longer leaves the src lock held. The panic still propagates, and the Stream fails with the new ErrSourcePanic: readers get the bytes cached before the panic, then that error.\n- Reader's close state no longer needs an allocation, which cancels out the memory the mutex adds.\n\nFixes #24. Follow-ups: #26, #28, #29.",
          "timestamp": "2026-11-30T01:00:20-07:00",
          "tree_id": "ffbdbd0efd768ff9b597209812b789c06997c64c",
          "url": "https://github.com/neilotoole/streamcache/commit/90ab4de4ad600a4dddf8809e88bedbddc19f6fe5"
        },
        "date": 1796025673610,
        "tool": "go",
        "benches": [
          {
            "name": "BenchmarkDevelop",
            "value": 58103511,
            "unit": "ns/op\t295144690 B/op\t   33708 allocs/op",
            "extra": "31 times\n4 procs"
          },
          {
            "name": "BenchmarkDevelop - ns/op",
            "value": 58103511,
            "unit": "ns/op",
            "extra": "31 times\n4 procs"
          },
          {
            "name": "BenchmarkDevelop - B/op",
            "value": 295144690,
            "unit": "B/op",
            "extra": "31 times\n4 procs"
          },
          {
            "name": "BenchmarkDevelop - allocs/op",
            "value": 33708,
            "unit": "allocs/op",
            "extra": "31 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/sealed",
            "value": 139581,
            "unit": "ns/op\t 1581408 B/op\t      27 allocs/op",
            "extra": "9014 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/sealed - ns/op",
            "value": 139581,
            "unit": "ns/op",
            "extra": "9014 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/sealed - B/op",
            "value": 1581408,
            "unit": "B/op",
            "extra": "9014 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/sealed - allocs/op",
            "value": 27,
            "unit": "allocs/op",
            "extra": "9014 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/unsealed",
            "value": 150562,
            "unit": "ns/op\t 1581450 B/op\t      27 allocs/op",
            "extra": "8305 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/unsealed - ns/op",
            "value": 150562,
            "unit": "ns/op",
            "extra": "8305 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/unsealed - B/op",
            "value": 1581450,
            "unit": "B/op",
            "extra": "8305 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/unsealed - allocs/op",
            "value": 27,
            "unit": "allocs/op",
            "extra": "8305 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/sealed",
            "value": 57793,
            "unit": "ns/op\t  244097 B/op\t     138 allocs/op",
            "extra": "20347 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/sealed - ns/op",
            "value": 57793,
            "unit": "ns/op",
            "extra": "20347 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/sealed - B/op",
            "value": 244097,
            "unit": "B/op",
            "extra": "20347 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/sealed - allocs/op",
            "value": 138,
            "unit": "allocs/op",
            "extra": "20347 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/unsealed",
            "value": 58359,
            "unit": "ns/op\t  244097 B/op\t     138 allocs/op",
            "extra": "19993 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/unsealed - ns/op",
            "value": 58359,
            "unit": "ns/op",
            "extra": "19993 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/unsealed - B/op",
            "value": 244097,
            "unit": "B/op",
            "extra": "19993 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/unsealed - allocs/op",
            "value": 138,
            "unit": "allocs/op",
            "extra": "19993 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/sealed",
            "value": 617391,
            "unit": "ns/op\t 2654278 B/op\t    1628 allocs/op",
            "extra": "2047 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/sealed - ns/op",
            "value": 617391,
            "unit": "ns/op",
            "extra": "2047 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/sealed - B/op",
            "value": 2654278,
            "unit": "B/op",
            "extra": "2047 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/sealed - allocs/op",
            "value": 1628,
            "unit": "allocs/op",
            "extra": "2047 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/unsealed",
            "value": 608962,
            "unit": "ns/op\t 2654416 B/op\t    1629 allocs/op",
            "extra": "1785 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/unsealed - ns/op",
            "value": 608962,
            "unit": "ns/op",
            "extra": "1785 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/unsealed - B/op",
            "value": 2654416,
            "unit": "B/op",
            "extra": "1785 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/unsealed - allocs/op",
            "value": 1629,
            "unit": "allocs/op",
            "extra": "1785 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/sealed",
            "value": 2164414,
            "unit": "ns/op\t15312891 B/op\t     244 allocs/op",
            "extra": "560 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/sealed - ns/op",
            "value": 2164414,
            "unit": "ns/op",
            "extra": "560 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/sealed - B/op",
            "value": 15312891,
            "unit": "B/op",
            "extra": "560 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/sealed - allocs/op",
            "value": 244,
            "unit": "allocs/op",
            "extra": "560 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/unsealed",
            "value": 2199960,
            "unit": "ns/op\t15247922 B/op\t     244 allocs/op",
            "extra": "504 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/unsealed - ns/op",
            "value": 2199960,
            "unit": "ns/op",
            "extra": "504 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/unsealed - B/op",
            "value": 15247922,
            "unit": "B/op",
            "extra": "504 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/unsealed - allocs/op",
            "value": 244,
            "unit": "allocs/op",
            "extra": "504 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/sealed",
            "value": 20703065,
            "unit": "ns/op\t172811431 B/op\t    2876 allocs/op",
            "extra": "63 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/sealed - ns/op",
            "value": 20703065,
            "unit": "ns/op",
            "extra": "63 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/sealed - B/op",
            "value": 172811431,
            "unit": "B/op",
            "extra": "63 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/sealed - allocs/op",
            "value": 2876,
            "unit": "allocs/op",
            "extra": "63 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/unsealed",
            "value": 20705021,
            "unit": "ns/op\t170909389 B/op\t    2882 allocs/op",
            "extra": "100 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/unsealed - ns/op",
            "value": 20705021,
            "unit": "ns/op",
            "extra": "100 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/unsealed - B/op",
            "value": 170909389,
            "unit": "B/op",
            "extra": "100 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/unsealed - allocs/op",
            "value": 2882,
            "unit": "allocs/op",
            "extra": "100 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/stdlib-bytes-reader",
            "value": 772.2,
            "unit": "ns/op\t     576 B/op\t       3 allocs/op",
            "extra": "1554164 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/stdlib-bytes-reader - ns/op",
            "value": 772.2,
            "unit": "ns/op",
            "extra": "1554164 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/stdlib-bytes-reader - B/op",
            "value": 576,
            "unit": "B/op",
            "extra": "1554164 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/stdlib-bytes-reader - allocs/op",
            "value": 3,
            "unit": "allocs/op",
            "extra": "1554164 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-sealed",
            "value": 1145,
            "unit": "ns/op\t    1160 B/op\t      10 allocs/op",
            "extra": "947936 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-sealed - ns/op",
            "value": 1145,
            "unit": "ns/op",
            "extra": "947936 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-sealed - B/op",
            "value": 1160,
            "unit": "B/op",
            "extra": "947936 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-sealed - allocs/op",
            "value": 10,
            "unit": "allocs/op",
            "extra": "947936 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-unsealed",
            "value": 1145,
            "unit": "ns/op\t    1160 B/op\t      10 allocs/op",
            "extra": "1000000 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-unsealed - ns/op",
            "value": 1145,
            "unit": "ns/op",
            "extra": "1000000 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-unsealed - B/op",
            "value": 1160,
            "unit": "B/op",
            "extra": "1000000 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-unsealed - allocs/op",
            "value": 10,
            "unit": "allocs/op",
            "extra": "1000000 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/stdlib-bytes-reader",
            "value": 274029,
            "unit": "ns/op\t 1965904 B/op\t      28 allocs/op",
            "extra": "5485 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/stdlib-bytes-reader - ns/op",
            "value": 274029,
            "unit": "ns/op",
            "extra": "5485 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/stdlib-bytes-reader - B/op",
            "value": 1965904,
            "unit": "B/op",
            "extra": "5485 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/stdlib-bytes-reader - allocs/op",
            "value": 28,
            "unit": "allocs/op",
            "extra": "5485 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-sealed",
            "value": 297290,
            "unit": "ns/op\t 1966489 B/op\t      35 allocs/op",
            "extra": "4790 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-sealed - ns/op",
            "value": 297290,
            "unit": "ns/op",
            "extra": "4790 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-sealed - B/op",
            "value": 1966489,
            "unit": "B/op",
            "extra": "4790 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-sealed - allocs/op",
            "value": 35,
            "unit": "allocs/op",
            "extra": "4790 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-unsealed",
            "value": 634586,
            "unit": "ns/op\t 4752905 B/op\t      53 allocs/op",
            "extra": "1840 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-unsealed - ns/op",
            "value": 634586,
            "unit": "ns/op",
            "extra": "1840 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-unsealed - B/op",
            "value": 4752905,
            "unit": "B/op",
            "extra": "1840 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-unsealed - allocs/op",
            "value": 53,
            "unit": "allocs/op",
            "extra": "1840 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/stdlib-bytes-reader",
            "value": 1512715,
            "unit": "ns/op\t14966610 B/op\t      33 allocs/op",
            "extra": "879 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/stdlib-bytes-reader - ns/op",
            "value": 1512715,
            "unit": "ns/op",
            "extra": "879 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/stdlib-bytes-reader - B/op",
            "value": 14966610,
            "unit": "B/op",
            "extra": "879 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/stdlib-bytes-reader - allocs/op",
            "value": 33,
            "unit": "allocs/op",
            "extra": "879 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-sealed",
            "value": 1906779,
            "unit": "ns/op\t14967198 B/op\t      40 allocs/op",
            "extra": "862 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-sealed - ns/op",
            "value": 1906779,
            "unit": "ns/op",
            "extra": "862 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-sealed - B/op",
            "value": 14967198,
            "unit": "B/op",
            "extra": "862 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-sealed - allocs/op",
            "value": 40,
            "unit": "allocs/op",
            "extra": "862 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-unsealed",
            "value": 6997038,
            "unit": "ns/op\t35268119 B/op\t      63 allocs/op",
            "extra": "176 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-unsealed - ns/op",
            "value": 6997038,
            "unit": "ns/op",
            "extra": "176 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-unsealed - B/op",
            "value": 35268119,
            "unit": "B/op",
            "extra": "176 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-unsealed - allocs/op",
            "value": 63,
            "unit": "allocs/op",
            "extra": "176 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-2",
            "value": 1792142,
            "unit": "ns/op\t 8043219 B/op\t     101 allocs/op",
            "extra": "572 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-2 - ns/op",
            "value": 1792142,
            "unit": "ns/op",
            "extra": "572 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-2 - B/op",
            "value": 8043219,
            "unit": "B/op",
            "extra": "572 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-2 - allocs/op",
            "value": 101,
            "unit": "allocs/op",
            "extra": "572 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-16",
            "value": 6307033,
            "unit": "ns/op\t35473066 B/op\t     546 allocs/op",
            "extra": "186 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-16 - ns/op",
            "value": 6307033,
            "unit": "ns/op",
            "extra": "186 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-16 - B/op",
            "value": 35473066,
            "unit": "B/op",
            "extra": "186 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-16 - allocs/op",
            "value": 546,
            "unit": "allocs/op",
            "extra": "186 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-128",
            "value": 41796798,
            "unit": "ns/op\t255781220 B/op\t    4004 allocs/op",
            "extra": "27 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-128 - ns/op",
            "value": 41796798,
            "unit": "ns/op",
            "extra": "27 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-128 - B/op",
            "value": 255781220,
            "unit": "B/op",
            "extra": "27 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-128 - allocs/op",
            "value": 4004,
            "unit": "allocs/op",
            "extra": "27 times\n4 procs"
          },
          {
            "name": "BenchmarkMixedReadSizes",
            "value": 5063829,
            "unit": "ns/op\t 4480210 B/op\t     159 allocs/op",
            "extra": "200 times\n4 procs"
          },
          {
            "name": "BenchmarkMixedReadSizes - ns/op",
            "value": 5063829,
            "unit": "ns/op",
            "extra": "200 times\n4 procs"
          },
          {
            "name": "BenchmarkMixedReadSizes - B/op",
            "value": 4480210,
            "unit": "B/op",
            "extra": "200 times\n4 procs"
          },
          {
            "name": "BenchmarkMixedReadSizes - allocs/op",
            "value": 159,
            "unit": "allocs/op",
            "extra": "200 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-0",
            "value": 70.44,
            "unit": "ns/op\t     112 B/op\t       2 allocs/op",
            "extra": "16410271 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-0 - ns/op",
            "value": 70.44,
            "unit": "ns/op",
            "extra": "16410271 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-0 - B/op",
            "value": 112,
            "unit": "B/op",
            "extra": "16410271 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-0 - allocs/op",
            "value": 2,
            "unit": "allocs/op",
            "extra": "16410271 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-1000",
            "value": 359.3,
            "unit": "ns/op\t     112 B/op\t       2 allocs/op",
            "extra": "3337692 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-1000 - ns/op",
            "value": 359.3,
            "unit": "ns/op",
            "extra": "3337692 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-1000 - B/op",
            "value": 112,
            "unit": "B/op",
            "extra": "3337692 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-1000 - allocs/op",
            "value": 2,
            "unit": "allocs/op",
            "extra": "3337692 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/unlimited",
            "value": 2124003,
            "unit": "ns/op\t15268425 B/op\t     243 allocs/op",
            "extra": "625 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/unlimited - ns/op",
            "value": 2124003,
            "unit": "ns/op",
            "extra": "625 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/unlimited - B/op",
            "value": 15268425,
            "unit": "B/op",
            "extra": "625 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/unlimited - allocs/op",
            "value": 243,
            "unit": "allocs/op",
            "extra": "625 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/limited",
            "value": 2159674,
            "unit": "ns/op\t15432322 B/op\t     245 allocs/op",
            "extra": "543 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/limited - ns/op",
            "value": 2159674,
            "unit": "ns/op",
            "extra": "543 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/limited - B/op",
            "value": 15432322,
            "unit": "B/op",
            "extra": "543 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/limited - allocs/op",
            "value": 245,
            "unit": "allocs/op",
            "extra": "543 times\n4 procs"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "neilotoole@apache.org",
            "name": "Neil O'Toole",
            "username": "neilotoole"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "a6ceeb0bd6265c218ea18f5fb9b70fae4c3fceea",
          "message": "fix: don't hold the Stream's lock while calling the source's Close (#30)\n\nWhen the last Reader of a sealed Stream was closed, Stream.close called the source's Close while still holding the Stream's write lock. So Stream.Size, Err and Sealed waited for as long as the source's Close took, and a source whose Close called any of them deadlocked, waiting for a lock held by its own caller.\n\nStream.close now decides under the lock whether this is the final close, releases the lock, and only then calls the source's Close. Done is still closed after the source's Close returns, and still closed if it panics.\n\nNothing else can be using the source at that point: every Reader is closed, and Reader.Close waits for a Read in progress before it gets here. The final close can only happen once, because a sealed Stream gets no new Readers and each Reader reaches Stream.close at most once.\n\nReader.Close's doc says which of the Stream's methods the source's Close may call, and how it can still block itself: by waiting for Done, by closing the Reader that is being closed, or by calling Total on a Stream that isn't terminal.\n\nFixes #26.",
          "timestamp": "2026-11-30T01:26:17-07:00",
          "tree_id": "cd285bac0f085626e43a2b0d0d0818b193fbf60e",
          "url": "https://github.com/neilotoole/streamcache/commit/a6ceeb0bd6265c218ea18f5fb9b70fae4c3fceea"
        },
        "date": 1796027228142,
        "tool": "go",
        "benches": [
          {
            "name": "BenchmarkDevelop",
            "value": 64834177,
            "unit": "ns/op\t295252476 B/op\t   34618 allocs/op",
            "extra": "18 times\n4 procs"
          },
          {
            "name": "BenchmarkDevelop - ns/op",
            "value": 64834177,
            "unit": "ns/op",
            "extra": "18 times\n4 procs"
          },
          {
            "name": "BenchmarkDevelop - B/op",
            "value": 295252476,
            "unit": "B/op",
            "extra": "18 times\n4 procs"
          },
          {
            "name": "BenchmarkDevelop - allocs/op",
            "value": 34618,
            "unit": "allocs/op",
            "extra": "18 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/sealed",
            "value": 143010,
            "unit": "ns/op\t 1581367 B/op\t      27 allocs/op",
            "extra": "9866 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/sealed - ns/op",
            "value": 143010,
            "unit": "ns/op",
            "extra": "9866 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/sealed - B/op",
            "value": 1581367,
            "unit": "B/op",
            "extra": "9866 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/sealed - allocs/op",
            "value": 27,
            "unit": "allocs/op",
            "extra": "9866 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/unsealed",
            "value": 152590,
            "unit": "ns/op\t 1581457 B/op\t      27 allocs/op",
            "extra": "8192 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/unsealed - ns/op",
            "value": 152590,
            "unit": "ns/op",
            "extra": "8192 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/unsealed - B/op",
            "value": 1581457,
            "unit": "B/op",
            "extra": "8192 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/unsealed - allocs/op",
            "value": 27,
            "unit": "allocs/op",
            "extra": "8192 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/sealed",
            "value": 54019,
            "unit": "ns/op\t  244095 B/op\t     138 allocs/op",
            "extra": "22059 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/sealed - ns/op",
            "value": 54019,
            "unit": "ns/op",
            "extra": "22059 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/sealed - B/op",
            "value": 244095,
            "unit": "B/op",
            "extra": "22059 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/sealed - allocs/op",
            "value": 138,
            "unit": "allocs/op",
            "extra": "22059 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/unsealed",
            "value": 52758,
            "unit": "ns/op\t  244095 B/op\t     138 allocs/op",
            "extra": "22670 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/unsealed - ns/op",
            "value": 52758,
            "unit": "ns/op",
            "extra": "22670 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/unsealed - B/op",
            "value": 244095,
            "unit": "B/op",
            "extra": "22670 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/unsealed - allocs/op",
            "value": 138,
            "unit": "allocs/op",
            "extra": "22670 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/sealed",
            "value": 531537,
            "unit": "ns/op\t 2654303 B/op\t    1629 allocs/op",
            "extra": "2260 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/sealed - ns/op",
            "value": 531537,
            "unit": "ns/op",
            "extra": "2260 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/sealed - B/op",
            "value": 2654303,
            "unit": "B/op",
            "extra": "2260 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/sealed - allocs/op",
            "value": 1629,
            "unit": "allocs/op",
            "extra": "2260 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/unsealed",
            "value": 551965,
            "unit": "ns/op\t 2654172 B/op\t    1628 allocs/op",
            "extra": "2121 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/unsealed - ns/op",
            "value": 551965,
            "unit": "ns/op",
            "extra": "2121 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/unsealed - B/op",
            "value": 2654172,
            "unit": "B/op",
            "extra": "2121 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/unsealed - allocs/op",
            "value": 1628,
            "unit": "allocs/op",
            "extra": "2121 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/sealed",
            "value": 2054358,
            "unit": "ns/op\t15083672 B/op\t     242 allocs/op",
            "extra": "649 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/sealed - ns/op",
            "value": 2054358,
            "unit": "ns/op",
            "extra": "649 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/sealed - B/op",
            "value": 15083672,
            "unit": "B/op",
            "extra": "649 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/sealed - allocs/op",
            "value": 242,
            "unit": "allocs/op",
            "extra": "649 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/unsealed",
            "value": 2150225,
            "unit": "ns/op\t15145876 B/op\t     243 allocs/op",
            "extra": "579 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/unsealed - ns/op",
            "value": 2150225,
            "unit": "ns/op",
            "extra": "579 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/unsealed - B/op",
            "value": 15145876,
            "unit": "B/op",
            "extra": "579 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/unsealed - allocs/op",
            "value": 243,
            "unit": "allocs/op",
            "extra": "579 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/sealed",
            "value": 20372362,
            "unit": "ns/op\t177326989 B/op\t    2903 allocs/op",
            "extra": "74 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/sealed - ns/op",
            "value": 20372362,
            "unit": "ns/op",
            "extra": "74 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/sealed - B/op",
            "value": 177326989,
            "unit": "B/op",
            "extra": "74 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/sealed - allocs/op",
            "value": 2903,
            "unit": "allocs/op",
            "extra": "74 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/unsealed",
            "value": 19529782,
            "unit": "ns/op\t174248273 B/op\t    2895 allocs/op",
            "extra": "100 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/unsealed - ns/op",
            "value": 19529782,
            "unit": "ns/op",
            "extra": "100 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/unsealed - B/op",
            "value": 174248273,
            "unit": "B/op",
            "extra": "100 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/unsealed - allocs/op",
            "value": 2895,
            "unit": "allocs/op",
            "extra": "100 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/stdlib-bytes-reader",
            "value": 761,
            "unit": "ns/op\t     576 B/op\t       3 allocs/op",
            "extra": "1577972 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/stdlib-bytes-reader - ns/op",
            "value": 761,
            "unit": "ns/op",
            "extra": "1577972 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/stdlib-bytes-reader - B/op",
            "value": 576,
            "unit": "B/op",
            "extra": "1577972 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/stdlib-bytes-reader - allocs/op",
            "value": 3,
            "unit": "allocs/op",
            "extra": "1577972 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-sealed",
            "value": 1152,
            "unit": "ns/op\t    1160 B/op\t      10 allocs/op",
            "extra": "1000000 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-sealed - ns/op",
            "value": 1152,
            "unit": "ns/op",
            "extra": "1000000 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-sealed - B/op",
            "value": 1160,
            "unit": "B/op",
            "extra": "1000000 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-sealed - allocs/op",
            "value": 10,
            "unit": "allocs/op",
            "extra": "1000000 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-unsealed",
            "value": 1163,
            "unit": "ns/op\t    1160 B/op\t      10 allocs/op",
            "extra": "1000000 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-unsealed - ns/op",
            "value": 1163,
            "unit": "ns/op",
            "extra": "1000000 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-unsealed - B/op",
            "value": 1160,
            "unit": "B/op",
            "extra": "1000000 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-unsealed - allocs/op",
            "value": 10,
            "unit": "allocs/op",
            "extra": "1000000 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/stdlib-bytes-reader",
            "value": 248028,
            "unit": "ns/op\t 1965904 B/op\t      28 allocs/op",
            "extra": "6628 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/stdlib-bytes-reader - ns/op",
            "value": 248028,
            "unit": "ns/op",
            "extra": "6628 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/stdlib-bytes-reader - B/op",
            "value": 1965904,
            "unit": "B/op",
            "extra": "6628 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/stdlib-bytes-reader - allocs/op",
            "value": 28,
            "unit": "allocs/op",
            "extra": "6628 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-sealed",
            "value": 299371,
            "unit": "ns/op\t 1966488 B/op\t      35 allocs/op",
            "extra": "3463 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-sealed - ns/op",
            "value": 299371,
            "unit": "ns/op",
            "extra": "3463 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-sealed - B/op",
            "value": 1966488,
            "unit": "B/op",
            "extra": "3463 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-sealed - allocs/op",
            "value": 35,
            "unit": "allocs/op",
            "extra": "3463 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-unsealed",
            "value": 567820,
            "unit": "ns/op\t 4752905 B/op\t      53 allocs/op",
            "extra": "1770 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-unsealed - ns/op",
            "value": 567820,
            "unit": "ns/op",
            "extra": "1770 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-unsealed - B/op",
            "value": 4752905,
            "unit": "B/op",
            "extra": "1770 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-unsealed - allocs/op",
            "value": 53,
            "unit": "allocs/op",
            "extra": "1770 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/stdlib-bytes-reader",
            "value": 1494784,
            "unit": "ns/op\t14966615 B/op\t      33 allocs/op",
            "extra": "873 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/stdlib-bytes-reader - ns/op",
            "value": 1494784,
            "unit": "ns/op",
            "extra": "873 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/stdlib-bytes-reader - B/op",
            "value": 14966615,
            "unit": "B/op",
            "extra": "873 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/stdlib-bytes-reader - allocs/op",
            "value": 33,
            "unit": "allocs/op",
            "extra": "873 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-sealed",
            "value": 1535125,
            "unit": "ns/op\t14967199 B/op\t      40 allocs/op",
            "extra": "718 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-sealed - ns/op",
            "value": 1535125,
            "unit": "ns/op",
            "extra": "718 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-sealed - B/op",
            "value": 14967199,
            "unit": "B/op",
            "extra": "718 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-sealed - allocs/op",
            "value": 40,
            "unit": "allocs/op",
            "extra": "718 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-unsealed",
            "value": 6618803,
            "unit": "ns/op\t35268125 B/op\t      63 allocs/op",
            "extra": "178 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-unsealed - ns/op",
            "value": 6618803,
            "unit": "ns/op",
            "extra": "178 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-unsealed - B/op",
            "value": 35268125,
            "unit": "B/op",
            "extra": "178 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-unsealed - allocs/op",
            "value": 63,
            "unit": "allocs/op",
            "extra": "178 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-2",
            "value": 1411552,
            "unit": "ns/op\t 8042426 B/op\t     100 allocs/op",
            "extra": "1056 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-2 - ns/op",
            "value": 1411552,
            "unit": "ns/op",
            "extra": "1056 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-2 - B/op",
            "value": 8042426,
            "unit": "B/op",
            "extra": "1056 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-2 - allocs/op",
            "value": 100,
            "unit": "allocs/op",
            "extra": "1056 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-16",
            "value": 6395785,
            "unit": "ns/op\t35570422 B/op\t     547 allocs/op",
            "extra": "176 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-16 - ns/op",
            "value": 6395785,
            "unit": "ns/op",
            "extra": "176 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-16 - B/op",
            "value": 35570422,
            "unit": "B/op",
            "extra": "176 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-16 - allocs/op",
            "value": 547,
            "unit": "allocs/op",
            "extra": "176 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-128",
            "value": 42901922,
            "unit": "ns/op\t255781322 B/op\t    3998 allocs/op",
            "extra": "26 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-128 - ns/op",
            "value": 42901922,
            "unit": "ns/op",
            "extra": "26 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-128 - B/op",
            "value": 255781322,
            "unit": "B/op",
            "extra": "26 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-128 - allocs/op",
            "value": 3998,
            "unit": "allocs/op",
            "extra": "26 times\n4 procs"
          },
          {
            "name": "BenchmarkMixedReadSizes",
            "value": 6199051,
            "unit": "ns/op\t 4481282 B/op\t     160 allocs/op",
            "extra": "181 times\n4 procs"
          },
          {
            "name": "BenchmarkMixedReadSizes - ns/op",
            "value": 6199051,
            "unit": "ns/op",
            "extra": "181 times\n4 procs"
          },
          {
            "name": "BenchmarkMixedReadSizes - B/op",
            "value": 4481282,
            "unit": "B/op",
            "extra": "181 times\n4 procs"
          },
          {
            "name": "BenchmarkMixedReadSizes - allocs/op",
            "value": 160,
            "unit": "allocs/op",
            "extra": "181 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-0",
            "value": 70.19,
            "unit": "ns/op\t     112 B/op\t       2 allocs/op",
            "extra": "16599778 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-0 - ns/op",
            "value": 70.19,
            "unit": "ns/op",
            "extra": "16599778 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-0 - B/op",
            "value": 112,
            "unit": "B/op",
            "extra": "16599778 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-0 - allocs/op",
            "value": 2,
            "unit": "allocs/op",
            "extra": "16599778 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-1000",
            "value": 627.4,
            "unit": "ns/op\t     112 B/op\t       2 allocs/op",
            "extra": "1910672 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-1000 - ns/op",
            "value": 627.4,
            "unit": "ns/op",
            "extra": "1910672 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-1000 - B/op",
            "value": 112,
            "unit": "B/op",
            "extra": "1910672 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-1000 - allocs/op",
            "value": 2,
            "unit": "allocs/op",
            "extra": "1910672 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/unlimited",
            "value": 1971412,
            "unit": "ns/op\t15164685 B/op\t     242 allocs/op",
            "extra": "583 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/unlimited - ns/op",
            "value": 1971412,
            "unit": "ns/op",
            "extra": "583 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/unlimited - B/op",
            "value": 15164685,
            "unit": "B/op",
            "extra": "583 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/unlimited - allocs/op",
            "value": 242,
            "unit": "allocs/op",
            "extra": "583 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/limited",
            "value": 1927046,
            "unit": "ns/op\t15127305 B/op\t     242 allocs/op",
            "extra": "654 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/limited - ns/op",
            "value": 1927046,
            "unit": "ns/op",
            "extra": "654 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/limited - B/op",
            "value": 15127305,
            "unit": "B/op",
            "extra": "654 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/limited - allocs/op",
            "value": 242,
            "unit": "allocs/op",
            "extra": "654 times\n4 procs"
          }
        ]
      },
      {
        "commit": {
          "author": {
            "email": "neilotoole@apache.org",
            "name": "Neil O'Toole",
            "username": "neilotoole"
          },
          "committer": {
            "email": "noreply@github.com",
            "name": "GitHub",
            "username": "web-flow"
          },
          "distinct": true,
          "id": "8b0e387d43133acd195b8a00ccd700c42be9af9c",
          "message": "bench: make the multi-Reader benchmarks' memory figures reliable; add a cancelable-context benchmark (#31)\n\nThe multi-Reader benchmarks read each Reader with io.ReadAll, which made\nthe memory they report unreliable. Most of it was io.ReadAll's own\nbuffers, not the Stream's. And at 786,432 bytes it varied with timing:\nio.ReadAll allocates a further 385,024-byte buffer unless io.EOF arrives\nwith the last bytes, which depends on how far each Reader is behind the\nothers.\n\nThose benchmarks (Develop, Readers_RunParallel, Readers_Goroutines,\nSlowSource, MixedReadSizes, MaxCacheSize) now read into buffers that are\nallocated once, before the timed loop, and check what they read without\nallocating. VsStdlib keeps io.ReadAll.\n\nReaders_RunParallel shares one Stream among its iterations. It now fills\nthat Stream's cache before the timer starts, so the memory per operation\nno longer changes with the number of iterations.\n\nBenchmarkSlowSource_CancelableContext is new: SlowSource with readers\nwhose context can be canceled, which no benchmark measured.\n\nThe benchmark names are unchanged, so the trend charts show a step at\nthis commit for the changed benchmarks. The README notes that, and that\nNewReaderClose/open-1000 depends on where the compiler places its code.\n\nCloses #28.",
          "timestamp": "2026-11-30T22:14:43-07:00",
          "tree_id": "d98453695f2b5ddf42dab8c9f73a34179202442e",
          "url": "https://github.com/neilotoole/streamcache/commit/8b0e387d43133acd195b8a00ccd700c42be9af9c"
        },
        "date": 1796102139018,
        "tool": "go",
        "benches": [
          {
            "name": "BenchmarkDevelop",
            "value": 3970834,
            "unit": "ns/op\t  542278 B/op\t    5614 allocs/op",
            "extra": "266 times\n4 procs"
          },
          {
            "name": "BenchmarkDevelop - ns/op",
            "value": 3970834,
            "unit": "ns/op",
            "extra": "266 times\n4 procs"
          },
          {
            "name": "BenchmarkDevelop - B/op",
            "value": 542278,
            "unit": "B/op",
            "extra": "266 times\n4 procs"
          },
          {
            "name": "BenchmarkDevelop - allocs/op",
            "value": 5614,
            "unit": "allocs/op",
            "extra": "266 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/sealed",
            "value": 17551,
            "unit": "ns/op\t     112 B/op\t       2 allocs/op",
            "extra": "68432 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/sealed - ns/op",
            "value": 17551,
            "unit": "ns/op",
            "extra": "68432 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/sealed - B/op",
            "value": 112,
            "unit": "B/op",
            "extra": "68432 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/sealed - allocs/op",
            "value": 2,
            "unit": "allocs/op",
            "extra": "68432 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/unsealed",
            "value": 17968,
            "unit": "ns/op\t     112 B/op\t       2 allocs/op",
            "extra": "68798 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/unsealed - ns/op",
            "value": 17968,
            "unit": "ns/op",
            "extra": "68798 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/unsealed - B/op",
            "value": 112,
            "unit": "B/op",
            "extra": "68798 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_RunParallel/blob-786KB/unsealed - allocs/op",
            "value": 2,
            "unit": "allocs/op",
            "extra": "68798 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/sealed",
            "value": 10114,
            "unit": "ns/op\t   15669 B/op\t      39 allocs/op",
            "extra": "113829 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/sealed - ns/op",
            "value": 10114,
            "unit": "ns/op",
            "extra": "113829 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/sealed - B/op",
            "value": 15669,
            "unit": "B/op",
            "extra": "113829 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/sealed - allocs/op",
            "value": 39,
            "unit": "allocs/op",
            "extra": "113829 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/unsealed",
            "value": 10106,
            "unit": "ns/op\t   15668 B/op\t      39 allocs/op",
            "extra": "114266 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/unsealed - ns/op",
            "value": 10106,
            "unit": "ns/op",
            "extra": "114266 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/unsealed - B/op",
            "value": 15668,
            "unit": "B/op",
            "extra": "114266 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-7/unsealed - allocs/op",
            "value": 39,
            "unit": "allocs/op",
            "extra": "114266 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/sealed",
            "value": 104487,
            "unit": "ns/op\t   35706 B/op\t     387 allocs/op",
            "extra": "9832 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/sealed - ns/op",
            "value": 104487,
            "unit": "ns/op",
            "extra": "9832 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/sealed - B/op",
            "value": 35706,
            "unit": "B/op",
            "extra": "9832 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/sealed - allocs/op",
            "value": 387,
            "unit": "allocs/op",
            "extra": "9832 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/unsealed",
            "value": 103312,
            "unit": "ns/op\t   35698 B/op\t     387 allocs/op",
            "extra": "10000 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/unsealed - ns/op",
            "value": 103312,
            "unit": "ns/op",
            "extra": "10000 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/unsealed - B/op",
            "value": 35698,
            "unit": "B/op",
            "extra": "10000 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-12KB/rdrs-93/unsealed - allocs/op",
            "value": 387,
            "unit": "allocs/op",
            "extra": "10000 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/sealed",
            "value": 722707,
            "unit": "ns/op\t 4221576 B/op\t      54 allocs/op",
            "extra": "1874 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/sealed - ns/op",
            "value": 722707,
            "unit": "ns/op",
            "extra": "1874 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/sealed - B/op",
            "value": 4221576,
            "unit": "B/op",
            "extra": "1874 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/sealed - allocs/op",
            "value": 54,
            "unit": "allocs/op",
            "extra": "1874 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/unsealed",
            "value": 718655,
            "unit": "ns/op\t 4221549 B/op\t      54 allocs/op",
            "extra": "1658 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/unsealed - ns/op",
            "value": 718655,
            "unit": "ns/op",
            "extra": "1658 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/unsealed - B/op",
            "value": 4221549,
            "unit": "B/op",
            "extra": "1658 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-7/unsealed - allocs/op",
            "value": 54,
            "unit": "allocs/op",
            "extra": "1658 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/sealed",
            "value": 2554205,
            "unit": "ns/op\t 4246248 B/op\t     419 allocs/op",
            "extra": "450 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/sealed - ns/op",
            "value": 2554205,
            "unit": "ns/op",
            "extra": "450 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/sealed - B/op",
            "value": 4246248,
            "unit": "B/op",
            "extra": "450 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/sealed - allocs/op",
            "value": 419,
            "unit": "allocs/op",
            "extra": "450 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/unsealed",
            "value": 2523526,
            "unit": "ns/op\t 4245876 B/op\t     417 allocs/op",
            "extra": "462 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/unsealed - ns/op",
            "value": 2523526,
            "unit": "ns/op",
            "extra": "462 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/unsealed - B/op",
            "value": 4245876,
            "unit": "B/op",
            "extra": "462 times\n4 procs"
          },
          {
            "name": "BenchmarkReaders_Goroutines/blob-786KB/rdrs-93/unsealed - allocs/op",
            "value": 417,
            "unit": "allocs/op",
            "extra": "462 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/stdlib-bytes-reader",
            "value": 823.4,
            "unit": "ns/op\t     576 B/op\t       3 allocs/op",
            "extra": "1477893 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/stdlib-bytes-reader - ns/op",
            "value": 823.4,
            "unit": "ns/op",
            "extra": "1477893 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/stdlib-bytes-reader - B/op",
            "value": 576,
            "unit": "B/op",
            "extra": "1477893 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/stdlib-bytes-reader - allocs/op",
            "value": 3,
            "unit": "allocs/op",
            "extra": "1477893 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-sealed",
            "value": 1204,
            "unit": "ns/op\t    1160 B/op\t      10 allocs/op",
            "extra": "918322 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-sealed - ns/op",
            "value": 1204,
            "unit": "ns/op",
            "extra": "918322 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-sealed - B/op",
            "value": 1160,
            "unit": "B/op",
            "extra": "918322 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-sealed - allocs/op",
            "value": 10,
            "unit": "allocs/op",
            "extra": "918322 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-unsealed",
            "value": 1222,
            "unit": "ns/op\t    1160 B/op\t      10 allocs/op",
            "extra": "822308 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-unsealed - ns/op",
            "value": 1222,
            "unit": "ns/op",
            "extra": "822308 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-unsealed - B/op",
            "value": 1160,
            "unit": "B/op",
            "extra": "822308 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-9B/streamcache-unsealed - allocs/op",
            "value": 10,
            "unit": "allocs/op",
            "extra": "822308 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/stdlib-bytes-reader",
            "value": 249285,
            "unit": "ns/op\t 1965904 B/op\t      28 allocs/op",
            "extra": "5110 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/stdlib-bytes-reader - ns/op",
            "value": 249285,
            "unit": "ns/op",
            "extra": "5110 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/stdlib-bytes-reader - B/op",
            "value": 1965904,
            "unit": "B/op",
            "extra": "5110 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/stdlib-bytes-reader - allocs/op",
            "value": 28,
            "unit": "allocs/op",
            "extra": "5110 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-sealed",
            "value": 268552,
            "unit": "ns/op\t 1966489 B/op\t      35 allocs/op",
            "extra": "4983 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-sealed - ns/op",
            "value": 268552,
            "unit": "ns/op",
            "extra": "4983 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-sealed - B/op",
            "value": 1966489,
            "unit": "B/op",
            "extra": "4983 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-sealed - allocs/op",
            "value": 35,
            "unit": "allocs/op",
            "extra": "4983 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-unsealed",
            "value": 549681,
            "unit": "ns/op\t 4752906 B/op\t      53 allocs/op",
            "extra": "2084 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-unsealed - ns/op",
            "value": 549681,
            "unit": "ns/op",
            "extra": "2084 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-unsealed - B/op",
            "value": 4752906,
            "unit": "B/op",
            "extra": "2084 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-786KB/streamcache-unsealed - allocs/op",
            "value": 53,
            "unit": "allocs/op",
            "extra": "2084 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/stdlib-bytes-reader",
            "value": 1089495,
            "unit": "ns/op\t14966609 B/op\t      33 allocs/op",
            "extra": "1038 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/stdlib-bytes-reader - ns/op",
            "value": 1089495,
            "unit": "ns/op",
            "extra": "1038 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/stdlib-bytes-reader - B/op",
            "value": 14966609,
            "unit": "B/op",
            "extra": "1038 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/stdlib-bytes-reader - allocs/op",
            "value": 33,
            "unit": "allocs/op",
            "extra": "1038 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-sealed",
            "value": 1042582,
            "unit": "ns/op\t14967193 B/op\t      40 allocs/op",
            "extra": "1174 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-sealed - ns/op",
            "value": 1042582,
            "unit": "ns/op",
            "extra": "1174 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-sealed - B/op",
            "value": 14967193,
            "unit": "B/op",
            "extra": "1174 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-sealed - allocs/op",
            "value": 40,
            "unit": "allocs/op",
            "extra": "1174 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-unsealed",
            "value": 6124744,
            "unit": "ns/op\t35268126 B/op\t      63 allocs/op",
            "extra": "192 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-unsealed - ns/op",
            "value": 6124744,
            "unit": "ns/op",
            "extra": "192 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-unsealed - B/op",
            "value": 35268126,
            "unit": "B/op",
            "extra": "192 times\n4 procs"
          },
          {
            "name": "BenchmarkVsStdlib/blob-6.3MB/streamcache-unsealed - allocs/op",
            "value": 63,
            "unit": "allocs/op",
            "extra": "192 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-2",
            "value": 765672,
            "unit": "ns/op\t 4096233 B/op\t      40 allocs/op",
            "extra": "1546 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-2 - ns/op",
            "value": 765672,
            "unit": "ns/op",
            "extra": "1546 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-2 - B/op",
            "value": 4096233,
            "unit": "B/op",
            "extra": "1546 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-2 - allocs/op",
            "value": 40,
            "unit": "allocs/op",
            "extra": "1546 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-16",
            "value": 1523802,
            "unit": "ns/op\t 4100187 B/op\t     106 allocs/op",
            "extra": "800 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-16 - ns/op",
            "value": 1523802,
            "unit": "ns/op",
            "extra": "800 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-16 - B/op",
            "value": 4100187,
            "unit": "B/op",
            "extra": "800 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-16 - allocs/op",
            "value": 106,
            "unit": "allocs/op",
            "extra": "800 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-128",
            "value": 8968556,
            "unit": "ns/op\t 4132180 B/op\t     571 allocs/op",
            "extra": "134 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-128 - ns/op",
            "value": 8968556,
            "unit": "ns/op",
            "extra": "134 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-128 - B/op",
            "value": 4132180,
            "unit": "B/op",
            "extra": "134 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource/rdrs-128 - allocs/op",
            "value": 571,
            "unit": "allocs/op",
            "extra": "134 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource_CancelableContext/rdrs-2",
            "value": 806605,
            "unit": "ns/op\t 4096197 B/op\t      40 allocs/op",
            "extra": "1347 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource_CancelableContext/rdrs-2 - ns/op",
            "value": 806605,
            "unit": "ns/op",
            "extra": "1347 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource_CancelableContext/rdrs-2 - B/op",
            "value": 4096197,
            "unit": "B/op",
            "extra": "1347 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource_CancelableContext/rdrs-2 - allocs/op",
            "value": 40,
            "unit": "allocs/op",
            "extra": "1347 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource_CancelableContext/rdrs-16",
            "value": 1955016,
            "unit": "ns/op\t 4100353 B/op\t     108 allocs/op",
            "extra": "622 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource_CancelableContext/rdrs-16 - ns/op",
            "value": 1955016,
            "unit": "ns/op",
            "extra": "622 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource_CancelableContext/rdrs-16 - B/op",
            "value": 4100353,
            "unit": "B/op",
            "extra": "622 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource_CancelableContext/rdrs-16 - allocs/op",
            "value": 108,
            "unit": "allocs/op",
            "extra": "622 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource_CancelableContext/rdrs-128",
            "value": 11455816,
            "unit": "ns/op\t 4133170 B/op\t     577 allocs/op",
            "extra": "88 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource_CancelableContext/rdrs-128 - ns/op",
            "value": 11455816,
            "unit": "ns/op",
            "extra": "88 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource_CancelableContext/rdrs-128 - B/op",
            "value": 4133170,
            "unit": "B/op",
            "extra": "88 times\n4 procs"
          },
          {
            "name": "BenchmarkSlowSource_CancelableContext/rdrs-128 - allocs/op",
            "value": 577,
            "unit": "allocs/op",
            "extra": "88 times\n4 procs"
          },
          {
            "name": "BenchmarkMixedReadSizes",
            "value": 4456850,
            "unit": "ns/op\t 4221551 B/op\t      93 allocs/op",
            "extra": "297 times\n4 procs"
          },
          {
            "name": "BenchmarkMixedReadSizes - ns/op",
            "value": 4456850,
            "unit": "ns/op",
            "extra": "297 times\n4 procs"
          },
          {
            "name": "BenchmarkMixedReadSizes - B/op",
            "value": 4221551,
            "unit": "B/op",
            "extra": "297 times\n4 procs"
          },
          {
            "name": "BenchmarkMixedReadSizes - allocs/op",
            "value": 93,
            "unit": "allocs/op",
            "extra": "297 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-0",
            "value": 75.39,
            "unit": "ns/op\t     112 B/op\t       2 allocs/op",
            "extra": "15402531 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-0 - ns/op",
            "value": 75.39,
            "unit": "ns/op",
            "extra": "15402531 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-0 - B/op",
            "value": 112,
            "unit": "B/op",
            "extra": "15402531 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-0 - allocs/op",
            "value": 2,
            "unit": "allocs/op",
            "extra": "15402531 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-1000",
            "value": 638.4,
            "unit": "ns/op\t     112 B/op\t       2 allocs/op",
            "extra": "1883088 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-1000 - ns/op",
            "value": 638.4,
            "unit": "ns/op",
            "extra": "1883088 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-1000 - B/op",
            "value": 112,
            "unit": "B/op",
            "extra": "1883088 times\n4 procs"
          },
          {
            "name": "BenchmarkNewReaderClose/open-1000 - allocs/op",
            "value": 2,
            "unit": "allocs/op",
            "extra": "1883088 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/unlimited",
            "value": 744216,
            "unit": "ns/op\t 4221488 B/op\t      53 allocs/op",
            "extra": "1731 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/unlimited - ns/op",
            "value": 744216,
            "unit": "ns/op",
            "extra": "1731 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/unlimited - B/op",
            "value": 4221488,
            "unit": "B/op",
            "extra": "1731 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/unlimited - allocs/op",
            "value": 53,
            "unit": "allocs/op",
            "extra": "1731 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/limited",
            "value": 729087,
            "unit": "ns/op\t 4221501 B/op\t      53 allocs/op",
            "extra": "1680 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/limited - ns/op",
            "value": 729087,
            "unit": "ns/op",
            "extra": "1680 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/limited - B/op",
            "value": 4221501,
            "unit": "B/op",
            "extra": "1680 times\n4 procs"
          },
          {
            "name": "BenchmarkMaxCacheSize/limited - allocs/op",
            "value": 53,
            "unit": "allocs/op",
            "extra": "1680 times\n4 procs"
          }
        ]
      }
    ]
  }
}