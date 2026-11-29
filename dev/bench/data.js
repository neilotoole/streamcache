window.BENCHMARK_DATA = {
  "lastUpdate": 1795988635205,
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
      }
    ]
  }
}