# perf-check 2.0

Read-only Linux performance and pressure monitor. Python 3.9+, standard library only. GPL-3.0 licensing for the updated project.

## Usage

```bash
python3 main.py
python3 main.py --details -i 2
python3 main.py --once --sample 2 --format json
python3 main.py -i 2 -c 10 --format jsonl --csv metrics.csv
python3 main.py --test
```

The first report follows a real sampling interval. `--sample` controls one-shot sampling; `--interval` controls repeated sampling. `--width 0` selects terminal width (60–300 columns); `--no-color` disables ANSI color. `--history` bounds CPU execution history. `--psi-warning` and `--psi-critical` configure PSI avg10 thresholds separately from utilization thresholds.

## Measurement semantics

CPU execution excludes idle, iowait and steal. Traditional CPU usage includes steal. Disk sectors are 512 bytes; average queue depth uses weighted I/O milliseconds per elapsed second divided by 1000. Read/write await is milliseconds per completed operation. PSI interval values derive from cumulative microseconds. VM rates retain kernel counter units (swap in pages/s). Thermal values are optional sysfs readings in Celsius. JSON null means unavailable for selected metrics. Missing sources produce unknown health unless a higher severity alert exists.

Device identity uses major/minor and interface index where available. Counter regressions are flagged for devices; legacy device rate fields still use zero for reset/new devices. Aggregate disk/network counters can double-count stacked devices and bridges. Disk filtering retains the original name-based policy. Health thresholds are instantaneous heuristics, not a diagnosis. Thermal data may be absent in VMs. History is in-memory CPU mean and peak only. No cgroup-specific collection, persistent snapshot comparison or sustained-pressure detection is implemented in this release.

## Validation

Run `python3 main.py --test`. No elevated privileges required. Alternative proc/sys roots are supported. Keep SELinux enforcing.
