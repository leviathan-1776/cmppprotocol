"""schema=2 结果与独立阶段探针分析，不启动压测进程。"""
import argparse
import csv
import json
import random
import re
import statistics
from collections import defaultdict
from pathlib import Path


def healthy(row):
    try:
        return (row['schema'] == '2' and row['exit_code'] == '0'
                and row['complete'].lower() == 'true' and row['healthy'] == 'true'
                and int(row['segments']) == int(row['responses']) == int(row['gateway_submits'])
                and int(row['responses']) == int(row['responses_window']) + int(row['responses_drain'])
                and int(row['delivers']) == int(row['gateway_sent']) == int(row['gateway_acked'])
                and int(row['delivers']) == int(row['delivers_window']) + int(row['delivers_outside_window'])
                and float(row['client_cpu_seconds']) >= 0 and float(row['gateway_cpu_seconds']) >= 0
                and int(row['sampled_calls']) == int(row['client_call_to_all_terminals_samples']))
    except (KeyError, ValueError, TypeError):
        return False


def rows_under(root):
    for path in sorted(Path(root).rglob('results.csv')):
        with path.open(encoding='utf-8-sig', newline='') as source:
            for row in csv.DictReader(source):
                if row['schema'] != '2':
                    raise ValueError(f'legacy/missing schema: {path}')
                yield path, row


def describe(root):
    groups = defaultdict(list)
    for path, row in rows_under(root):
        # 失败轮 sample_every 可能缺失，用 arguments 保留它的原配置，不丢弃失败轮。
        key = (row['scenario'], row['phase'], row['binary_sha256'], row['arguments'], row.get('diagnostic', 'False'))
        groups[key].append((path, row))
    result = []
    for key, rows in groups.items():
        good = [r for _, r in rows if healthy(r)]
        metrics = {}
        for name in ('submit_rate', 'deliver_rate', 'client_cpu_seconds', 'gateway_cpu_seconds',
                     'client_working_set_bytes', 'gateway_working_set_bytes', 'responses_drain',
                     'control_rtt_us', 'gateway_max_worker_start_lag_us',
                     'client_call_to_all_terminals_p99_us', 'gateway_deliver_ack_rtt_p99_us'):
            values = [float(r[name]) for r in good if r.get(name)]
            if values:
                metrics[name] = statistics.median(values)
        result.append(dict(scenario=key[0], phase=key[1], binary_sha256=key[2], arguments=key[3],
                           diagnostic=key[4], runs=len(rows), healthy_runs=len(good), medians=metrics,
                           failures=[str(p) for p, r in rows if not healthy(r)]))
    return result


def overhead(root):
    pairs = defaultdict(dict)
    hashes = set()
    for path, row in rows_under(root):
        if row['phase'] != 'measure':
            continue
        if not healthy(row) or row.get('diagnostic', 'False').lower() == 'true':
            raise ValueError(f'unhealthy/diagnostic round: {path}')
        match = re.fullmatch(r'pair-(\d+)-sample-(0|64)', path.parent.name)
        if not match:
            raise ValueError(f'unknown pairing: {path}')
        pair, stride = map(int, match.groups())
        if stride in pairs[pair]:
            raise ValueError('duplicate pair')
        pairs[pair][stride] = row
        hashes.add(row['binary_sha256'])
    if len(hashes) != 1 or not pairs:
        raise ValueError('missing pairs or mixed binaries')
    ratios = []
    cpu_ratios = []
    for pair in sorted(pairs):
        off, on = pairs[pair][0], pairs[pair][64]
        if re.sub(r'sample_every=\d+', '', off['arguments']) != re.sub(r'sample_every=\d+', '', on['arguments']):
            raise ValueError('mismatched pair arguments')
        ratios.append(int(on['responses_window']) / int(off['responses_window']))
        cpu_ratios.append((float(on['client_cpu_seconds']) / int(on['responses_window'])) /
                          (float(off['client_cpu_seconds']) / int(off['responses_window'])))
    rng = random.Random(20261002)
    samples = sorted(statistics.median(rng.choices(ratios, k=len(ratios))) for _ in range(20000))
    return dict(pairs=len(pairs), binary_sha256=hashes.pop(), sampled_over_disabled_ratios=ratios,
                median_ratio=statistics.median(ratios), ci95=[samples[499], samples[19499]],
                median_client_cpu_per_response_ratio=statistics.median(cpu_ratios),
                scope='exploratory harness overhead; not a library optimization acceptance result')


def probe(path):
    stages = defaultdict(list)
    buckets = defaultdict(lambda: defaultdict(list))
    incomplete = 0
    samples = 0
    early = 0
    release_groups = defaultdict(lambda: defaultdict(list))
    summary = None
    wait = None
    for line in Path(path).read_text(encoding='utf-8-sig').splitlines():
        fields = dict(token.split('=', 1) for token in line.split() if '=' in token)
        if line.startswith('PROBE_SUMMARY '):
            summary = fields
        if line.startswith('PROBE_WAIT '):
            count = int(fields['count'])
            wait = dict(supported=fields['supported'] == 'true', count=count,
                        total_us=int(fields['total_ns']) / 1000,
                        max_us=int(fields['max_ns']) / 1000,
                        mean_us=int(fields['total_ns']) / count / 1000 if count else None)
        if not line.startswith('PROBE_SAMPLE '):
            continue
        samples += 1
        if 'missing' in fields.values():
            incomplete += 1
            continue
        times = {k: int(v) for k, v in fields.items() if k.endswith('_ns')}
        for metric, end, start in (
            ('window_admission_us', 'admitted_ns', 'wait_start_ns'),
            ('encode_and_queue_admission_us', 'queued_ns', 'admitted_ns'),
            ('queue_to_write_us', 'writing_ns', 'queued_ns'),
            ('socket_write_us', 'written_ns', 'writing_ns'),
            ('matched_to_consumer_us', 'consumed_ns', 'matched_ns'),
            ('written_to_matched_signed_us', 'matched_ns', 'written_ns')):
            delta = (times[end] - times[start]) / 1000
            if delta < 0 and metric != 'written_to_matched_signed_us':
                raise ValueError(f'invalid stage ordering: {line}')
            stages[metric].append(delta)
            buckets[times['wait_start_ns'] // 5_000_000_000][metric].append(delta)
        if 'publication_attempt_ns' in times:
            for metric, end, start in (
                ('matched_to_publication_attempt_us', 'publication_attempt_ns', 'matched_ns'),
                ('publication_attempt_to_consumer_us', 'consumed_ns', 'publication_attempt_ns')):
                delta = (times[end] - times[start]) / 1000
                if delta < 0:
                    raise ValueError(f'invalid publication ordering: {line}')
                stages[metric].append(delta)
                buckets[times['wait_start_ns'] // 5_000_000_000][metric].append(delta)
        is_early = times['matched_ns'] < times['written_ns']
        early += int(is_early)
        if 'permit_drop_start_ns' in times:
            if times['permit_drop_end_ns'] < times['permit_drop_start_ns']:
                raise ValueError(f'invalid permit drop interval: {line}')
            # match 探针位于状态迁移/直接移除之后。直接移除的 drop 在它之前；
            # 写完之后才匹配，但 drop 仍在匹配之后的样本，也属于 writer 收尾延迟。
            group_name = ('early' if is_early else 'post_write_deferred'
                          if times['permit_drop_start_ns'] > times['matched_ns'] else 'normal')
            group = release_groups[group_name]
            for metric, end, start in (
                ('permit_drop_us', 'permit_drop_end_ns', 'permit_drop_start_ns'),
                ('matched_to_drop_start_signed_us', 'permit_drop_start_ns', 'matched_ns'),
                ('matched_to_drop_end_signed_us', 'permit_drop_end_ns', 'matched_ns'),
                ('written_to_drop_start_us', 'permit_drop_start_ns', 'written_ns'),
                ('written_to_drop_end_us', 'permit_drop_end_ns', 'written_ns')):
                delta = (times[end] - times[start]) / 1000
                if delta < 0 and 'signed' not in metric:
                    raise ValueError(f'invalid permit ordering: {line}')
                group[metric].append(delta)
    if not summary or int(summary['samples']) != samples or int(summary['incomplete']) != incomplete:
        raise ValueError('probe summary missing/mismatched')
    if 'COMPLETE schema=2 healthy=true' not in Path(path).read_text(encoding='utf-8-sig'):
        raise ValueError('unhealthy diagnostic run')
    distributions = {}
    for name, values in stages.items():
        values.sort()
        distributions[name] = {f'p{p}': values[round((len(values)-1)*p/100)] for p in (50, 95, 99)}
    return dict(samples=samples, incomplete=incomplete, discarded=int(summary['discarded']),
                responses_before_write_completion=early, stages=distributions,
                reader_wait=wait,
                permit_release={group: {name: dict(samples=len(values),
                    **{f'p{p}': sorted(values)[round((len(values)-1)*p/100)] for p in (50, 95, 99)},
                    max=max(values), total_us=sum(values)) for name, values in metrics.items()}
                    for group, metrics in release_groups.items()},
                five_second_buckets={str(k): {name: dict(samples=len(v), median_us=statistics.median(v))
                                              for name, v in metrics.items()}
                                     for k, metrics in sorted(buckets.items())},
                scope='instrumented diagnostic only; signed response ordering preserved; not pure scheduler or lock time')


def paired(paths):
    groups = defaultdict(dict)
    for path in paths:
        with Path(path).open(encoding='utf-8-sig', newline='') as source:
            for row in csv.DictReader(source):
                if row['schema'] != '2':
                    raise ValueError('schema mismatch')
                key = (int(row['pair']), row['variant'], row['phase'])
                if key in groups[row['scenario']]:
                    raise ValueError('duplicate paired row')
                groups[row['scenario']][key] = row
    summaries = {}
    for scenario, rows in groups.items():
        if len({r['arguments'] for r in rows.values()}) != 1:
            raise ValueError('mixed scenario parameters across pairs')
        for variant in ('baseline', 'candidate'):
            hashes = {r['binary_sha256'] for (_, v, _), r in rows.items() if v == variant}
            if len(hashes) != 1:
                raise ValueError('missing/mixed binary versions')
        good, invalid = [], []
        for pair in sorted({key[0] for key in rows}):
            base = rows.get((pair, 'baseline', 'measure'))
            candidate = rows.get((pair, 'candidate', 'measure'))
            if not base or not candidate or not healthy(base) or not healthy(candidate):
                invalid.append(pair)
                continue
            if base['arguments'] != candidate['arguments']:
                raise ValueError('mismatched paired arguments')
            for row in (base, candidate):
                if (row.get('diagnostic', 'False').lower() == 'true'
                        or row['sample_every'] != '0' or row['alloc_enabled'] != 'false'):
                    raise ValueError('instrumented round cannot enter throughput acceptance')
            good.append((base, candidate))
        metrics = {}
        for name in ('responses_window', 'delivers_window'):
            ratios = [int(c[name])/int(b[name]) for b, c in good if int(b[name]) > 0]
            if not ratios:
                continue
            rng = random.Random(20261002)
            boot = sorted(statistics.median(rng.choices(ratios, k=len(ratios))) for _ in range(20000))
            middle, lower, upper = statistics.median(ratios), boot[499], boot[19499]
            decision = 'pass'
            if invalid:
                decision = 'invalid_run'
            elif len(ratios) < 7 or any(float(b['duration_secs']) < 30 for b, _ in good):
                decision = 'screen_only'
            elif middle < 1 or lower < 1:
                decision = 'extend_to_15' if lower <= 1 <= upper and len(ratios) < 15 else 'reject'
            metrics[name] = dict(pairs=len(ratios), median_ratio=middle, ci95=[lower, upper], decision=decision)
        summaries[scenario] = dict(healthy_pairs=len(good), invalid_or_unpaired=invalid, metrics=metrics)
    return summaries


def close_diagnostics(root):
    result = []
    for path in sorted(Path(root).rglob('*.err')):
        text = path.read_text(encoding='utf-8-sig')
        if not path.with_suffix('.log').exists():
            if 'LOAD_DIAG' in text or 'CLOSE_DIAG' in text:
                raise ValueError(f'missing diagnostic stdout: {path}')
            continue  # 分析脚本自身的 stderr 不是压测记录。
        loads, logs = [], []
        malformed_load_lines = 0
        load_pattern = (r'LOAD_DIAG pid=\d+ role=(?:client|gateway) elapsed_us=\d+ '
                        r'interval_secs=\d+\.\d+ process_cpu_seconds=\d+\.\d+ '
                        r'system_busy_percent=(?:NaN|\d+\.\d+) working_set_bytes=\d+')
        for line in text.splitlines():
            if 'LOAD_DIAG ' in line:
                if re.fullmatch(load_pattern, line):
                    loads.append(dict(re.findall(r'(\w+)=([^ ]+)', line)))
                else:
                    # 双进程共享 stderr 可能交错；保留原文，不拼接猜测字段。
                    malformed_load_lines += 1
            elif line.startswith('CLOSE_DIAG '):
                logs.append(line)
        stdout = path.with_suffix('.log').read_text(encoding='utf-8-sig')
        if 'DIAG_CONFIG close_diagnostics=1 ' not in stdout:
            continue
        client = [r for r in loads if r['role'] == 'client']
        busy = [float(r['system_busy_percent']) for r in client]
        first_error = next((line for line in logs if ' level=ERROR ' in line), None)
        before = None
        if first_error:
            stamp = int(re.search(r'elapsed_us=(\d+)', first_error)[1])
            pid = re.search(r'pid=(\d+)', first_error)[1]
            preceding = [r for r in loads if r['pid'] == pid and int(r['elapsed_us']) <= stamp]
            before = preceding[-1] if preceding else None
        result.append(dict(file=str(path), complete='COMPLETE schema=2 healthy=true' in stdout,
                           logs=logs, first_error=first_error, preceding_load_sample=before,
                           client_load_samples=len(client),
                           malformed_load_lines=malformed_load_lines,
                           system_busy_percent=dict(min=min(busy), max=max(busy),
                                                    median=statistics.median(busy)) if busy else None,
                           log_limit_reached='CLOSE_DIAG_LIMIT ' in text))
    return result


if __name__ == '__main__':
    parser = argparse.ArgumentParser(__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--root')
    mode.add_argument('--sampling-overhead')
    mode.add_argument('--probe-log')
    mode.add_argument('--paired', nargs='+')
    mode.add_argument('--close-root')
    args = parser.parse_args()
    result = (describe(args.root) if args.root else overhead(args.sampling_overhead)
              if args.sampling_overhead else paired(args.paired) if args.paired
              else close_diagnostics(args.close_root) if args.close_root else probe(args.probe_log))
    print(json.dumps(result, ensure_ascii=False, indent=2))
