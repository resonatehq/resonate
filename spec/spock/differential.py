"""Compare Spock 0.17.0 with the repository's unmodified Porcupine checker."""

import json
import re
import subprocess
import tempfile
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from itertools import product
from pathlib import Path

HERE = Path(__file__).resolve().parent


def histories():
    # Lowercase invokes, uppercase returns. Normalize IDs by invocation order.
    for order in ('aAbB', 'abAB', 'abBA'):
        for requests in product(('A0', 'A1', 'F1', 'F2'), repeat=2):
            for replies in product((200, 409), repeat=2):
                yield order, requests, replies
    for order in ('abcABC', 'abcCBA', 'abAcBC', 'abBcCA', 'aAbcCB', 'aAbBcC'):
        for requests in (('A0', 'A0', 'F1'), ('A0', 'F1', 'A0'), ('F1', 'A0', 'A0')):
            for replies in product((200, 409), repeat=3):
                yield order, requests, replies
    # Lease expires at 2, promise at 3. No call straddles a tick: conccheck
    # fixes one Now per operation, whereas Spock searches its whole interval.
    for time, request, status in product(range(1, 4), ('A0', 'A1', 'F1', 'F2'), (200, 409)):
        yield 'aA' + '.' * time + 'bB', ('A0', request), (200, status)


def encode(case):
    order, requests, replies = case
    trace = [{'state': {}}]
    rows = [{'kind': 'promise.create', 'now': 0, 'call': 0, 'return': 1, 'client': 2,
             'req': {'id': 'x', 'timeoutAt': 3, 'tags': {'resonate:target': 'worker'}},
             'res': {'head': {'status': 200}}}]
    now = 0
    for pos, event in enumerate(order, 2):
        if event == '.':
            trace.append({'action': 'tick', 'args': [], 'state': {}})
            now += 1
            continue
        i = 'abc'.index(event.lower())
        who = i % 2
        version = int(requests[i][1])
        acquire = requests[i][0] == 'A'
        if event.islower():
            arg = {'Acquire' if acquire else 'Fulfill': version}
            req = {'id': 'x', 'version': version}
            if acquire:
                req.update(pid=str(who), ttl=2)
            else:
                req['action'] = {'kind': 'promise.settle', 'data': {'id': 'x', 'state': 'resolved'}}
            rows.append({'kind': 'task.acquire' if acquire else 'task.fulfill',
                         'now': now, 'call': pos, 'client': who, 'req': req})
        else:
            arg = 'Conflict'
            res = {'head': {'status': replies[i]}}
            if replies[i] == 200:
                arg = {'Granted': version + 1} if acquire else 'Settled'
                if acquire:
                    res['data'] = {'task': {'id': 'x', 'state': 'acquired', 'version': version + 1,
                                            'pid': str(who), 'ttl': 2, 'resumes': 0}}
            rows[i + 1].update({'return': pos, 'res': res})
        trace.append({'action': 'invoke' if event.islower() else 'respond',
                      'args': [i, who, arg], 'state': {}})
    return tuple(''.join(json.dumps(row) + '\n' for row in stream) for stream in (trace, rows))


def run(command, data, exits):
    result = subprocess.run(command, cwd=HERE, input=data, capture_output=True, text=True, timeout=20)
    if result.returncode not in exits:
        raise RuntimeError(f'{command}: {result.stdout} {result.stderr}')
    return result


def compare(binary, case):
    trace, rows = encode(case)
    result = run([binary, '-timeout=5s'], rows, (0, 1))
    verdicts = dict(re.findall(r'^-([pm]) \(\w+\)\s+(NOT LINEARIZABLE|LINEARIZABLE)\s', result.stdout, re.M))
    if verdicts.keys() != {'p', 'm'}:
        raise RuntimeError(f'inconclusive or unrecognized output: {result.stdout}')
    pairs = []
    for mode, model in [('p', 'concurrent_view'), ('m', 'concurrent')]:
        result = run(['spock', 'trace', 'Concurrent.spock', '-', '--model', model], trace, (0, 14))
        pairs.append((model, result.returncode == 0, verdicts[mode] == 'LINEARIZABLE'))
    return pairs


def main():
    cases = list(histories())
    counts = Counter()
    differences = 0
    with tempfile.TemporaryDirectory() as tmp, ThreadPoolExecutor(max_workers=4) as pool:
        binary = Path(tmp) / 'conccheck'
        subprocess.run(['go', 'build', '-o', binary, './cmd/conccheck'],
                       cwd=HERE.parent / 'valid/porc', check=True)
        for case, pairs in zip(cases, pool.map(lambda c: compare(binary, c), cases)):
            for model, spock, porc in pairs:
                counts[model, spock, porc] += 1
                if spock != porc:
                    differences += 1
                    print(case, model, f'Spock={spock} Porcupine={porc}', flush=True)
    print(len(cases), 'histories; counts by model, Spock, Porcupine:')
    for key, count in sorted(counts.items()):
        print(key, count)
    return int(differences != 0)


if __name__ == '__main__':
    raise SystemExit(main())
