"""Executable design, NOT the plugin. Python 3.10+, standard library, no I/O except stdout."""
from dataclasses import dataclass, replace
from itertools import product
from math import ceil

MISSING = object()  # successful, correctly shaped response, scheduleDuty omitted
FAIL = object()     # no trustworthy response, including wrong ID
DUTIES = ('onDuty', 'offDuty', 'quotaReached', MISSING, None, 'futureValue', FAIL)
SOURCES = ('schedule', 'manual', 'error_code', 'recovery', 'recovery_auto')


def gate(value, was_scheduled=False):
    if value is MISSING and not was_scheduled:
        return 'legacy'
    if value == 'onDuty':
        return 'ok'
    if value in ('offDuty', 'quotaReached'):
        return value
    return 'unknown'


def decide(source, protected, listing, live, credential='ready', enabled=True):
    if not enabled:
        return 'disabled'
    if protected and source in ('schedule', 'error_code'):
        return 'protected'
    if not protected and source.startswith('recovery'):
        return 'stale'
    for status in (gate(listing), gate(live, listing == 'onDuty')):
        if status not in ('legacy', 'ok'):
            return status
    if credential != 'ready':
        return 'credential'
    return 'recheck' if protected else 'probe'


def disposition(kind, send, latest):
    if kind != 'no_available_provider':
        return 'normal_policy'
    if send != 'not_sent':
        return 'preserve_evidence'
    if latest in ('offDuty', 'quotaReached'):
        return 'blocked_on_recheck'
    return 'unattributed_capacity'  # no automatic disable or immediate resend


@dataclass(frozen=True)
class Lease:
    end: int = 720 * 60
    due: int = 0
    generation: int = 1
    checks: int = 2
    renewals: int = 1
    released: bool = False


def postpone(r, at, expected_generation, expected_due):
    # Seconds in this model. Use the existing ms convention in the plugin.
    if (r.generation != expected_generation or r.due != expected_due or
            r.released or at >= r.end or r.due > at):
        return r
    return replace(r, due=min(r.end, at + 900))


def matrix():
    count = 0
    for s, p, a, b, cred, enabled in product(SOURCES, (False, True), DUTIES, DUTIES,
                                            ('ready', 'invalid', 'banned', 'expired', 'unknown'),
                                            (False, True)):
        got = decide(s, p, a, b, cred, enabled)
        valid_sources = ('manual', 'recovery', 'recovery_auto') if p else ('manual', 'schedule', 'error_code')
        allowed = enabled and s in valid_sources and cred == 'ready' and (a, b) in {
            (MISSING, MISSING), (MISSING, 'onDuty'), ('onDuty', 'onDuty')}
        assert (got in ('probe', 'recheck')) == allowed, (s, p, a, b, cred, enabled, got)
        if allowed:
            assert (got == 'recheck') == p
        count += 1
    print('admission combinations:', count)
    for kind, send, d in product(('no_available_provider', 'overload', 'rate_limit', 'timeout'),
                                 ('sent', 'not_sent', 'ambiguous', None), DUTIES):
        action = disposition(kind, send, d)
        assert (action == 'blocked_on_recheck') == (kind == 'no_available_provider' and
                send == 'not_sent' and d in ('offDuty', 'quotaReached'))
        if kind != 'no_available_provider':
            assert action == 'normal_policy'
    print('error combinations:', 4 * 4 * len(DUTIES))


def shifts():
    # A shift can end at any point before, between or after four probes.
    for cut in range(5):
        sent = 0
        for i in range(4):
            if decide('manual', False, 'onDuty', 'onDuty' if i < cut else 'offDuty') != 'probe':
                break
            sent += 1
        assert sent == cut
    # Post-check race: only one model call for this job even with 99 retries configured.
    for n in (0, 1, 3, 99):
        attempts = 0
        for _ in range(1 + n):
            attempts += 1
            if disposition('no_available_provider', 'not_sent', 'offDuty') == 'blocked_on_recheck':
                break
        assert attempts == 1
    # Pending receipts get validated before eligibility for the NEXT send is considered.
    for samples in range(4):
        for receipt in (0, 1):
            accepted = samples + receipt
            action = 'score' if accepted == 4 else decide('manual', False, 'onDuty', 'offDuty')
            assert action == ('score' if (samples, receipt) == (3, 1) else 'offDuty')
    print('cross-shift, post-check race and receipt cases:', 5 + 4 + 8)


def leases():
    r = Lease()
    later = postpone(r, 0, 1, 0)
    assert later == replace(r, due=900)
    for current in (later, replace(r, generation=2), replace(r, released=True), replace(r, end=0)):
        assert postpone(current, 1, 1, 0) == current
    assert postpone(replace(r, end=5), 0, 1, 0) == replace(r, end=5, due=5)
    for ttl in (1, 900, 901, 3 * 3600, 12 * 3600):
        for back in range(0, 9 * 3600 + 1, 30):
            initial = Lease(end=ttl)
            l = initial
            while l.due < min(ttl, back):
                new = postpone(l, l.due, 1, l.due)
                assert new.due > l.due and replace(new, due=0) == initial
                l = new
            first = ceil(back / 900) * 900
            assert l.due == min(first, ttl)
            assert (l.due < l.end) == (first < ttl)
    print('lease time combinations:', 5 * (9 * 3600 // 30 + 1), '+ duplicate/stale/release/expiry checks')
    print('23:30 to 08:00, aligned, 12h remaining: 34 negative rounds + 1 positive round')
    for n in (500, 2000, 10000):
        print(f'{n} accounts: {35 * ceil(n / 100)} page reads if 28 leases stay aligned; '
              f'{35 * 28 * ceil(n / 100)} if all 28 require separate full scans')


def batch_cost():
    # Full directory if independently needed or known cheaper. Otherwise query
    # only due IDs. An estimate chooses the plan; a partial page is never proof.
    def reads(pages, groups, sparse):
        return sum(min(pages, size) if sparse else pages for size in groups)

    for population in (500, 2000, 10000):
        pages = ceil(population / 100)
        for count in range(1, 29):
            groups = [28 // count + (i < 28 % count) for i in range(count)]
            assert sum(groups) == 28
            assert reads(pages, groups, True) <= min(28, reads(pages, groups, False))
        print(f'{population} accounts: negative rounds, adaptive reads aligned={34 * min(28, pages)}, '
              f'separate<={34 * 28} (not counting errors or dispatch)')
    # If local lookups are serialized, they can consume the callback even before model IO.
    for ms in (5, 20, 100):
        print(f'500 dispatch prechecks at {ms}ms: serial={500 * ms / 1000:g}s, '
              f'ideal batches of 4={ceil(500 / 4) * ms / 1000:g}s')


def incident():
    # Aggregate counts only. The real overlap between these two cohorts is unknown.
    for overlap in range(29):
        recovery = set(range(130 - overlap, 158 - overlap))
        schedule = set(range(130))
        actions = [decide('schedule', i in recovery, 'offDuty', 'offDuty') for i in schedule]
        actions += [decide('recovery_auto', True, 'offDuty', 'offDuty') for _ in recovery]
        assert not set(actions) & {'probe', 'recheck'}
        assert len(schedule | recovery) == 158 - overlap
    assert 130 * 4 + 89 == 609 and 609 + 7 + 7 + 1 + 6 == 630
    assert 1652 - 1004 - 630 == 18
    print('incident model: 29 possible overlaps, blocked model calls = 0 with stable offDuty')
    for removed in (0, 609, 616):
        denominator = 1004 + 630 - removed
        print(f'counterfactual removing {removed}: 1004/{denominator} = {1004 / denominator:.2%}')


if __name__ == '__main__':
    if not __debug__:
        raise SystemExit('Run without -O so assertions are active')
    matrix()
    shifts()
    leases()
    batch_cost()
    incident()
