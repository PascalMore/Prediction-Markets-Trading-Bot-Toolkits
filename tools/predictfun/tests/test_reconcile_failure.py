"""Offline proof that a native reader failure keeps its safe classification.

The pinned ``btc5m_reconcile`` writes its failure envelope on **stderr**
(``btc5m_reconcile.rs:670-676``) and only writes stdout on success. These
regressions therefore drive every native failure through stderr and never
through stdout, so a green run proves the real channel is read.

Nothing here touches the network, a credential, the keyring, the production
binary or a live account: the reader is an offline fixture and the child is a
fake process.
"""
import hashlib
import json
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import local_signer as signer


SENTINEL = "SENTINEL-PRIVATE-KEY-MUST-NEVER-LEAK"


def public_config():
    """The public live config shape the reconciler accepts, built offline."""
    data = json.loads((Path(__file__).resolve().parents[1] /
                        'btc5m-controlled-paper.json').read_text())
    data['bot'].update(enable_trading=True, mock_trading=False)
    data.pop('controlled_paper', None)
    data['controlled_run'] = dict(budget_usdt=97.422, duration_seconds=86400,
                                  operations_mode='unattended')
    data['strategies']['btc_arb']['order_usd'] = 1
    data['strategies']['limits'].update(max_order_usd=1, max_market_usd=1,
                                        max_total_usd=10, max_loss_usd=20)
    return data


def envelope(code, step, reason):
    """The exact single-line envelope the native reader prints on stderr."""
    return json.dumps({"code": code, "reason": reason, "step": step}) + "\n"


def reader(tmp_path, monkeypatch):
    """An offline fixed reader fixture plus its public config and output path."""
    binary = tmp_path / 'btc5m_reconcile'
    binary.write_bytes(b'offline fixed read-only fixture')
    binary.chmod(0o500)
    monkeypatch.setattr(signer, 'RECONCILE_BINARY', binary)
    monkeypatch.setattr(signer, 'RECONCILE_SHA256',
                        hashlib.sha256(binary.read_bytes()).hexdigest())
    monkeypatch.setattr(signer, 'REPORT_ROOT', tmp_path)
    monkeypatch.setattr(signer, '_read_owned', lambda: b'fake-never-signed')
    config = tmp_path / 'public-config.json'
    config.write_text(json.dumps(public_config()))
    output = tmp_path / 'reconciliation-pass-1.json'
    return binary, config, output


def call(config, output, child):
    return signer.reconcile_account(config, 'https://rpc.example.invalid',
                                    ['0x' + 'a' * 64], output,
                                    environment={'YQUANT_PREDICT_FUN_TOKEN': 'synthetic'})


def fake_reader(stderr=b"", returncode=2, stdout=b"", projection=None, calls=None):
    """A fake child that behaves like the native reader's streams."""
    def run(command, **kwargs):
        if calls is not None:
            calls.append((command, kwargs))
        if projection is not None:
            Path(kwargs['argv_output']).write_text(json.dumps(projection))
        stderr_file = kwargs['stderr']
        stderr_file.write(stderr)
        stderr_file.flush()
        return SimpleNamespace(returncode=returncode, stdout=stdout)
    return run


# --- the native failure channel ------------------------------------------------


@pytest.mark.parametrize('code,step,reason,exit_code', [
    ('INVALID_INPUT', 'input', 'RPC_URL_INVALID', 2),
    ('READ_UNAVAILABLE', 'rpc', 'RPC_HTTP', 3),
    ('FACT_INCOMPLETE', 'account_snapshot', 'FACT_INCOMPLETE:DUPLICATE_ORDER', 4),
    ('OUTPUT_UNAVAILABLE', 'output', 'OUTPUT_EXISTS', 5),
])
def test_native_failure_on_stderr_keeps_its_classification(tmp_path, monkeypatch,
                                                            code, step, reason, exit_code):
    """A native failure on stderr is classified, not flattened to READ_FAILED."""
    binary, config, output = reader(tmp_path, monkeypatch)
    monkeypatch.setattr(signer.subprocess, 'run',
                        fake_reader(stderr=envelope(code, step, reason).encode(),
                                    returncode=exit_code))
    with pytest.raises(signer.Failure) as failure:
        call(config, output, None)
    result = failure.value.result
    assert result["code"] == "LAUNCH_FAILED"
    assert result["step"] == "reconcile"
    assert result["reason"] == "READ_FAILED"
    assert result["native_error"] == {"code": code, "step": step, "reason": reason,
                                      "native_exit": exit_code}


def test_native_failure_without_a_projection_never_becomes_success(tmp_path, monkeypatch):
    """Exit 4 without a projection is a failure, not an explained reconciliation."""
    binary, config, output = reader(tmp_path, monkeypatch)
    monkeypatch.setattr(signer.subprocess, 'run',
                        fake_reader(stderr=envelope('FACT_INCOMPLETE', 'account_snapshot',
                                                    'FACT_INCOMPLETE:DUPLICATE_ORDER').encode(),
                                    returncode=4))
    with pytest.raises(signer.Failure) as failure:
        call(config, output, None)
    assert failure.value.result["reason"] == "READ_FAILED"
    assert not output.exists()


# --- the success channel stays unchanged ----------------------------------------


@pytest.mark.parametrize('exit_code', [0, 4])
def test_successful_reads_keep_their_projection_unchanged(tmp_path, monkeypatch, exit_code):
    """Exit 0 and exit 4 with a valid read-only projection stay exactly as they were."""
    binary, config, output = reader(tmp_path, monkeypatch)
    projection = {"read_only": True, "account": {"collateral_atoms": "1"}}
    calls = []

    def run(command, **kwargs):
        calls.append((command, kwargs))
        output.write_text(json.dumps(projection))
        return SimpleNamespace(returncode=exit_code, stdout=b'', stderr=b'')

    monkeypatch.setattr(signer.subprocess, 'run', run)
    result = call(config, output, None)
    assert result == {"exit_code": exit_code, "projection": projection}
    assert "native_error" not in result
    assert len(calls) == 1


# --- every other stderr shape degrades to the generic failure ------------------


@pytest.mark.parametrize('stderr', [
    b'',
    b'not json at all\n',
    b'{"code":"INVALID_INPUT","code":"READ_UNAVAILABLE","reason":"X","step":"input"}\n',
    b'{"code":"INVALID_INPUT","reason":"PUBLIC_CONFIG","step":"input","extra":"x"}\n',
    b'{"code":"INVALID_INPUT","reason":"PUBLIC_CONFIG"}\n',
    b'["INVALID_INPUT","input","PUBLIC_CONFIG"]\n',
    b'{"code":1,"reason":"PUBLIC_CONFIG","step":"input"}\n',
    b'{"code":"NOT_A_NATIVE_CODE","reason":"PUBLIC_CONFIG","step":"input"}\n',
    b'{"code":"INVALID_INPUT","reason":"PUBLIC_CONFIG","step":"not_a_native_step"}\n',
    b'tracing noise only\nanother line\n',
])
def test_unapproved_stderr_keeps_the_generic_failure_and_leaks_nothing(tmp_path, monkeypatch,
                                                                       stderr):
    """Anything outside the strict envelope falls back and never carries text out."""
    binary, config, output = reader(tmp_path, monkeypatch)
    monkeypatch.setattr(signer.subprocess, 'run',
                        fake_reader(stderr=stderr + SENTINEL.encode() + b'\n', returncode=2))
    with pytest.raises(signer.Failure) as failure:
        call(config, output, None)
    result = failure.value.result
    assert result["code"] == "LAUNCH_FAILED"
    assert result["step"] == "reconcile"
    assert result["reason"] == "READ_FAILED"
    assert "native_error" not in result
    assert SENTINEL not in json.dumps(result)


def test_an_unknown_reason_becomes_unclassified_without_leaking(tmp_path, monkeypatch):
    """An unlisted reason is reduced to UNCLASSIFIED; its text never crosses."""
    binary, config, output = reader(tmp_path, monkeypatch)
    monkeypatch.setattr(signer.subprocess, 'run',
                        fake_reader(stderr=envelope('INVALID_INPUT', 'input',
                                                    'PM_PRIVATE_KEY_' + SENTINEL).encode(),
                                    returncode=2))
    with pytest.raises(signer.Failure) as failure:
        call(config, output, None)
    native = failure.value.result["native_error"]
    assert native["reason"] == "UNCLASSIFIED"
    assert native["code"] == "INVALID_INPUT"
    assert native["step"] == "input"
    assert SENTINEL not in json.dumps(failure.value.result)


def test_tracing_noise_around_the_envelope_is_refused(tmp_path, monkeypatch):
    """A tracing line next to the envelope makes the whole stream ambiguous."""
    binary, config, output = reader(tmp_path, monkeypatch)
    stderr = (b'2026-11-24T01:00:00Z WARN predict_fun http status\n'
              + envelope('RECONCILIATION_REQUIRED', 'reconciliation',
                         'RECONCILIATION_REQUIRED:UNEXPLAINED_POSITIONS').encode()
              + b'2026-11-24T01:00:01Z INFO done\n')
    monkeypatch.setattr(signer.subprocess, 'run', fake_reader(stderr=stderr, returncode=4))
    with pytest.raises(signer.Failure) as failure:
        call(config, output, None)
    result = failure.value.result
    assert (result["code"], result["step"], result["reason"]) == (
        "LAUNCH_FAILED", "reconcile", "READ_FAILED")
    assert "native_error" not in result
    assert 'WARN' not in json.dumps(result)


def test_only_the_whole_stream_may_be_the_envelope(tmp_path, monkeypatch):
    """One envelope and nothing else is the only stream that classifies."""
    binary, config, output = reader(tmp_path, monkeypatch)
    monkeypatch.setattr(signer.subprocess, 'run',
                        fake_reader(stderr=envelope('RECONCILIATION_REQUIRED', 'reconciliation',
                                                    'RECONCILIATION_REQUIRED:UNEXPLAINED_POSITIONS').encode(),
                                    returncode=4))
    with pytest.raises(signer.Failure) as failure:
        call(config, output, None)
    native = failure.value.result["native_error"]
    assert native["code"] == "RECONCILIATION_REQUIRED"
    assert native["step"] == "reconciliation"
    assert native["reason"] == "RECONCILIATION_REQUIRED:UNEXPLAINED_POSITIONS"
    assert native["native_exit"] == 4


def test_two_envelopes_are_ambiguous_and_refused(tmp_path, monkeypatch):
    """More than one candidate envelope is never resolved by guessing."""
    binary, config, output = reader(tmp_path, monkeypatch)
    stderr = (envelope('INVALID_INPUT', 'input', 'RPC_URL_INVALID').encode()
              + envelope('READ_UNAVAILABLE', 'rpc', 'RPC_HTTP').encode())
    monkeypatch.setattr(signer.subprocess, 'run', fake_reader(stderr=stderr, returncode=2))
    with pytest.raises(signer.Failure) as failure:
        call(config, output, None)
    assert "native_error" not in failure.value.result


def test_a_failure_on_stdout_only_is_not_classified(tmp_path, monkeypatch):
    """The native reader writes failures to stderr; stdout alone proves nothing."""
    binary, config, output = reader(tmp_path, monkeypatch)
    monkeypatch.setattr(signer.subprocess, 'run',
                        fake_reader(stdout=envelope('INVALID_INPUT', 'input',
                                                    'RPC_URL_INVALID').encode(),
                                    returncode=2))
    with pytest.raises(signer.Failure) as failure:
        call(config, output, None)
    assert "native_error" not in failure.value.result
    assert failure.value.result["reason"] == "READ_FAILED"


def test_a_timeout_fails_closed_without_leaking(tmp_path, monkeypatch):
    """A timed-out reader is a generic failure; the timeout text never escapes."""
    binary, config, output = reader(tmp_path, monkeypatch)

    def run(command, **kwargs):
        raise subprocess.TimeoutExpired(command, 300, output=SENTINEL.encode(),
                                        stderr=SENTINEL.encode())

    monkeypatch.setattr(signer.subprocess, 'run', run)
    with pytest.raises(signer.Failure) as failure:
        call(config, output, None)
    assert failure.value.result["reason"] == "READ_FAILED"
    assert "native_error" not in failure.value.result
    assert SENTINEL not in json.dumps(failure.value.result)


def test_a_signaled_reader_fails_closed(tmp_path, monkeypatch):
    """A killed reader is a generic failure, never a classified one."""
    binary, config, output = reader(tmp_path, monkeypatch)
    monkeypatch.setattr(signer.subprocess, 'run',
                        fake_reader(stderr=envelope('INVALID_INPUT', 'input',
                                                    'RPC_URL_INVALID').encode(),
                                    returncode=-9))
    with pytest.raises(signer.Failure) as failure:
        call(config, output, None)
    assert failure.value.result["reason"] == "READ_FAILED"
    assert "native_error" not in failure.value.result


def test_a_trailing_newline_is_the_only_permitted_surrounding(tmp_path, monkeypatch):
    """A single trailing newline still classifies; anything else does not."""
    binary, config, output = reader(tmp_path, monkeypatch)
    line = envelope('READ_UNAVAILABLE', 'rpc', 'RPC_HTTP').encode()
    monkeypatch.setattr(signer.subprocess, 'run',
                        fake_reader(stderr=line[:-1], returncode=3))
    with pytest.raises(signer.Failure) as failure:
        call(config, output, None)
    assert failure.value.result["native_error"]["native_exit"] == 3


def test_an_oversized_stream_is_refused_whole(tmp_path, monkeypatch):
    """A stream past the limit is refused, not truncated into a valid prefix."""
    binary, config, output = reader(tmp_path, monkeypatch)
    payload = (envelope('READ_UNAVAILABLE', 'rpc', 'RPC_HTTP').encode()
               + b' ' * signer.NATIVE_STDERR_LIMIT)
    assert len(payload) > signer.NATIVE_STDERR_LIMIT
    monkeypatch.setattr(signer.subprocess, 'run',
                        fake_reader(stderr=payload, returncode=3))
    with pytest.raises(signer.Failure) as failure:
        call(config, output, None)
    assert "native_error" not in failure.value.result


def test_a_capture_setup_failure_is_generic_and_clears_the_child(tmp_path, monkeypatch):
    """A capture file that cannot be created fails closed and keeps no secret."""
    binary, config, output = reader(tmp_path, monkeypatch)
    seen = {}
    original = signer.build_child_env

    def build(*args, **kwargs):
        child = original(*args, **kwargs)
        seen['child'] = child
        return child

    def unavailable(*args, **kwargs):
        raise OSError('synthetic capture failure')

    monkeypatch.setattr(signer, 'build_child_env', build)
    monkeypatch.setattr(signer.tempfile, 'TemporaryFile', unavailable)
    with pytest.raises(signer.Failure) as failure:
        call(config, output, None)
    assert (failure.value.result["code"], failure.value.result["step"],
            failure.value.result["reason"]) == ("LAUNCH_FAILED", "reconcile", "READ_FAILED")
    assert "native_error" not in failure.value.result
    assert seen['child'] == {}


@pytest.mark.parametrize('exit_code', [0, 1, 6, 127, 255, -9, -15])
def test_only_the_known_native_failure_exits_classify(tmp_path, monkeypatch, exit_code):
    """An exit code the reader never publishes is never published here either."""
    binary, config, output = reader(tmp_path, monkeypatch)
    monkeypatch.setattr(signer.subprocess, 'run',
                        fake_reader(stderr=envelope('READ_UNAVAILABLE', 'rpc',
                                                    'RPC_HTTP').encode(),
                                    returncode=exit_code))
    with pytest.raises(signer.Failure) as failure:
        call(config, output, None)
    assert "native_error" not in failure.value.result


@pytest.mark.parametrize('exit_code', [2, 3, 4, 5, 64])
def test_the_known_native_failure_exits_classify(tmp_path, monkeypatch, exit_code):
    """Each of the reader's own failure exits keeps its classification."""
    binary, config, output = reader(tmp_path, monkeypatch)
    monkeypatch.setattr(signer.subprocess, 'run',
                        fake_reader(stderr=envelope('READ_UNAVAILABLE', 'rpc',
                                                    'RPC_HTTP').encode(),
                                    returncode=exit_code))
    with pytest.raises(signer.Failure) as failure:
        call(config, output, None)
    assert failure.value.result["native_error"] == {
        "code": "READ_UNAVAILABLE", "step": "rpc", "reason": "RPC_HTTP",
        "native_exit": exit_code}


# --- the frozen reader contract stays frozen -----------------------------------


def test_the_reader_is_invoked_once_with_the_fixed_contract(tmp_path, monkeypatch):
    """One call, the pinned path, the fixed argv, env, cwd, timeout and shell."""
    binary, config, output = reader(tmp_path, monkeypatch)
    calls = []
    projection = {"read_only": True}

    def run(command, **kwargs):
        calls.append((command, dict(kwargs), dict(kwargs['env'])))
        output.write_text(json.dumps(projection))
        return SimpleNamespace(returncode=0, stdout=b'')

    monkeypatch.setattr(signer.subprocess, 'run', run)
    assert call(config, output, None)["exit_code"] == 0
    assert len(calls) == 1
    command, kwargs, child_env = calls[0]
    assert command[0] == str(binary)
    assert set(command[1::2]) == {'--config', '--rpc-url', '--output',
                                  '--predict-reconciled-order'}
    assert kwargs['cwd'] == signer.BOT
    assert kwargs['shell'] is False
    assert kwargs['timeout'] == 300
    assert child_env['PM_PRIVATE_KEY'] == 'fake-never-signed'
    assert kwargs['stdin'] == subprocess.DEVNULL
    assert kwargs['stdout'] == subprocess.DEVNULL
    assert kwargs['stderr'] is not subprocess.DEVNULL
    # the child secret is cleared once the call is over
    assert kwargs['env'] == {}


def test_the_child_environment_is_cleared_after_the_call(tmp_path, monkeypatch):
    """The child's secret is cleared once the fixed invocation is over."""
    binary, config, output = reader(tmp_path, monkeypatch)
    seen = {}

    def run(command, **kwargs):
        seen['env'] = kwargs['env']
        output.write_text(json.dumps({"read_only": True}))
        return SimpleNamespace(returncode=0, stdout=b'')

    monkeypatch.setattr(signer.subprocess, 'run', run)
    assert call(config, output, None)["exit_code"] == 0
    assert seen['env'] == {}


def test_a_drifted_reader_is_refused_before_any_key_is_read(tmp_path, monkeypatch):
    """A changed reader never reaches the credential read or a child process."""
    binary, config, output = reader(tmp_path, monkeypatch)
    binary.chmod(0o700)
    binary.write_bytes(b'changed reader')
    monkeypatch.setattr(signer, '_read_owned', lambda: pytest.fail('secret read'))

    def spawn(*args, **kwargs):
        pytest.fail('reader spawned')

    monkeypatch.setattr(signer.subprocess, 'run', spawn)
    with pytest.raises(signer.Failure):
        call(config, output, None)


# --- history closure diagnostic contract ---------------------------------------


def diagnostic(order='0x' + 'a' * 64):
    """Synthetic diagnostic, never an account result."""
    checks = dict(pages_complete=True, accounting_complete=True, closure_final=False)
    return dict(schema_version='btc5m-history-closure-diagnostic/1',
                scope='FIRST_OBSERVED_HISTORY_ORDER_FAILURE',
                order_fingerprint=hashlib.sha256(
                    ('btc5m-history-order-fingerprint/1\n' + order.lower() + '\n').encode()).hexdigest(),
                snapshot_state='RETURNED', gate_checks=checks,
                observed_checks=checks.copy(), reasons=['CLOSURE_NOT_FINAL'])


def diagnostic_envelope(value=None):
    return dict(code='RECONCILIATION_REQUIRED', step='account_snapshot',
                reason='RECONCILIATION_REQUIRED:HISTORY_NOT_CLOSED',
                history_closure_diagnostic=diagnostic() if value is None else value)


def test_hc05_declared_fingerprint(tmp_path, monkeypatch):
    _, config, output = reader(tmp_path, monkeypatch)
    value = diagnostic_envelope()
    monkeypatch.setattr(signer.subprocess, 'run',
                        fake_reader(stderr=json.dumps(value).encode(), returncode=4))
    with pytest.raises(signer.Failure) as failure:
        call(config, output, None)
    assert failure.value.exit_code == 1
    assert failure.value.result['native_error'] == {**value, 'native_exit': 4}
    assert not output.exists()


# --- the frozen native vocabulary stays frozen ---------------------------------


def source_reasons(source=None):
    """Extract reasons from the scoped production sources, not test-only items."""
    import re
    source = source or Path(__file__).resolve().parents[3] / 'src'

    def strip_tests(text):
        # Strings/comments cannot close an item; external `mod tests;` has no body.
        tokens = list(re.finditer(
            r'r(?P<hashes>\#*)".*?"(?P=hashes)|"(?:\\.|[^"\\])*"'
            r'|//[^\n]*|/\*.*?\*/|#\[cfg\(test\)\]|[{};]', text, re.S))
        kept, index = [], 0
        for offset, marker in enumerate(tokens):
            if marker.group() != '#[cfg(test)]' or marker.start() < index:
                continue
            depth = 0
            for token in tokens[offset + 1:]:
                value = token.group()
                if value == '{':
                    depth += 1
                elif value == '}':
                    depth -= 1
                    if depth == 0:
                        break
                elif value == ';' and depth == 0:
                    break
            else:
                raise AssertionError('unterminated cfg(test) item in source scan')
            kept.append(text[index:marker.start()])
            index = token.end()
        kept.append(text[index:])
        return "".join(kept)

    paths = [source / 'bin/btc5m_reconcile.rs',
             source / 'service/predict_fun/account.rs',
             source / 'service/venue.rs', source / 'config.rs']
    paths += sorted(path for path in (source / 'service/predict_fun/account').rglob('*.rs')
                    if 'tests' not in path.relative_to(source).parts
                    and path.name != 'tests.rs' and not path.stem.endswith('_tests'))
    reasons = set()
    for path in paths:
        if not path.exists():
            continue
        text = strip_tests(path.read_text(errors='ignore'))
        for pattern in (r'(?:bail!|anyhow!)\("([A-Z][A-Z0-9_:]{2,})"\)',
                        r'VenueError::new\(\s*VenueErrorCode::[A-Za-z]+\s*,\s*"[a-z_]+"\s*,'
                        r'\s*"([A-Z][A-Z0-9_:]*)"',
                        r'(?:read_error|mismatch)\("([A-Z][A-Z0-9_:]{2,})"\)',
                        r'Failure::(?:usage|input|credentials|read|reconcile|output)\('
                        r'"([A-Z][A-Z0-9_:]*)"',
                        r'Failure::new\(\s*"[A-Z_]+"\s*,\s*"[a-z_]+"\s*,\s*"([A-Z][A-Z0-9_:]*)"',
                        r'"(PUBLIC_CONFIG|CONTROLLED_MODE):[A-Z][A-Z0-9_]*"'):
            reasons.update(match.group(1) for match in re.finditer(pattern, text))
        if path == source / 'service/venue.rs':
            # Only this existing enum/variant is a native reason source.
            for implementation in re.finditer(r'impl SendCheckDetail\s*\{(.*?)\n\}', text, re.S):
                reasons.update(re.findall(
                    r'Self::RunStopped\s*=>\s*"([A-Z][A-Z0-9_:]*)"',
                    implementation.group(1)))
    reasons |= {"UNCLASSIFIED", "READ_FAILED"}
    secret = ("PRIVATE_KEY", "API_KEY", "API_SECRET", "API_PASSPHRASE", "PASSWORD",
              "PASSPHRASE", "JWT", "BEARER", "SECRET", "SIGNATURE_TYPE", "MNEMONIC",
              "SEED", "CREDENTIAL", "NONCE", "TIMESTAMP")
    return {reason for reason in reasons if not any(part in reason for part in secret)}


SOURCE_ONLY_REASONS = frozenset({
    'RESTART_APPROVAL_REQUIRED', 'RESTART_APPROVAL_DRIFT', 'RPC_LIMIT_EXCEEDED',
    'STARTUP_PROOF_BUDGET', 'STARTUP_PROOF_TIMEOUT',
})


LEGACY_TEST_ONLY_REASONS = frozenset({'AUTHORIZE_FAULT', 'BALANCE_FAULT'})


def test_the_native_reason_vocabulary_matches_the_pinned_sources():
    """Keep both exact differences visible without expanding the frozen allowlist."""
    import re
    production = source_reasons()
    assert {'missing': signer.NATIVE_REASONS - production,
            'extra': production - signer.NATIVE_REASONS} == {
                'missing': LEGACY_TEST_ONLY_REASONS, 'extra': SOURCE_ONLY_REASONS}
    assert signer.NATIVE_REASONS.isdisjoint(SOURCE_ONLY_REASONS)
    source = Path(__file__).resolve().parents[3] / 'src/service/predict_fun'
    assert re.search(r'#\[cfg\(test\)\]\s*mod r16_tests;',
                     (source / 'account.rs').read_text())
    legacy_leaf = (source / 'account/r16_tests.rs').read_text()
    assert set(re.findall(r'read_error\("((?:AUTHORIZE|BALANCE)_FAULT)"\)',
                          legacy_leaf)) == LEGACY_TEST_ONLY_REASONS


def test_source_reasons_excludes_test_sources_not_token_prefixes(tmp_path):
    """Test-only declarations/paths disappear, but production SYNTHETIC_ survives."""
    account = tmp_path / 'service/predict_fun/account'
    account.mkdir(parents=True)
    (account / 'production.rs').write_text('''
#[cfg(test)]
mod external_tests;
fn production_after_external() { bail!("AFTER_EXTERNAL"); }
#[cfg(test)]
#[path = "tests.rs"]
mod tests;
fn production_after_path() { bail!("SYNTHETIC_PRODUCTION"); }
#[cfg(test)]
mod inline_tests {
    fn test_only() {
        let braces = "} ; {";
        let raw = r#"} ; {"#;
        // } ; {
        bail!("INLINE_TEST_ONLY");
        #[cfg(test)] fn nested() { bail!("NESTED_TEST_ONLY"); }
    }
}
fn production_after_inline() { bail!("AFTER_INLINE"); }
''')
    for relative in ['tests.rs', 'history_diagnostics_tests.rs', 'tests/direct.rs',
                     'nested/tests/child.rs']:
        path = account / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('fn test_only() { bail!("TEST_LEAF_ONLY"); }')
    assert source_reasons(tmp_path) == {
        'AFTER_EXTERNAL', 'SYNTHETIC_PRODUCTION', 'AFTER_INLINE',
        'UNCLASSIFIED', 'READ_FAILED',
    }


@pytest.mark.parametrize('token', ['RUN_STOPPED', 'SYNTHETIC_STOPPED'])
def test_source_reasons_reads_only_send_check_run_stopped_mapping(tmp_path, token):
    """Read the mapped value, not a hardcoded token or unrelated enum/string."""
    venue = tmp_path / 'service/venue.rs'
    venue.parent.mkdir(parents=True)
    venue.write_text('''
impl OtherDetail {
    fn token() { match self { Self::RunStopped => "OTHER_ENUM_ONLY", } }
}
impl SendCheckDetail {
    fn token() {
        match self {
            Self::RunStopped => "%s",
            Self::Unknown => "UNRELATED_VARIANT_ONLY",
        }
    }
}
#[cfg(test)]
mod tests {
    impl SendCheckDetail {
        fn token() { match self { Self::RunStopped => "INLINE_MAPPING_ONLY", } }
    }
}
const TEXT: &str = "UNRELATED_STRING_ONLY";
''' % token)
    assert source_reasons(tmp_path) == {token, 'UNCLASSIFIED', 'READ_FAILED'}
    venue.write_text('impl OtherDetail { fn token() {\n'
                     'Self::RunStopped => "RUN_STOPPED",\n} }')
    assert source_reasons(tmp_path) == {'UNCLASSIFIED', 'READ_FAILED'}


@pytest.mark.parametrize('reason', sorted(LEGACY_TEST_ONLY_REASONS))
@pytest.mark.parametrize('with_diagnostic', [False, True], ids=['legacy3', 'diagnostic4'])
def test_legacy_test_only_reasons_keep_frozen_wrapper_acceptance(
        tmp_path, monkeypatch, reason, with_diagnostic):
    """Frozen legacy reasons remain accepted through the original fake reader."""
    _, config, output = reader(tmp_path, monkeypatch)
    orders = hc_orders()
    wire = diagnostic_envelope()
    wire['reason'] = reason
    if not with_diagnostic:
        del wire['history_closure_diagnostic']
    assert signer._native_envelope(json.dumps(wire).encode(), orders) == wire
    calls = []
    monkeypatch.setattr(signer.subprocess, 'run', fake_reader(
        stderr=json.dumps(wire).encode(), returncode=4, calls=calls))
    with pytest.raises(signer.Failure) as failed:
        hc_call(config, output, orders)
    assert failed.value.result == {
        'code': 'LAUNCH_FAILED', 'step': 'reconcile', 'reason': 'READ_FAILED',
        'native_error': {**wire, 'native_exit': 4}}
    assert failed.value.exit_code == 1
    assert not output.exists()
    assert len(calls) == 1
    command = calls[0][0]
    actual = [command[index + 1] for index, item in enumerate(command)
              if item == '--predict-reconciled-order']
    assert actual == orders and len(orders) == 50


@pytest.mark.parametrize('reason', sorted(SOURCE_ONLY_REASONS))
@pytest.mark.parametrize('with_diagnostic', [False, True], ids=['legacy3', 'diagnostic4'])
def test_source_only_reasons_keep_frozen_wrapper_behavior(
        tmp_path, monkeypatch, reason, with_diagnostic):
    """Only the reason changes: a valid attached envelope cannot expand trust."""
    _, config, output = reader(tmp_path, monkeypatch)
    orders = hc_orders()
    wire = diagnostic_envelope()
    # Same valid attachment and complete declaration succeed with a frozen reason.
    assert signer._native_envelope(json.dumps(wire).encode(), orders) == wire
    wire['reason'] = reason
    if not with_diagnostic:
        del wire['history_closure_diagnostic']
    calls = []
    monkeypatch.setattr(signer.subprocess, 'run', fake_reader(
        stderr=json.dumps(wire).encode(), returncode=4, calls=calls))
    with pytest.raises(signer.Failure) as failed:
        hc_call(config, output, orders)
    generic = {'code': 'LAUNCH_FAILED', 'step': 'reconcile', 'reason': 'READ_FAILED'}
    expected = generic if with_diagnostic else {
        **generic, 'native_error': {'code': wire['code'], 'step': wire['step'],
                                   'reason': 'UNCLASSIFIED', 'native_exit': 4}}
    assert failed.value.result == expected
    assert failed.value.exit_code == 1
    assert not output.exists()
    assert len(calls) == 1
    command = calls[0][0]
    actual = [command[index + 1] for index, item in enumerate(command)
              if item == '--predict-reconciled-order']
    assert actual == orders and len(orders) == 50


def test_the_native_vocabulary_carries_no_secret_shaped_token():
    """No allowlist entry names a credential, a key or a signature."""
    secret = ("PRIVATE_KEY", "API_KEY", "API_SECRET", "PASSWORD", "PASSPHRASE", "JWT",
              "BEARER", "SECRET", "MNEMONIC", "SEED", "CREDENTIAL", "NONCE")
    for entry in (signer.NATIVE_CODES | signer.NATIVE_STEPS | signer.NATIVE_REASONS):
        assert not any(part in entry for part in secret), entry


def test_the_allowlists_are_finite_and_have_no_wildcards():
    """Every entry is an exact token: no prefix, glob or case pattern."""
    for entry in signer.NATIVE_CODES | signer.NATIVE_REASONS:
        assert entry and entry.strip() == entry
        assert not any(char in entry for char in "*?[]^$\\")
        assert entry == entry.upper()
    for entry in signer.NATIVE_STEPS:
        assert entry and entry.strip() == entry
        assert not any(char in entry for char in "*?[]^$\\")
        assert entry == entry.lower()


# 07-008: synthetic-only strict schema and original wrapper consumers.
def hc_wire(value=None):
    return {"code": "RECONCILIATION_REQUIRED", "step": "account_snapshot",
            "reason": "RECONCILIATION_REQUIRED:HISTORY_NOT_CLOSED",
            "history_closure_diagnostic": diagnostic() if value is None else value}


def hc_orders():
    return ['0x' + 'a' * 64] + [f"0x{index:064x}" for index in range(1, 50)]


def hc_call(config, output, orders):
    return signer.reconcile_account(config, 'https://synthetic.invalid', orders, output,
                                    environment={'YQUANT_PREDICT_FUN_TOKEN': 'synthetic'})


def test_hc05_full_declaration_and_collision(tmp_path, monkeypatch):
    import copy
    orders = hc_orders()
    assert len(orders) == 50
    assert signer._history_fingerprint("0x" + "a" * 64) == (
        "db1f5b9be10038e4b83a0afe69cb6ded90bd6209f7a9fc297b5d8991bc26b9a9")
    assert signer._history_fingerprint("0x" + "A" * 64) == signer._history_fingerprint("0x" + "a" * 64)
    for order in (orders[0], orders[37]):
        wire = hc_wire(diagnostic(order))
        raw = json.dumps(wire).encode()
        assert signer._native_envelope(raw, orders) == wire
        assert signer._native_envelope(raw, orders + [order]) == wire
        assert signer._native_envelope(raw, [other for other in orders if other != order]) is None
    wire = hc_wire()
    value = copy.deepcopy(wire)
    monkeypatch.setattr(signer, '_history_fingerprint', lambda order: value['history_closure_diagnostic']['order_fingerprint'])
    assert signer._native_envelope(json.dumps(value).encode(), [orders[0], orders[1]]) is None
    assert signer._native_envelope(json.dumps(value).encode(), [orders[0], orders[0]]) == value


def hc_bad_wires():
    import copy
    cases = []
    def change(key, value):
        wire = hc_wire()
        wire['history_closure_diagnostic'][key] = value
        cases.append(json.dumps(wire).encode())
    for key in diagnostic():
        wire = hc_wire(); del wire['history_closure_diagnostic'][key]
        cases.append(json.dumps(wire).encode())
    for key, value in [('schema_version', 'unknown'), ('scope', 'ALL_ORDERS'),
                       ('order_fingerprint', 'A' * 64), ('order_fingerprint', 'f' * 64),
                       ('snapshot_state', 'UNKNOWN'), ('snapshot_state', []),
                       ('reasons', []), ('reasons', ['UNKNOWN']),
                       ('reasons', ['PAGES_NOT_COMPLETE', 'PAGES_NOT_COMPLETE']),
                       ('reasons', ['PAGES_NOT_COMPLETE', 'CLOSURE_NOT_FINAL']),
                       ('reasons', ['READ_DEGRADED']), ('reasons', [1]),
                       ('reasons', ['SENSITIVE_BODY']), ('gate_checks', None),
                       ('observed_checks', {}), ('extra', 'SENSITIVE_BODY')]:
        change(key, value)
    for triple in ['gate_checks', 'observed_checks']:
        for key in ['pages_complete', 'accounting_complete', 'closure_final']:
            for invalid in [0, 1, 'false', None, [], {}]:
                wire = hc_wire(); wire['history_closure_diagnostic'][triple][key] = invalid
                cases.append(json.dumps(wire).encode())
        wire = hc_wire(); del wire['history_closure_diagnostic'][triple]['pages_complete']
        cases.append(json.dumps(wire).encode())
        wire = hc_wire(); wire['history_closure_diagnostic'][triple]['extra'] = False
        cases.append(json.dumps(wire).encode())
    for key, value in [('history_closure_diagnostic', None), ('step', 'rpc'),
                       ('reason', 'CUSTOM_UPPER_TOKEN'), ('code', 'UNKNOWN'), ('extra', None)]:
        wire = hc_wire(); wire[key] = value; cases.append(json.dumps(wire).encode())
    valid = json.dumps(hc_wire()).encode()
    cases += [valid.replace(b'"schema_version":', b'"schema_version":"x","schema_version":'),
              valid.replace(b'"closure_final": false', b'"closure_final":false,"closure_final":false', 1),
              valid.replace(b'"history_closure_diagnostic":', b'"history_closure_diagnostic":{},"history_closure_diagnostic":'),
              b'WARN ' + valid, valid + valid, valid + b'\r\n', valid + b'\xff',
              valid + b'\n\n', valid.replace(b'false', b'NaN', 1)]
    return cases


@pytest.mark.parametrize('raw', hc_bad_wires(), ids=lambda raw: hashlib.sha256(raw).hexdigest()[:10])
def test_hc07_strict_whole_envelope(tmp_path, monkeypatch, raw):
    _, config, output = reader(tmp_path, monkeypatch)
    count = []
    dispatch = fake_reader(stderr=raw, returncode=4)
    def run(command, **kwargs):
        count.append(command)
        return dispatch(command, **kwargs)
    monkeypatch.setattr(signer.subprocess, 'run', run)
    orders = hc_orders()
    with pytest.raises(signer.Failure) as failed:
        hc_call(config, output, orders)
    assert failed.value.result == {'code': 'LAUNCH_FAILED', 'step': 'reconcile', 'reason': 'READ_FAILED'}
    assert len(count) == 1
    actual = [count[0][index + 1] for index, item in enumerate(count[0]) if item == '--predict-reconciled-order']
    assert actual == orders
    assert not output.exists()
    assert signer._native_envelope(raw, orders) is None


def hc_padded_wire(diagnostic_size, line_size):
    encoded = json.dumps(diagnostic(), separators=(',', ':'))
    encoded = encoded[:-1] + ' ' * (diagnostic_size - len(encoded)) + '}'
    prefix = '{"code":"RECONCILIATION_REQUIRED","step":"account_snapshot","reason":"RECONCILIATION_REQUIRED:HISTORY_NOT_CLOSED","history_closure_diagnostic":'
    raw = prefix + encoded + '}'
    return (raw[:-1] + ' ' * (line_size - len(raw)) + '}').encode()


@pytest.mark.parametrize('diag_size,line_size,accepted', [
    (2048, 4096, True), (2049, 4096, False), (2048, 4097, False)])
def test_hc07_raw_byte_bounds(tmp_path, monkeypatch, diag_size, line_size, accepted):
    raw = hc_padded_wire(diag_size, line_size)
    assert len(raw) == line_size
    _, config, output = reader(tmp_path, monkeypatch)
    monkeypatch.setattr(signer.subprocess, 'run', fake_reader(stderr=raw, returncode=4))
    with pytest.raises(signer.Failure) as failed:
        hc_call(config, output, hc_orders())
    assert ('native_error' in failed.value.result) is accepted
    assert signer._diagnostic_span_bytes(raw.decode()) == diag_size


@pytest.mark.parametrize('size,accepted', [(65536, True), (65537, False)])
def test_hc07_old_envelope_keeps_old_limit(tmp_path, monkeypatch, size, accepted):
    wire = envelope('READ_UNAVAILABLE', 'rpc', 'RPC_HTTP').rstrip('\n')
    raw = (wire[:-1] + ' ' * (size - len(wire)) + '}').encode()
    assert len(raw) == size
    _, config, output = reader(tmp_path, monkeypatch)
    monkeypatch.setattr(signer.subprocess, 'run', fake_reader(stderr=raw, returncode=3))
    with pytest.raises(signer.Failure) as failed:
        hc_call(config, output, hc_orders())
    assert ('native_error' in failed.value.result) is accepted


def test_hc06_parser_is_pure_and_sensitive_markers_refused(monkeypatch):
    def prohibited(*args, **kwargs):
        pytest.fail('parser attempted a side effect')
    monkeypatch.setattr(signer.subprocess, 'run', prohibited)
    monkeypatch.setattr(signer, '_read_owned', prohibited)
    monkeypatch.setattr(signer, '_api_source', prohibited)
    wire = hc_wire()
    for token in ['SENSITIVE_BODY', 'https://synthetic.invalid/?token=SECRET', 'JWT', 'CUSTOM_UPPER_TOKEN']:
        wire['history_closure_diagnostic']['reasons'] = [token]
        assert signer._native_envelope(json.dumps(wire).encode(), hc_orders()) is None


@pytest.fixture
def hc_native_elf():
    import os
    target = Path(os.environ['CARGO_TARGET_DIR']) / 'debug/deps'
    candidates = [path for path in target.glob('polymarket_toolkits-*')
                  if path.is_file() and path.read_bytes()[:4] == b'\x7fELF' and os.access(path, os.X_OK)]
    assert len(candidates) == 1, 'fresh lib-test ELF from this isolated target required'
    return candidates[0]


def hc_dispatch(monkeypatch, binary, config, output, native_elf, selector, records):
    import os
    actual_run = subprocess.run
    def run(command, **kwargs):
        assert command[:5] == [str(binary), '--config', str(config), '--rpc-url', 'https://synthetic.invalid']
        assert command[5:7] == ['--output', str(output)]
        assert kwargs['cwd'] == signer.BOT
        assert kwargs['stdout'] == subprocess.DEVNULL
        assert kwargs['timeout'] == 300 and kwargs['check'] is False
        assert kwargs['env']['PM_PRIVATE_KEY'] == 'fake-never-signed'
        probe = [str(native_elf), '--ignored', '--exact',
                 'service::predict_fun::account::history_diagnostics_tests::' + selector, '--nocapture']
        env = {key: os.environ[key] for key in ['PATH', 'HOME', 'TMPDIR', 'CARGO_TARGET_DIR']}
        env['HC_PROJECTION_OUTPUT'] = str(output)
        result = actual_run(probe, cwd=signer.BOT, env=env, stdout=subprocess.DEVNULL,
                            stderr=kwargs['stderr'], timeout=60, check=False)
        records.append({'argv': probe, 'cwd': str(signer.BOT), 'native_exit': result.returncode,
                        'elf_sha256': hashlib.sha256(native_elf.read_bytes()).hexdigest()})
        return result
    monkeypatch.setattr(signer.subprocess, 'run', run)


@pytest.mark.parametrize('state', ['returned', 'degraded'])
def test_hc08_native_history_failure(tmp_path, monkeypatch, hc_native_elf, state):
    binary, config, output = reader(tmp_path, monkeypatch)
    records = []
    hc_dispatch(monkeypatch, binary, config, output, hc_native_elf,
                'hc08_native_failure_probe_' + state, records)
    orders = ['0x' + 'd' * 64] + [f'0x{index:064x}' for index in range(1, 50)]
    with pytest.raises(signer.Failure) as failed:
        hc_call(config, output, orders)
    assert failed.value.exit_code == 1
    native = failed.value.result['native_error']
    assert (native['native_exit'], native['code'], native['step'], native['reason']) == (
        4, 'RECONCILIATION_REQUIRED', 'account_snapshot', 'RECONCILIATION_REQUIRED:HISTORY_NOT_CLOSED')
    diagnostic = native['history_closure_diagnostic']
    assert diagnostic['snapshot_state'] == state.upper()
    assert diagnostic['order_fingerprint'] == signer._history_fingerprint(orders[0])
    assert len(orders) == 50 and not output.exists()
    assert len(records) == 1 and records[0]['native_exit'] == 4
    print('HC08_REAL_NATIVE ' + json.dumps(records[0], sort_keys=True))


@pytest.mark.parametrize('incomplete', [False, True])
def test_hc01_projection_compatibility(tmp_path, monkeypatch, hc_native_elf, incomplete):
    binary, config, output = reader(tmp_path, monkeypatch)
    records = []
    hc_dispatch(monkeypatch, binary, config, output, hc_native_elf,
                'hc01_native_projection_probe_' + ('incomplete' if incomplete else 'complete'), records)
    result = hc_call(config, output, hc_orders())
    assert result['exit_code'] == (4 if incomplete else 0)
    assert result['projection']['reconciliation']['complete'] is not incomplete
    assert 'history_closure_diagnostic' not in output.read_text()
    value = result['projection']
    assert output.read_bytes() == (json.dumps(value, indent=2, ensure_ascii=False) + '\n').encode()
    assert len(records) == 1
    print('HC01_REAL_NATIVE ' + json.dumps(records[0], sort_keys=True))


def test_hc09_public_identity_closure(tmp_path, monkeypatch, hc_native_elf):
    import btc5m_control as control
    leafs = ('src/service/predict_fun/fills/history_execution.rs',
             'src/service/predict_fun/account/history_diagnostics.rs')
    original_live = (control.LIVE_BINARY, control.LIVE_BINARY_SHA256)
    original_reader = (signer.RECONCILE_BINARY, signer.RECONCILE_SHA256)
    # Exercise the real identity consumer with a test-only binary tuple. Never mount or run production ELF.
    monkeypatch.setattr(control, 'LIVE_BINARY', hc_native_elf)
    monkeypatch.setattr(control, 'LIVE_BINARY_SHA256', hashlib.sha256(hc_native_elf.read_bytes()).hexdigest())
    identity = control.public_identity({}, live=True)
    assert identity['main_head'] == '454bb1be536fbc28242950522e338d091ef8ad20'
    assert identity['bot_head'] == '8bac221a0494c254e98d3ab6c2a1f8bad56a3356'
    for leaf in leafs:
        assert leaf in control.LIVE_PATHS
        assert identity['files'][leaf] == hashlib.sha256((signer.BOT / leaf).read_bytes()).hexdigest()
    assert (signer.RECONCILE_BINARY, signer.RECONCILE_SHA256) == original_reader
    assert original_live[0] != hc_native_elf and original_reader[0] != hc_native_elf
    print('HC09_SOURCE_IDENTITY ' + json.dumps(identity, sort_keys=True))


# --- the account-read projection category --------------------------------------

ACCOUNT_READ_REASON = 'HISTORY_ORDER_READ_UNAVAILABLE_HTTP_502'


def account_read_wire(reason=ACCOUNT_READ_REASON, code='READ_UNAVAILABLE',
                      step='account_snapshot', value=None):
    """The exact request-boundary projection the reader prints on stderr."""
    wire = {"code": code, "step": step, "reason": reason}
    if value is not None:
        wire["history_closure_diagnostic"] = value
    return wire


def unavailable_diagnostic(order='0x' + 'a' * 64):
    empty = dict(pages_complete=None, accounting_complete=None, closure_final=None)
    return {**diagnostic(order), 'snapshot_state': 'UNAVAILABLE', 'gate_checks': empty,
            'observed_checks': dict(empty), 'reasons': ['VENUE_READ_UNAVAILABLE']}


@pytest.mark.parametrize('reason', [
    'HISTORY_ORDER_READ_UNAVAILABLE_HTTP_502',
    'HISTORY_ORDER_READ_UNAVAILABLE_HTTP_401',
    'HISTORY_ORDER_READ_UNAVAILABLE_HTTP_429',
    'HISTORY_ORDER_READ_UNAVAILABLE_HTTP_503',
    'HISTORY_ORDER_READ_UNAVAILABLE',
    'POSITIONS_READ_UNAVAILABLE_HTTP_502',
    'OPEN_ORDERS_READ_UNAVAILABLE',
])
def test_account_read_projection_keeps_its_reason(reason):
    """The fixed operation's own HTTP status and stateless reason survive."""
    wire = account_read_wire(reason)
    assert signer._native_envelope(json.dumps(wire).encode(), hc_orders()) == wire


@pytest.mark.parametrize('reason', [
    'HISTORY_ORDER_READ_UNAVAILABLE_HTTP_200',
    'HISTORY_ORDER_READ_UNAVAILABLE_HTTP_299',
    'HISTORY_ORDER_READ_UNAVAILABLE_HTTP_5020',
    'HISTORY_ORDER_READ_UNAVAILABLE_HTTP_99',
    'HISTORY_ORDER_READ_UNAVAILABLE_HTTP_099',
    'HISTORY_ORDER_READ_UNAVAILABLE_HTTP_',
    'HISTORY_ORDER_READ_UNAVAILABLE_HTTP_5O2',
    'HISTORY_ORDER_READ_UNAVAILABLE_HTTP_502X',
    'HISTORY_ORDER_READ_UNAVAILABLE_HTTP_502_EXTRA',
    'HISTORY_ORDER_READ_UNAVAILABLE_',
    'HISTORY_ORDER_READ_UNAVAILABLE:TIMEOUT',
    'history_order_read_unavailable_http_502',
    'LOGIN_READ_UNAVAILABLE_HTTP_502',
])
def test_account_read_lookalikes_stay_unclassified(reason):
    """No prefix, no free text, no success status, no login endpoint."""
    wire = account_read_wire(reason)
    assert signer._native_envelope(json.dumps(wire).encode(), hc_orders()) == {
        'code': 'READ_UNAVAILABLE', 'step': 'account_snapshot', 'reason': 'UNCLASSIFIED'}


@pytest.mark.parametrize('code,step', [
    ('FACT_INCOMPLETE', 'account_snapshot'),
    ('RECONCILIATION_REQUIRED', 'account_snapshot'),
    ('READ_UNAVAILABLE', 'rpc'),
])
def test_account_read_projection_needs_its_own_context(code, step):
    """The new reason is accepted only inside its own code and step context."""
    wire = account_read_wire(code=code, step=step)
    assert signer._native_envelope(json.dumps(wire).encode(), hc_orders()) == {
        'code': code, 'step': step, 'reason': 'UNCLASSIFIED'}


def test_account_read_attachment_only_for_the_history_order_operation():
    """Only the history-order operation may carry the same-run attachment."""
    orders = hc_orders()
    wire = account_read_wire(value=unavailable_diagnostic())
    assert signer._native_envelope(json.dumps(wire).encode(), orders) == wire
    for reason in ['POSITIONS_READ_UNAVAILABLE_HTTP_502', 'HISTORY_ORDER_READ_UNAVAILABLE_HTTP_200',
                   'HISTORY_ORDER_READ_UNAVAILABLE_HTTP_502X']:
        other = account_read_wire(reason, value=unavailable_diagnostic())
        assert signer._native_envelope(json.dumps(other).encode(), orders) is None


def test_account_read_projection_keeps_its_reason_through_the_wrapper(tmp_path, monkeypatch):
    """The original wrapper publishes the classification, exit and attachment."""
    binary, config, output = reader(tmp_path, monkeypatch)
    wire = account_read_wire(value=unavailable_diagnostic())
    monkeypatch.setattr(signer.subprocess, 'run',
                        fake_reader(stderr=json.dumps(wire).encode(), returncode=3))
    with pytest.raises(signer.Failure) as failed:
        hc_call(config, output, hc_orders())
    assert failed.value.result['native_error'] == {**wire, 'native_exit': 3}
    assert not output.exists()


@pytest.mark.parametrize('exit_code', [2, 4, 5, 64])
def test_account_read_projection_needs_its_own_exit(tmp_path, monkeypatch, exit_code):
    """A projection reason outside the reader's own exit 3 context fails closed."""
    binary, config, output = reader(tmp_path, monkeypatch)
    monkeypatch.setattr(signer.subprocess, 'run',
                        fake_reader(stderr=json.dumps(account_read_wire()).encode(),
                                    returncode=exit_code))
    with pytest.raises(signer.Failure) as failed:
        hc_call(config, output, hc_orders())
    assert 'native_error' not in failed.value.result


@pytest.mark.parametrize('operation', [
    'ACCOUNT', 'RUNTIME_ACCOUNT', 'OPEN_ORDERS', 'POSITIONS', 'MATCHES',
    'HISTORY_ORDER', 'SETTLEMENT_MARKET', 'SETTLEMENT_CATEGORY',
])
@pytest.mark.parametrize('suffix', ['', '_HTTP_401', '_HTTP_429', '_HTTP_503'])
def test_account_read_all_callers(operation, suffix):
    wire = account_read_wire(operation + '_READ_UNAVAILABLE' + suffix)
    result = signer._read_failure(SimpleNamespace(returncode=3), json.dumps(wire).encode())
    assert result.result['native_error'] == {**wire, 'native_exit': 3}


@pytest.mark.parametrize('step,reason,code,exit_code', [
    ('rpc', 'RPC_HTTP', 'READ_UNAVAILABLE', 3),
    ('rpc', 'RPC_TRANSPORT', 'READ_UNAVAILABLE', 3),
    ('account_snapshot', 'READ_UNAVAILABLE:PAGE_CAP', 'READ_UNAVAILABLE', 3),
    ('account_snapshot', 'READ_UNAVAILABLE:PAGINATION_LOOP', 'READ_UNAVAILABLE', 3),
    ('account_snapshot', 'RECONCILIATION_REQUIRED:HISTORY_NOT_CLOSED', 'RECONCILIATION_REQUIRED', 4),
])
def test_account_read_legacy_controls(step, reason, code, exit_code):
    wire = account_read_wire(reason, code, step)
    result = signer._read_failure(SimpleNamespace(returncode=exit_code), json.dumps(wire).encode())
    assert result.result['native_error'] == {**wire, 'native_exit': exit_code}


def test_account_read_rejects_forged_attachments():
    wire = account_read_wire(value=unavailable_diagnostic())
    raw = json.dumps(wire).encode()
    for other in [dict(wire, code='FACT_INCOMPLETE'), dict(wire, step='rpc'),
                  dict(wire, extra='SECRET'), account_read_wire(value=diagnostic()),
                  account_read_wire(value=dict(unavailable_diagnostic(), reasons=['UNCLASSIFIED'])),
                  account_read_wire(value=dict(unavailable_diagnostic(), reasons=['SENSITIVE_BODY'])),
                  account_read_wire(value=unavailable_diagnostic('0x' + 'f' * 64))]:
        assert signer._native_envelope(json.dumps(other).encode(), hc_orders()) is None
    for bad in [raw.replace(b'"code":', b'"code":"SECRET","code":'),
                raw.replace(b'"scope":', b'"scope":"SECRET","scope":'),
                raw.replace(b'"scope":', b' ' * 2048 + b'"scope":'), raw.ljust(4097),
                raw.replace(b'"UNAVAILABLE"', b'[' * 5000 + b'0' + b']' * 5000),
                raw + b'\nSECRET', raw + raw]:
        result = signer._read_failure(SimpleNamespace(returncode=3), bad, hc_orders())
        assert result.result == {'code': 'LAUNCH_FAILED', 'step': 'reconcile', 'reason': 'READ_FAILED'}
    assert 'native_error' not in signer._read_failure(SimpleNamespace(returncode=4), raw, hc_orders()).result


def test_hc08_native_history_unavailable(tmp_path, monkeypatch, hc_native_elf):
    """The real synthetic HTTP 502 history fault through stderr and the wrapper."""
    binary, config, output = reader(tmp_path, monkeypatch)
    records = []
    hc_dispatch(monkeypatch, binary, config, output, hc_native_elf,
                'hc08_native_failure_probe_unavailable', records)
    orders = ['0x' + 'd' * 64] + [f'0x{index:064x}' for index in range(1, 50)]
    with pytest.raises(signer.Failure) as failed:
        hc_call(config, output, orders)
    assert failed.value.exit_code == 1
    native = failed.value.result['native_error']
    assert (native['native_exit'], native['code'], native['step'], native['reason']) == (
        3, 'READ_UNAVAILABLE', 'account_snapshot', 'HISTORY_ORDER_READ_UNAVAILABLE_HTTP_502')
    assert failed.value.result == {
        'code': 'LAUNCH_FAILED', 'step': 'reconcile', 'reason': 'READ_FAILED',
        'native_error': {**account_read_wire(value=unavailable_diagnostic(orders[0])), 'native_exit': 3},
    }
    diagnostic_value = native['history_closure_diagnostic']
    assert diagnostic_value['snapshot_state'] == 'UNAVAILABLE'
    assert diagnostic_value['reasons'] == ['VENUE_READ_UNAVAILABLE']
    assert diagnostic_value['order_fingerprint'] == signer._history_fingerprint(orders[0])
    assert len(orders) == 50 and not output.exists()
    assert len(records) == 1 and records[0]['native_exit'] == 3
    for marker in ['SENSITIVE_BODY', 'https://', 'SECRET', 'JWT', 'signature', 'CUSTOM_UPPER_TOKEN']:
        assert marker not in json.dumps(failed.value.result)
    print('HC08_REAL_NATIVE_UNAVAILABLE ' + json.dumps(records[0], sort_keys=True))


def test_hc07_request_matrix(tmp_path, monkeypatch):
    from unittest.mock import Mock
    _, config, output = reader(tmp_path, monkeypatch)
    orders = hc_orders()
    source = Mock(wraps=signer._api_source)
    owned = Mock(wraps=signer._read_owned)
    monkeypatch.setattr(signer, '_api_source', source)
    monkeypatch.setattr(signer, '_read_owned', owned)
    value = unavailable_diagnostic()

    def check(wire, status, expected=None):
        source.reset_mock()
        owned.reset_mock()
        calls = []
        raw = wire if isinstance(wire, bytes) else json.dumps(wire).encode()
        monkeypatch.setattr(signer.subprocess, 'run', fake_reader(raw, status, calls=calls))
        with pytest.raises(signer.Failure) as failed:
            hc_call(config, output, orders)
        result: dict = dict(code='LAUNCH_FAILED', step='reconcile', reason='READ_FAILED')
        if expected:
            result['native_error'] = dict(expected, native_exit=status)
        assert failed.value.result == result and failed.value.exit_code == 1
        assert not output.exists() and (source.call_count, owned.call_count, len(calls)) == (2, 1, 1)
        assert calls[0][0][7:] == [arg for order in orders for arg in ('--predict-reconciled-order', order)]

    for attachment in (None, value):
        wire = account_read_wire(value=attachment)
        check(wire, 3, wire)
        for status in (2, 4, 5, 64, True):
            check(wire, status)
        for change in [dict(code='FACT_INCOMPLETE'), dict(step='rpc'),
                       dict(reason=ACCOUNT_READ_REASON + 'X'), dict(reason='POSITIONS_READ_UNAVAILABLE_HTTP_５０２')]:
            bad = dict(wire, **change)
            for status in (3, 4):
                check(bad, status, None if attachment else dict(bad, reason='UNCLASSIFIED'))
        check(dict(wire, code='OTHER'), 3)
        check(dict(wire, step='other'), 3)
    for op in ('ACCOUNT', 'RUNTIME_ACCOUNT', 'OPEN_ORDERS', 'POSITIONS', 'MATCHES',
               'SETTLEMENT_MARKET', 'SETTLEMENT_CATEGORY'):
        check(account_read_wire(op + '_READ_UNAVAILABLE', value=value), 3)
    multi = account_read_wire(value=dict(value, reasons=['UNCLASSIFIED', 'VENUE_READ_UNAVAILABLE']))
    check(multi, 3, multi)
    raw = json.dumps(multi).encode()
    check(raw.replace(b'"scope":', b'"scope":0,"scope":'), 3)
    check(raw.replace(b'"UNAVAILABLE"', b'[' * 5000 + b'0' + b']' * 5000), 3)
    check(raw.ljust(4097), 3)
