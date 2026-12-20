"""Shared fixture for upgrade post-update config tests."""

import sys
from pathlib import Path

import pytest

from services import upgrade
from services.daemons import DaemonConfig


@pytest.fixture
def post_update_env(tmp_path, monkeypatch):
    monkeypatch.setenv('HOME', str(tmp_path / 'home'))
    monkeypatch.setenv('H_MESH_STATE_DIR', str(tmp_path / 'state'))
    config = DaemonConfig('testpod', 'proof', 'redis://127.0.0.1:1/0', 'proof',
                          tmp_path / 'tmux', str(tmp_path / 'tmux.sock'),
                          Path(sys.executable), tmp_path / 'run',
                          {'POD': 'testpod', 'TENANT': 'proof',
                           'API_BIND': '0.0.0.0', 'SESSION_BIND': '0.0.0.0'})
    calls = []
    monkeypatch.setattr(upgrade, 'persist_venv_on_path', lambda *_args, **_kwargs: None)
    monkeypatch.setattr(upgrade, 'install_tmux_conf', lambda **_kwargs: None)
    monkeypatch.setattr(upgrade, 'install_statusline', lambda *_args, **_kwargs: None)
    monkeypatch.setattr(upgrade, 'stop_daemons', lambda *_args, **_kwargs: calls.append('stop'))
    monkeypatch.setattr(upgrade, 'start_daemons', lambda **kwargs: calls.append(kwargs))
    return config, calls
