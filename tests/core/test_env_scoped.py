"""Tests for core.env.scoped_env_vars()."""

import os

import pytest

from mwax_mover.core.env import scoped_env_vars

NEW_VAR = "MWAX_MOVER_TEST_SCOPED_NEW"
OLD_VAR = "MWAX_MOVER_TEST_SCOPED_OLD"


def test_sets_variables_only_inside_the_block(monkeypatch):
    monkeypatch.delenv(NEW_VAR, raising=False)
    monkeypatch.setenv(OLD_VAR, "before")

    with scoped_env_vars({NEW_VAR: "new", OLD_VAR: "inside"}):
        assert os.environ[NEW_VAR] == "new"
        assert os.environ[OLD_VAR] == "inside"

    assert NEW_VAR not in os.environ
    assert os.environ[OLD_VAR] == "before"


def test_restores_variables_when_the_block_raises(monkeypatch):
    monkeypatch.delenv(NEW_VAR, raising=False)

    with pytest.raises(RuntimeError), scoped_env_vars({NEW_VAR: "new"}):
        raise RuntimeError("fail")

    assert NEW_VAR not in os.environ
