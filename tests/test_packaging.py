"""Packaging-level smoke tests for tap bootstrap requirements."""

from __future__ import annotations

from importlib import metadata


def test_distribution_declares_setuptools_runtime_dependency() -> None:
    """The published package should request setuptools for pkg_resources."""
    requirements = metadata.requires("tap-playstore") or []

    assert any(req.lower().startswith("setuptools") for req in requirements)


def test_tap_module_imports() -> None:
    """Importing the tap module should not fail during SDK bootstrap."""
    from tap_playstore.tap import TapPlayStore

    assert TapPlayStore.name == "tap-playstore"
