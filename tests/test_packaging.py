"""Packaging-level smoke tests for tap bootstrap requirements."""

from __future__ import annotations

from importlib import metadata

from packaging.requirements import Requirement
from packaging.version import Version


def test_distribution_declares_setuptools_runtime_dependency() -> None:
    """The published package should request setuptools for pkg_resources."""
    requirements = metadata.requires("tap-playstore") or []
    setuptools_req = next(
        Requirement(req)
        for req in requirements
        if Requirement(req).name == "setuptools"
    )

    assert Version("82.0.0") not in setuptools_req.specifier


def test_tap_module_imports() -> None:
    """Importing the tap module should not fail during SDK bootstrap."""
    from tap_playstore.tap import TapPlayStore

    assert TapPlayStore.name == "tap-playstore"
