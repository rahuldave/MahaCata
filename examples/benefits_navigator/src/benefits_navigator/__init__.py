"""Public-safe Benefits Navigator reference application on MahaCata."""

from __future__ import annotations

__all__ = [
    "APP_URI",
    "CANARY_EXPERIMENT_URI",
    "CODE_PKG_URI",
    "EXPERIMENT_URI",
    "PROFILE_URI",
    "PROJECT_URI",
    "WORKFLOW_MODEL",
]

PROJECT_URI = "project://acme/benefits/staging/navigator"
APP_URI = "app://acme/benefits/staging/navigator/web"
EXPERIMENT_URI = "experiment://acme/benefits/staging/navigator/online-staging"
CANARY_EXPERIMENT_URI = "experiment://acme/benefits/staging/navigator/canary-staging"
PROFILE_URI = "profile://acme/benefits/staging/navigator-app"
CODE_PKG_URI = "code+pkg://acme/benefits/staging/benefits-v1"
WORKFLOW_MODEL = CODE_PKG_URI
