# ==========================================
# SECTION 1: API PACKAGE EXPORTS
# ==========================================
# Re-export FastAPI application factory and instance
from dataops_ai.api.main import app, create_app

# Declare public symbols exported from api package
__all__ = [
    "app",
    "create_app",
]