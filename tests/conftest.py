"""Shared pytest configuration."""
import sys
import os

# Make project root importable without installing the package
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
