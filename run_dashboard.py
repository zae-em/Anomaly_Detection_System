"""
Standalone script to run the Streamlit dashboard.
Provides real-time visualization of the anomaly detection system.
"""

import sys
from pathlib import Path

# Add src to path
sys.path.insert(0, str(Path(__file__).parent))

import streamlit as cli
from src.api.dashboard import main as dashboard_main


if __name__ == "__main__":
    cli.cli_run([Path(__file__).parent / "src" / "api" / "dashboard.py"])
