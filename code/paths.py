"""Shared repository paths so scripts work from either repo root or code/."""
from pathlib import Path

CODE_DIR = Path(__file__).resolve().parent
ROOT_DIR = CODE_DIR.parent
DATA_DIR = ROOT_DIR / "data"
FIG_DIR = ROOT_DIR / "figures"
PAPER_DIR = ROOT_DIR / "paper"
