#!/usr/bin/env bash
# Runs once when the codespace is created or rebuilt.
set -euo pipefail

python -m venv .venv
.venv/bin/pip install --quiet --upgrade pip
.venv/bin/pip install --quiet -r requirements.txt

# Auto-activate the venv in every new terminal (bash and zsh).
for rc in ~/.bashrc ~/.zshrc; do
  [ -f "$rc" ] && ! grep -q '.venv/bin/activate' "$rc" && echo "source $PWD/.venv/bin/activate" >> "$rc"
done

echo "post-create done"