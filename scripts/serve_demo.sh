#!/usr/bin/env bash
# Sert le tableau de bord de démonstration sur http://localhost:8000
cd "$(dirname "$0")/../dashboard/demo" && python3 -m http.server "${1:-8000}"
