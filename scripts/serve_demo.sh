#!/usr/bin/env bash
# Sert le tableau de bord de démonstration sur http://localhost:8000
# Codespaces : ouvrir le port 8000 depuis l'onglet PORTS.
cd "$(dirname "$0")/../dashboard/demo" && python3 -m http.server "${1:-8000}"
