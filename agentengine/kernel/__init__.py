"""Noyau partagé : types de base communs à tous les modules.

Il n'importe aucun autre module d'AgentEngine. Un type n'y entre que s'il est
partagé par `agent` et `workflow`.
"""

from .models import StrictModel

__all__ = ["StrictModel"]
